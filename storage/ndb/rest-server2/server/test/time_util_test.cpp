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
 * RONDB-1169: the text the pk-read and scan paths return for a TIMESTAMP2
 * column. The old conversion used gmtime(), whose single static struct tm
 * let concurrent requests on glibc overwrite each other's fields. The
 * expected values never come from mysys: literal strings at the calendar
 * edges of the TIMESTAMP2 range, and gmtime_r() plus snprintf elsewhere.
 * Cluster-free.
 */

#include <gtest/gtest.h>

#include <NdbMutex.h>
#include <my_time.h>

#include <atomic>
#include <cstdint>
#include <cstdio>
#include <ctime>
#include <string>
#include <thread>
#include <vector>

#include "time_util.hpp"

/* Owned by main.cc in the server binary; test binaries provide their own
 * (same pattern as error_handling_test.cpp). */
NdbMutex *globalConfigsMutex = nullptr;

namespace {

/* TIMESTAMP2 stores 4 unsigned bytes of seconds plus 0-3 fraction bytes. */
constexpr uint64_t kMaxTimestamp2Sec = 4294967295ULL;
constexpr size_t kMaxTimestamp2Bytes = 7;

struct Timestamp2Bytes {
  unsigned char bytes[kMaxTimestamp2Bytes];
};

Timestamp2Bytes encode(uint64_t sec, unsigned int precision,
                       int64_t usec) {
  Timestamp2Bytes out{};
  my_timeval tv{};
  tv.m_tv_sec = static_cast<int64_t>(sec);
  tv.m_tv_usec = usec;
  my_timestamp_to_binary(&tv, out.bytes, precision);
  return out;
}

std::string timestamp2_text(const unsigned char *data,
                            unsigned int precision) {
  char to[MAX_DATE_STRING_REP_LENGTH];
  int len = timestamp2_to_str(data, precision, to);
  return std::string(to, len);
}

std::string convert(uint64_t sec) {
  return timestamp2_text(encode(sec, 0, 0).bytes, 0);
}

std::string gmtime_r_text(uint64_t sec) {
  time_t t = static_cast<time_t>(sec);
  struct tm utc;
  gmtime_r(&t, &utc);
  /* gcc's -Wformat-truncation sizes six int conversions at 72 bytes. */
  char buf[80];
  snprintf(buf, sizeof(buf), "%04d-%02d-%02d %02d:%02d:%02d",
           utc.tm_year + 1900, utc.tm_mon + 1, utc.tm_mday, utc.tm_hour,
           utc.tm_min, utc.tm_sec);
  return std::string(buf);
}

}  // namespace

TEST(TimeUtilTest, MatchesCalendarAtBoundaries) {
  struct Case {
    uint64_t sec;
    const char *text;
  };
  const Case cases[] = {
    {0, "1970-01-01 00:00:00"},
    {1, "1970-01-01 00:00:01"},
    {59, "1970-01-01 00:00:59"},
    {60, "1970-01-01 00:01:00"},
    {86399, "1970-01-01 23:59:59"},
    {86400, "1970-01-02 00:00:00"},
    {951782399, "2000-02-28 23:59:59"},  // 2000 is a leap year
    {951782400, "2000-02-29 00:00:00"},
    {951868800, "2000-03-01 00:00:00"},
    {2147483647, "2038-01-19 03:14:07"},  // last signed 32-bit second
    {2147483648, "2038-01-19 03:14:08"},
    {4102444799, "2099-12-31 23:59:59"},
    {4102444800, "2100-01-01 00:00:00"},
    {4107542399, "2100-02-28 23:59:59"},  // 2100 is not a leap year
    {4107542400, "2100-03-01 00:00:00"},
    {kMaxTimestamp2Sec, "2106-02-07 06:28:15"},
  };
  for (const Case &c : cases) {
    EXPECT_EQ(convert(c.sec), c.text) << "epoch " << c.sec;
  }
}

TEST(TimeUtilTest, MatchesGmtimeOnStrideSweep) {
  /* 9973 is prime, so it shares no factor with 86400 and the sweep lands
   * on every second-of-day offset. */
  constexpr uint64_t kStride = 9973;
  uint64_t checked = 0;
  uint64_t wrong = 0;
  std::string first_wrong;
  for (uint64_t sec = 0; sec <= kMaxTimestamp2Sec; sec += kStride) {
    std::string got = convert(sec);
    std::string want = gmtime_r_text(sec);
    checked++;
    if (got != want && wrong++ == 0) {
      first_wrong = "epoch " + std::to_string(sec) + ": got " + got +
                    ", want " + want;
    }
  }
  EXPECT_EQ(wrong, 0u) << wrong << " of " << checked << " wrong; "
                       << first_wrong;
}

TEST(TimeUtilTest, FractionDigitsPerPrecision) {
  /* 123456 us truncated to each precision, as my_timestamp_to_binary
   * requires. */
  const int64_t usec[] = {0, 100000, 120000, 123000, 123400, 123450, 123456};
  const std::string digits = "123456";
  for (unsigned int precision = 0; precision <= 6; precision++) {
    Timestamp2Bytes stored = encode(2147483648, precision, usec[precision]);
    std::string want = "2038-01-19 03:14:08";
    if (precision > 0) {
      want += "." + digits.substr(0, precision);
    }
    EXPECT_EQ(timestamp2_text(stored.bytes, precision), want)
        << "precision " << precision;
  }
}

TEST(TimeUtilTest, ConcurrentConversionsMatchSingleThreaded) {
  constexpr int kThreads = 8;
  constexpr int kEpochsPerThread = 1000;
  constexpr int kRounds = 200;

  /* Knuth's multiplicative hash spreads the epochs over the whole range, so
   * any two differ in most fields and a field taken from another thread's
   * value shows up as a wrong string. */
  std::vector<std::vector<Timestamp2Bytes>> inputs(kThreads);
  std::vector<std::vector<std::string>> expected(kThreads);
  for (int i = 0; i < kThreads; i++) {
    for (int j = 0; j < kEpochsPerThread; j++) {
      uint64_t sec =
          (static_cast<uint64_t>(i * kEpochsPerThread + j) * 2654435761ULL) %
          (kMaxTimestamp2Sec + 1);
      inputs[i].push_back(encode(sec, 0, 0));
      expected[i].push_back(gmtime_r_text(sec));
    }
  }

  std::atomic<bool> go{false};
  std::vector<uint64_t> wrong(kThreads, 0);
  std::vector<std::string> first_wrong(kThreads);
  std::vector<std::thread> threads;
  for (int i = 0; i < kThreads; i++) {
    threads.emplace_back([&, i] {
      while (!go.load(std::memory_order_acquire)) {
      }
      for (int r = 0; r < kRounds; r++) {
        for (int j = 0; j < kEpochsPerThread; j++) {
          std::string got = timestamp2_text(inputs[i][j].bytes, 0);
          if (got != expected[i][j] && wrong[i]++ == 0) {
            first_wrong[i] = "got " + got + ", want " + expected[i][j];
          }
        }
      }
    });
  }
  go.store(true, std::memory_order_release);
  for (std::thread &t : threads) {
    t.join();
  }

  uint64_t total_wrong = 0;
  std::string first;
  for (int i = 0; i < kThreads; i++) {
    total_wrong += wrong[i];
    if (first.empty()) {
      first = first_wrong[i];
    }
  }
  EXPECT_EQ(total_wrong, 0u)
      << total_wrong << " of "
      << static_cast<uint64_t>(kThreads) * kEpochsPerThread * kRounds
      << " concurrent conversions wrong; first: " << first;
}

/* The text of the value, or "refused". */
static std::string read_datetime(const std::string &text) {
  MYSQL_TIME t;
  if (text_to_datetime(text.data(), text.size(), &t)) return "refused";
  char buf[64];
  snprintf(buf, sizeof(buf), "%04u-%02u-%02u %02u:%02u:%02u.%06lu", t.year,
           t.month, t.day, t.hour, t.minute, t.second, t.second_part);
  return buf;
}

TEST(TextToDatetimeTest, ValuesInUtc) {
  const std::string want = "2026-01-02 10:20:30.000000";
  for (const char *text :
       {"2026-01-02 10:20:30", "2026-01-02T10:20:30", "20260102102030",
        "2026-01-02 10:20:30  ", "2026-01-02T10:20:30Z", "2026-01-02T10:20:30z",
        "2026-01-02 10:20:30 Z", "2026-01-02T10:20:30+00:00",
        "2026-01-02 10:20:30.0", "2026-01-02T10:20:30.000000Z",
        "2026-01-02 -10:20:30", "2026-01-02 -10:20:30Z",
        "2026-01-02T10:20:30.000000+00:00", "2026-01-02 10:20:30.000000000"}) {
    EXPECT_EQ(read_datetime(text), want) << text;
  }
  EXPECT_EQ(read_datetime("2026-01-02"), "2026-01-02 00:00:00.000000");
  EXPECT_EQ(read_datetime("2026-01-02Z"), "2026-01-02 00:00:00.000000");
  EXPECT_EQ(read_datetime("2026-01-02T10:20Z"), "2026-01-02 10:20:00.000000");
  EXPECT_EQ(read_datetime("2026-01-02 10:20:30.123456789"),
            "2026-01-02 10:20:30.123456");
  EXPECT_EQ(read_datetime("2026.01.02 10.20.30.123456"),
            "2026-01-02 10:20:30.123456");
  for (const char *text :
       {"2026-01-02 10:20:30.123456 Z", "2026-01-02 10:20:30.123456  Z ",
        "2026-01-02 10:20:30.123456789 Z"}) {
    EXPECT_EQ(read_datetime(text), "2026-01-02 10:20:30.123456") << text;
  }
}

TEST(TextToDatetimeTest, RefusedValues) {
  for (const char *text :
       {"", "Z", " ", "now", "2026-13-02", "2026-01-02 25:00:00",
        "2026-01-02T10:20:30+05:30", "2026-01-02T10:20:30-08:00",
        "2026-01-02T10:20:30+0530", "2026-01-02 10:20:30 +05:30",
        "2026-01-02 10:20:30 +0530", "2026-01-02 10:20:30+05",
        "2026-01-02T10:20:30.123+05:30", "2026-01-02 10:20:30.123 +0530",
        "2026-01-02T10:20:30.123456+05:30", "2026-01-02 10:20:30.123456 +05:30",
        "2026-01-02 10:20:30.123456 +0530", "2026-01-02 10:20:30.123456 -08",
        "2026-01-02 10:20:30.123456789+05:30", "2026-01-02 10:20:30 UTC",
        "2026-01-02 10:20:30 CET", "2026-01-02 10:20:30ZZ", "2026-01-02 x",
        "2026-01-02T10:20:30x", "2026-01-02 10:20:30.123456 0530",
        // An offset after a value without seconds
        "2026-01-02+05:30", "2026-01-02-08:00", "2026-01-02 +05:30",
        "2026/01/02-08:00", "2026-01-02T10+05:30", "2026-01-02T10-08",
        "2026-01-02T10:20+05:30", "2026-01-02T10:20+05", "2026-01-02T10:20-08",
        "2026-01-02+00:00", "2026-01-02 -10:20", "2026-01-02T10:20-05:30:15",
        "2026-01-02 -10:20:30+05:30", "2026-01-02 -10:20:30.123456 +0530"}) {
    EXPECT_EQ(read_datetime(text), "refused") << text;
  }
}

/* The text of the value, or "refused". */
static std::string read_time(const std::string &text) {
  MYSQL_TIME t;
  if (text_to_time(text.data(), text.size(), &t)) return "refused";
  char buf[64];
  snprintf(buf, sizeof(buf), "%s%02u:%02u:%02u.%06lu", t.neg ? "-" : "", t.hour,
           t.minute, t.second, t.second_part);
  return buf;
}

TEST(TextToTimeTest, Values) {
  for (const char *text :
       {"10:20:30", "10:20:30 ", "102030", "2026-01-02 10:20:30",
        "2026-01-02 10:20:30 ", "2026-01-02 10:20:30+00:00"}) {
    EXPECT_EQ(read_time(text), "10:20:30.000000") << text;
  }
  for (const char *text :
       {"10:20:30.123456", "10:20:30.123456789", "2026-01-02 10:20:30.123456",
        "2026-01-02 10:20:30.123456 "}) {
    EXPECT_EQ(read_time(text), "10:20:30.123456") << text;
  }
  EXPECT_EQ(read_time("-838:59:59"), "-838:59:59.000000");
  EXPECT_EQ(read_time("1 10:20:30"), "34:20:30.000000");
}

TEST(TextToTimeTest, RefusedValues) {
  for (const char *text :
       {"", "x", "839:00:00", "-839:00:00", "10:20:30x", "10:20:30Z",
        "10:20:30+05:30", "10:20:30-08:00", "10:20+05",
        "2026-01-02 10:20:30+05:30", "2026-01-02 10:20:30.123456-08:00",
        "2026-01-02 10:20:30.123456 +0530", "2026-01-02 10:20+05",
        "2026-01-02 10+05:30", "2026-01-02 +05:30"}) {
    EXPECT_EQ(read_time(text), "refused") << text;
  }
}
