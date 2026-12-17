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
 * RONDB-1170: the text the pk-read path returns for DOUBLE and FLOAT
 * columns. It must be what MySQL's SELECT returns: the shortest text that
 * reads back as the same double, and 6 significant digits for a float. The
 * expected strings are literals, not output of the formatter under test.
 * Cluster-free.
 */

#include <gtest/gtest.h>

#include <NdbMutex.h>

#include <atomic>
#include <cfloat>
#include <cmath>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <limits>
#include <new>
#include <random>
#include <string>
#include <vector>

#include "db_operations/pk/pkr_response.hpp"
#include "rdrs_const.h"

/* Owned by main.cc in the server binary; test binaries provide their own
 * (same pattern as error_handling_test.cpp). */
NdbMutex *globalConfigsMutex = nullptr;

namespace {

constexpr Uint32 kBufferSize = 4096;

/* The text of the single column of a one-column response, read back from
 * its column table entry (length, address). */
std::string column_text(const std::vector<char> &storage) {
  const Uint32 *hdr = reinterpret_cast<const Uint32 *>(storage.data());
  const Uint32 *table = reinterpret_cast<const Uint32 *>(
      storage.data() + hdr[PK_RESP_COLS_IDX]);
  return std::string(storage.data() + table[1 + 1], table[1 + 0]);
}

template <typename Append>
std::string response_text(Append append) {
  std::vector<char> storage(kBufferSize);
  RS_Buffer view{storage.data(), kBufferSize};
  PKRResponse resp(view, nullptr, 0);
  EXPECT_EQ(resp.SetNoOfColumns(1).http_code, SUCCESS);
  EXPECT_EQ(resp.SetStatus(SUCCESS, "OK").http_code, SUCCESS);
  resp.SetSlot(0);
  EXPECT_EQ(append(resp).http_code, SUCCESS);
  Uint32 len = 0;
  EXPECT_EQ(resp.Close(len).http_code, SUCCESS);
  return column_text(storage);
}

std::string double_text(double d) {
  return response_text([d](PKRResponse &r) { return r.Append_d64(d); });
}

std::string float_text(float f) {
  return response_text([f](PKRResponse &r) { return r.Append_f32(f); });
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

TEST(FloatFormatTest, DoubleMatchesSelectText) {
  struct Case {
    double value;
    const char *text;
  };
  const Case cases[] = {
    {1748964.2051424787, "1748964.2051424787"},
    {3.541965034570923e112, "3.541965034570923e112"},
    {DBL_MAX, "1.7976931348623157e308"},
    {1234567.0, "1234567"},
    {1e20, "1e20"},
    {5e-324, "5e-324"},
    {0.1, "0.1"},
    {-123.123, "-123.123"},
    {-0.0, "-0"},
  };
  for (const Case &c : cases) {
    EXPECT_EQ(double_text(c.value), c.text);
  }
}

TEST(FloatFormatTest, FloatMatchesSelectText) {
  struct Case {
    float value;
    const char *text;
  };
  /* MySQL prints FLOAT with at most 6 significant digits. */
  const Case cases[] = {
    {1234567.0f, "1234570"},
    {1e-5f, "0.00001"},
    {FLT_MAX, "3.40282e38"},
    {1.0000001f, "1"},
    {0.1f, "0.1"},
    {-123.123f, "-123.123"},
    {-0.0f, "-0"},
  };
  for (const Case &c : cases) {
    EXPECT_EQ(float_text(c.value), c.text) << "float " << c.value;
  }
}

TEST(FloatFormatTest, DoubleTextReadsBackAsSameValue) {
  /* Fixed seed: the same 100000 bit patterns every run. */
  std::mt19937_64 gen(1170);
  uint64_t checked = 0;
  uint64_t wrong = 0;
  std::string first_wrong;
  while (checked < 100000) {
    uint64_t bits = gen();
    double d;
    memcpy(&d, &bits, sizeof(d));
    if (!std::isfinite(d)) {
      continue;
    }
    checked++;
    std::string text = double_text(d);
    if (strtod(text.c_str(), nullptr) != d && wrong++ == 0) {
      first_wrong = text;
    }
  }
  EXPECT_EQ(wrong, 0u) << wrong << " of " << checked
                       << " doubles did not read back; first: " << first_wrong;
}

TEST(FloatFormatTest, NonFiniteKeepsStreamText) {
  EXPECT_EQ(double_text(std::numeric_limits<double>::infinity()), "inf");
  EXPECT_EQ(double_text(-std::numeric_limits<double>::infinity()), "-inf");
  EXPECT_EQ(double_text(std::numeric_limits<double>::quiet_NaN()), "nan");
  EXPECT_EQ(float_text(std::numeric_limits<float>::infinity()), "inf");
  EXPECT_EQ(float_text(std::numeric_limits<float>::quiet_NaN()), "nan");
}

TEST(FloatFormatTest, AppendMakesNoOperatorNewCall) {
  /* Counts operator new only, which is where a std::string temporary's
   * buffer comes from. my_gcvt() works in a stack buffer and calls malloc()
   * only if that runs out (Balloc and dtoa_alloc in strings/dtoa.cc), which
   * this does not see. Texts of 18 to 34 bytes, longer than std::string's
   * inline capacity (15 bytes in libstdc++, 22 in libc++), plus the
   * non-finite path. */
  const double doubles[] = {1748964.2051424787, -DBL_MAX, -DBL_MIN,
                            -1.0195958567870188e-15,
                            std::numeric_limits<double>::quiet_NaN()};
  const float floats[] = {-1.23456789e-15f, -FLT_MAX,
                          std::numeric_limits<float>::infinity()};
  constexpr Uint32 kColumns = std::size(doubles) + std::size(floats);

  std::vector<char> storage(kBufferSize);
  RS_Buffer view{storage.data(), kBufferSize};
  PKRResponse resp(view, nullptr, 0);
  ASSERT_EQ(resp.SetNoOfColumns(kColumns).http_code, SUCCESS);
  Uint32 slot = 0;
  for (double d : doubles) {
    resp.SetSlot(slot++);
    uint64_t before = g_heap_allocations.load();
    RS_Status status = resp.Append_d64(d);
    uint64_t made = g_heap_allocations.load() - before;
    EXPECT_EQ(status.http_code, SUCCESS) << "double " << d;
    EXPECT_EQ(made, 0u) << "double " << d;
  }
  for (float f : floats) {
    resp.SetSlot(slot++);
    uint64_t before = g_heap_allocations.load();
    RS_Status status = resp.Append_f32(f);
    uint64_t made = g_heap_allocations.load() - before;
    EXPECT_EQ(status.http_code, SUCCESS) << "float " << f;
    EXPECT_EQ(made, 0u) << "float " << f;
  }
}
