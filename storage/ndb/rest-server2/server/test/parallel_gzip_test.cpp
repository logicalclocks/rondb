/*
 * Copyright (c) 2026, Hopsworks and/or its affiliates.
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

#include <gtest/gtest.h>

#include <random>
#include <string>

#include <zlib.h>

#include <NdbMutex.h>

#include "parallel_for.hpp"
#include "parallel_gzip.hpp"

// Defined by main.cc, which rdrs2_lib leaves out.
NdbMutex *globalConfigsMutex = nullptr;

namespace {

/* Decode with zlib's own gzip reader, requiring exactly one member. */
std::string gunzip(const std::string &gz) {
  z_stream s{};
  EXPECT_EQ(inflateInit2(&s, 15 + 16), Z_OK);
  std::string out;
  char buf[65536];
  s.next_in = reinterpret_cast<Bytef *>(const_cast<char *>(gz.data()));
  s.avail_in = static_cast<uInt>(gz.size());
  int ret = Z_OK;
  while (ret == Z_OK) {
    s.next_out = reinterpret_cast<Bytef *>(buf);
    s.avail_out = sizeof(buf);
    ret = inflate(&s, Z_NO_FLUSH);
    out.append(buf, sizeof(buf) - s.avail_out);
  }
  EXPECT_EQ(ret, Z_STREAM_END);
  EXPECT_EQ(s.avail_in, 0u) << "trailing bytes after the gzip member";
  inflateEnd(&s);
  return out;
}

/* JSON-like text: digits, commas and brackets, as feature vectors are. */
std::string sample(std::size_t n, unsigned seed) {
  std::mt19937 rng(seed);
  std::string s;
  s.reserve(n);
  while (s.size() < n) {
    s += std::to_string(rng() % 1000000);
    s += rng() % 64 == 0 ? "],[" : ",";
  }
  s.resize(n);
  return s;
}

void roundTrips() {
  for (std::size_t n : {0u, 1u, 100u, 131071u, 131072u, 131073u, 1000000u,
                        3300000u}) {
    const std::string in = sample(n, static_cast<unsigned>(n));
    std::string gz;
    ASSERT_TRUE(rdrs_gzip::compress(in, Z_BEST_SPEED, gz)) << n;
    ASSERT_EQ(gunzip(gz), in) << n;
    // random digits compress about 2x
    if (n >= 100000) {
      EXPECT_LT(gz.size(), in.size() * 6 / 10) << n;
    }
  }
}

}  // namespace

TEST(ParallelGzip, CallerOnly) {
  ASSERT_EQ(rdrs_parallel::helpers(), 0u);
  roundTrips();
}

TEST(ParallelGzip, WithHelpers) {
  rdrs_parallel::start(6);
  roundTrips();
  rdrs_parallel::stop();
}
