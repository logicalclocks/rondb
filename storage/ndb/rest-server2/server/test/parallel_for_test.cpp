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

#include <atomic>
#include <chrono>
#include <mutex>
#include <set>
#include <stdexcept>
#include <thread>
#include <vector>

#include "parallel_for.hpp"

namespace {

/* Every index runs exactly once, whatever n and grain. */
void checkCoverage(std::size_t n, std::size_t grain) {
  std::vector<std::atomic<int>> hits(n);
  rdrs_parallel::parallel_for(n, grain, [&](std::size_t b, std::size_t e) {
    ASSERT_LT(b, e);
    ASSERT_LE(e, n);
    for (std::size_t i = b; i < e; i++) hits[i]++;
  });
  for (std::size_t i = 0; i < n; i++) ASSERT_EQ(hits[i].load(), 1) << i;
}

}  // namespace

TEST(ParallelFor, DisabledRunsOnCaller) {
  ASSERT_EQ(rdrs_parallel::helpers(), 0u);
  const auto self = std::this_thread::get_id();
  rdrs_parallel::parallel_for(100, 3, [&](std::size_t, std::size_t) {
    EXPECT_EQ(std::this_thread::get_id(), self);
  });
  checkCoverage(0, 1);
  checkCoverage(1, 1);
  checkCoverage(7, 0);  // grain 0 is treated as 1
}

TEST(ParallelFor, Pool) {
  rdrs_parallel::start(6);
  ASSERT_EQ(rdrs_parallel::helpers(), 6u);

  for (std::size_t n : {1u, 2u, 3u, 7u, 64u, 512u, 1000u}) {
    for (std::size_t grain : {1u, 2u, 5u, 64u, 2000u}) checkCoverage(n, grain);
  }

  /* Helpers actually join: some chunk runs off the calling thread. */
  {
    std::set<std::thread::id> ids;
    std::mutex m;
    for (int round = 0; round < 50 && ids.size() < 2; round++) {
      rdrs_parallel::parallel_for(64, 1, [&](std::size_t, std::size_t) {
        std::this_thread::sleep_for(std::chrono::microseconds(200));
        std::lock_guard<std::mutex> lock(m);
        ids.insert(std::this_thread::get_id());
      });
    }
    EXPECT_GE(ids.size(), 2u);
  }

  /* Many concurrent requests share the helpers. */
  {
    std::vector<std::thread> callers;
    std::atomic<int> failures{0};
    for (int t = 0; t < 32; t++) {
      callers.emplace_back([&, t] {
        for (int r = 0; r < 200; r++) {
          const std::size_t n = 1 + (t * 31 + r * 17) % 300;
          std::vector<std::atomic<int>> hits(n);
          rdrs_parallel::parallel_for(n, 1 + r % 7,
                                      [&](std::size_t b, std::size_t e) {
            for (std::size_t i = b; i < e; i++) hits[i]++;
          });
          for (std::size_t i = 0; i < n; i++) {
            if (hits[i].load() != 1) failures++;
          }
        }
      });
    }
    for (auto &c : callers) c.join();
    EXPECT_EQ(failures.load(), 0);
  }

  /* An exception in any chunk reaches the caller, after every chunk ran. */
  {
    std::atomic<int> ran{0};
    EXPECT_THROW(
        rdrs_parallel::parallel_for(100, 1,
                                    [&](std::size_t b, std::size_t) {
                                      ran++;
                                      if (b == 37) throw std::runtime_error("x");
                                    }),
        std::runtime_error);
    EXPECT_EQ(ran.load(), 100);
    checkCoverage(100, 1);  // the pool still works afterwards
  }

  /* After stop, work still completes on the caller. */
  rdrs_parallel::stop();
  EXPECT_EQ(rdrs_parallel::helpers(), 0u);
  checkCoverage(100, 1);
}
