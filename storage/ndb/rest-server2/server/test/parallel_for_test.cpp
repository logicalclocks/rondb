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

/* Runs before Pool, which stops the pool at its end. */
TEST(ParallelFor, CapAndFairShare) {
  rdrs_parallel::start(6);
  ASSERT_EQ(rdrs_parallel::helpers(), 6u);
  using Clock = std::chrono::steady_clock;
  const auto sleepChunk = [] {
    std::this_thread::sleep_for(std::chrono::milliseconds(1));
  };

  /* max_helpers caps the helpers working on a request at the same time;
   * 0 runs it on the caller only. */
  {
    std::atomic<int> running{0}, peak{0};
    rdrs_parallel::parallel_for(120, 1, [&](std::size_t, std::size_t) {
      const int now = ++running;
      int p = peak.load();
      while (now > p && !peak.compare_exchange_weak(p, now)) {
      }
      sleepChunk();
      running--;
    }, 2);
    EXPECT_LE(peak.load(), 3);  // the caller and 2 helpers
    EXPECT_GE(peak.load(), 2);

    const auto self = std::this_thread::get_id();
    rdrs_parallel::parallel_for(50, 1, [&](std::size_t, std::size_t) {
      EXPECT_EQ(std::this_thread::get_id(), self);
    }, 0);
  }

  /* A request that arrives while a large one runs gets helpers right
   * away, not only after the large one's chunks are all claimed. */
  {
    constexpr std::size_t kBig = 400, kSmall = 60;
    std::atomic<std::size_t> bigStarted{0};
    std::atomic<long long> bigLastClaimed{0};
    std::thread::id bigOwner;
    std::thread big([&] {
      bigOwner = std::this_thread::get_id();
      rdrs_parallel::parallel_for(kBig, 1, [&](std::size_t b, std::size_t) {
        bigStarted++;
        if (b == kBig - 1) {
          bigLastClaimed = Clock::now().time_since_epoch().count();
        }
        sleepChunk();
      });
    });
    while (bigStarted.load() < 20) std::this_thread::yield();

    const auto self = std::this_thread::get_id();
    std::mutex m;
    std::vector<long long> helped;  // start times of helper-run chunks
    rdrs_parallel::parallel_for(kSmall, 1, [&](std::size_t, std::size_t) {
      if (std::this_thread::get_id() != self) {
        std::lock_guard<std::mutex> lock(m);
        helped.push_back(Clock::now().time_since_epoch().count());
      }
      sleepChunk();
    });
    const long long smallDone = Clock::now().time_since_epoch().count();
    big.join();

    ASSERT_GT(bigLastClaimed.load(), 0);
    std::size_t whileBigRan = 0;
    for (long long t : helped) whileBigRan += t < bigLastClaimed.load();
    EXPECT_GE(whileBigRan, kSmall / 6) << "helpers: " << helped.size();
    EXPECT_LT(smallDone, bigLastClaimed.load());
  }
}

/* Runs before Pool, which stops the pool at its end. */
TEST(ParallelFor, SubmitAndWait) {
  rdrs_parallel::start(6);

  /* Helpers do the work while the caller is busy elsewhere. */
  {
    std::vector<std::atomic<int>> hits(200);
    std::atomic<int> offCaller{0};
    const auto self = std::this_thread::get_id();
    rdrs_parallel::Task task = rdrs_parallel::submit(
        200, 5,
        [&](std::size_t b, std::size_t e) {
          if (std::this_thread::get_id() != self) offCaller++;
          for (std::size_t i = b; i < e; i++) hits[i]++;
        },
        4);
    ASSERT_NE(task, nullptr);
    std::this_thread::sleep_for(std::chrono::milliseconds(50));
    EXPECT_EQ(offCaller.load(), 40) << "helpers did not finish while the "
                                       "caller was busy";
    rdrs_parallel::wait(task);
    for (auto &h : hits) ASSERT_EQ(h.load(), 1);
  }

  /* wait() runs what no helper claimed: several tasks, collected later. */
  {
    std::vector<std::atomic<int>> hits(3000);
    std::vector<rdrs_parallel::Task> tasks;
    for (std::size_t t = 0; t < 30; t++) {
      tasks.push_back(rdrs_parallel::submit(
          100, 7,
          [&hits, t](std::size_t b, std::size_t e) {
            for (std::size_t i = b; i < e; i++) hits[t * 100 + i]++;
          },
          1));
    }
    for (auto &task : tasks) rdrs_parallel::wait(task);
    for (auto &h : hits) ASSERT_EQ(h.load(), 1);
  }

  /* Tasks submitted with share_with share one max_helpers: at most 2
   * helpers on all three tasks together, not 2 each. The caller only
   * sleeps until it waits, so before that only helpers run chunks. */
  {
    std::atomic<int> running{0}, peak{0}, ran{0};
    const auto chunk = [&](std::size_t, std::size_t) {
      const int now = ++running;
      int p = peak.load();
      while (now > p && !peak.compare_exchange_weak(p, now)) {
      }
      std::this_thread::sleep_for(std::chrono::milliseconds(1));
      running--;
      ran++;
    };
    rdrs_parallel::Task first = rdrs_parallel::submit(40, 1, chunk, 2);
    rdrs_parallel::Task second = rdrs_parallel::submit(40, 1, chunk, 2, first);
    rdrs_parallel::Task third = rdrs_parallel::submit(40, 1, chunk, 2, first);
    std::this_thread::sleep_for(std::chrono::milliseconds(20));
    EXPECT_LE(peak.load(), 2);
    EXPECT_GE(ran.load(), 1);
    rdrs_parallel::wait(first);
    rdrs_parallel::wait(second);
    rdrs_parallel::wait(third);
    EXPECT_EQ(ran.load(), 120);
  }

  /* Jobs with equally few helpers take turns: 6 helpers, 7 jobs capped at
   * one helper each. The 7th gets help before any of the others is fully
   * claimed, instead of losing every tie to the older jobs. */
  {
    constexpr int kJobs = 7, kChunks = 60;
    std::vector<std::atomic<int>> helped(kJobs);
    std::vector<rdrs_parallel::Task> tasks;
    const auto self = std::this_thread::get_id();
    for (int j = 0; j < kJobs; j++) {
      tasks.push_back(rdrs_parallel::submit(
          kChunks, 1,
          [&helped, j, self](std::size_t, std::size_t) {
            if (std::this_thread::get_id() != self) helped[j]++;
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
          },
          1));
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(25));
    const int lastHelped = helped[kJobs - 1].load();
    for (auto &task : tasks) rdrs_parallel::wait(task);
    EXPECT_GE(lastHelped, 3) << "the newest job got no turn";
  }

  /* max_helpers 0 runs on the caller at submit; an empty task is done. */
  {
    int ran = 0;
    rdrs_parallel::Task task = rdrs_parallel::submit(
        10, 1, [&](std::size_t b, std::size_t e) { ran += int(e - b); }, 0);
    EXPECT_EQ(task, nullptr);
    EXPECT_EQ(ran, 10);
    rdrs_parallel::wait(task);
    rdrs_parallel::wait(rdrs_parallel::submit(
        0, 1, [](std::size_t, std::size_t) {}));
  }

  /* An exception in a chunk reaches wait(). */
  {
    rdrs_parallel::Task task = rdrs_parallel::submit(
        50, 1, [](std::size_t b, std::size_t) {
          if (b == 17) throw std::runtime_error("x");
        });
    EXPECT_THROW(rdrs_parallel::wait(task), std::runtime_error);
  }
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
