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

#include "parallel_for.hpp"

#include <algorithm>
#include <atomic>
#include <condition_variable>
#include <deque>
#include <exception>
#include <memory>
#include <mutex>
#include <thread>
#include <vector>

namespace rdrs_parallel {

namespace {

struct Job {
  const std::function<void(std::size_t, std::size_t)> *fn = nullptr;
  std::size_t n = 0;
  std::size_t grain = 1;
  std::size_t chunks = 0;
  std::atomic<std::size_t> next{0};  // next chunk to claim
  std::atomic<std::size_t> done{0};  // chunks finished
  std::atomic<bool> failed{false};
  std::exception_ptr error;          // written once, by whoever sets failed

  /* Claim and run chunks until none are left. fn is only touched after a
   * successful claim, and the owner waits for every claimed chunk, so fn
   * (which lives on the owner's stack) outlives every use. */
  void work() {
    for (;;) {
      const std::size_t c = next.fetch_add(1, std::memory_order_relaxed);
      if (c >= chunks) return;
      const std::size_t b = c * grain;
      const std::size_t e = b + grain < n ? b + grain : n;
      try {
        (*fn)(b, e);
      } catch (...) {
        if (!failed.exchange(true)) error = std::current_exception();
      }
      done.fetch_add(1, std::memory_order_release);
    }
  }
  bool exhausted() const {
    return next.load(std::memory_order_relaxed) >= chunks;
  }
};

struct Pool {
  std::mutex mutex;
  std::condition_variable cv;
  std::deque<std::shared_ptr<Job>> queue;
  std::vector<std::thread> threads;
  std::atomic<bool> stopping{false};

  void run() {
    for (;;) {
      std::shared_ptr<Job> job;
      {
        std::unique_lock<std::mutex> lock(mutex);
        cv.wait(lock, [this] { return stopping || !queue.empty(); });
        if (stopping) return;
        /* Help the oldest job; drop jobs that are fully claimed. */
        while (!queue.empty() && queue.front()->exhausted()) queue.pop_front();
        if (queue.empty()) continue;
        job = queue.front();
      }
      job->work();
    }
  }
};

Pool *g_pool = nullptr;

}  // namespace

void start(unsigned threads) {
  if (g_pool != nullptr || threads == 0) return;
  g_pool = new Pool();
  g_pool->threads.reserve(threads);
  for (unsigned i = 0; i < threads; i++) {
    g_pool->threads.emplace_back([] { g_pool->run(); });
  }
}

void stop() {
  if (g_pool == nullptr) return;
  {
    std::lock_guard<std::mutex> lock(g_pool->mutex);
    g_pool->stopping = true;
  }
  g_pool->cv.notify_all();
  for (std::thread &t : g_pool->threads) t.join();
  /* The Pool itself stays: a request still finishing during shutdown then
   * pushes to a queue nobody serves and does all its chunks itself. */
}

unsigned helpers() {
  return g_pool == nullptr || g_pool->stopping
             ? 0
             : static_cast<unsigned>(g_pool->threads.size());
}

void parallel_for(std::size_t n, std::size_t grain,
                  const std::function<void(std::size_t, std::size_t)> &fn) {
  if (grain == 0) grain = 1;
  if (n == 0) return;
  if (g_pool == nullptr || n <= grain) {
    fn(0, n);
    return;
  }
  auto job = std::make_shared<Job>();
  job->fn = &fn;
  job->n = n;
  job->grain = grain;
  job->chunks = (n + grain - 1) / grain;
  const std::size_t wake =
      std::min<std::size_t>(job->chunks - 1, g_pool->threads.size());
  {
    std::lock_guard<std::mutex> lock(g_pool->mutex);
    g_pool->queue.push_back(job);
  }
  if (wake == g_pool->threads.size()) {
    g_pool->cv.notify_all();
  } else {
    for (std::size_t i = 0; i < wake; i++) g_pool->cv.notify_one();
  }

  job->work();

  /* Wait for the chunks helpers claimed; they are short, so spin, then
   * yield if a helper was preempted. */
  for (unsigned spins = 0;
       job->done.load(std::memory_order_acquire) < job->chunks; spins++) {
    if (spins > 2000) std::this_thread::yield();
  }
  if (job->failed.load()) std::rethrow_exception(job->error);
}

}  // namespace rdrs_parallel
