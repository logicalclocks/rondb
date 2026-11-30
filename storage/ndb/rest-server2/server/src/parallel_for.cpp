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
#include <exception>
#include <memory>
#include <mutex>
#include <thread>
#include <vector>

namespace rdrs_parallel {

namespace detail {

struct Job {
  const std::function<void(std::size_t, std::size_t)> *fn = nullptr;
  std::function<void(std::size_t, std::size_t)> owned_fn;  // submit()
  std::size_t n = 0;
  std::size_t grain = 1;
  std::size_t chunks = 0;
  std::size_t max_helpers = 0;
  /* Helpers in a chunk of this job, or of every job of a request that
   * submitted several with share_with (shared): under Pool::mutex. */
  std::shared_ptr<std::size_t> active = std::make_shared<std::size_t>(0);
  std::atomic<std::size_t> next{0};  // next chunk to claim
  std::atomic<std::size_t> done{0};  // chunks finished
  std::atomic<bool> failed{false};
  std::exception_ptr error;          // written once, by whoever sets failed
  std::mutex wait_mutex;             // the owner sleeps on wait_cv for the
  std::condition_variable wait_cv;   // chunks helpers still run

  /* Claim and run one chunk; false when none is left. fn is only touched
   * after a successful claim, and the owner waits for every claimed chunk,
   * so fn (on the owner's stack for parallel_for, in owned_fn for submit)
   * outlives every use. */
  bool runOne() {
    const std::size_t c = next.fetch_add(1, std::memory_order_relaxed);
    if (c >= chunks) return false;
    const std::size_t b = c * grain;
    const std::size_t e = b + grain < n ? b + grain : n;
    try {
      (*fn)(b, e);
    } catch (...) {
      if (!failed.exchange(true)) error = std::current_exception();
    }
    if (done.fetch_add(1, std::memory_order_acq_rel) + 1 == chunks) {
      /* Taking the mutex orders this notify after the owner's check of
       * `done` in wait_cv.wait(), so the wakeup cannot be lost. */
      std::lock_guard<std::mutex> lock(wait_mutex);
      wait_cv.notify_one();
    }
    return true;
  }
  bool exhausted() const {
    return next.load(std::memory_order_relaxed) >= chunks;
  }
};

}  // namespace detail

namespace {

using detail::Job;

struct Pool {
  std::mutex mutex;
  std::condition_variable cv;
  std::vector<std::shared_ptr<Job>> jobs;  // jobs with unclaimed chunks
  std::vector<std::thread> threads;
  std::atomic<bool> stopping{false};

  /* The job with unclaimed chunks that has the fewest helpers, below its
   * cap; null if there is none. Drops fully claimed jobs. The pick moves
   * to the back of the list, so jobs with equally few helpers take turns
   * instead of the oldest winning every tie. Under mutex. */
  std::shared_ptr<Job> pick() {
    constexpr std::size_t kNone = SIZE_MAX;
    std::size_t best = kNone;
    for (std::size_t i = 0; i < jobs.size();) {
      Job *job = jobs[i].get();
      if (job->exhausted()) {
        jobs.erase(jobs.begin() + i);
        continue;
      }
      if (*job->active < job->max_helpers &&
          (best == kNone || *job->active < *jobs[best]->active)) {
        best = i;
      }
      i++;
    }
    if (best == kNone) return nullptr;
    std::rotate(jobs.begin() + best, jobs.begin() + best + 1, jobs.end());
    return jobs.back();
  }

  /* A helper runs one chunk at a time and then picks again, so concurrent
   * requests share the helpers evenly and a new request gets help within
   * one chunk, however large the requests already running are. */
  void run() {
    std::unique_lock<std::mutex> lock(mutex);
    for (;;) {
      if (stopping) return;
      std::shared_ptr<Job> job = pick();
      if (job == nullptr) {
        cv.wait(lock);
        continue;
      }
      (*job->active)++;
      lock.unlock();
      job->runOne();
      lock.lock();
      (*job->active)--;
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
   * adds to a job list nobody serves and does all its chunks itself. */
}

unsigned helpers() {
  return g_pool == nullptr || g_pool->stopping
             ? 0
             : static_cast<unsigned>(g_pool->threads.size());
}

namespace {

std::shared_ptr<Job> make_job(std::size_t n, std::size_t grain,
                              std::size_t max_helpers) {
  auto job = std::make_shared<Job>();
  job->n = n;
  job->grain = grain;
  job->chunks = (n + grain - 1) / grain;
  job->max_helpers = max_helpers;
  return job;
}

/* Queue the job for the helpers and wake up to `wake_max` of them. */
void publish(const std::shared_ptr<Job> &job, std::size_t wake_max) {
  const std::size_t wake = std::min({wake_max, job->max_helpers,
                                     g_pool->threads.size()});
  {
    std::lock_guard<std::mutex> lock(g_pool->mutex);
    g_pool->jobs.push_back(job);
  }
  if (wake == g_pool->threads.size()) {
    g_pool->cv.notify_all();
  } else {
    for (std::size_t i = 0; i < wake; i++) g_pool->cv.notify_one();
  }
}

void finish(Job *job) {
  while (job->runOne()) {
  }

  /* Wait for the chunks helpers claimed. They are short: spin a little,
   * then sleep instead of taking CPU from helpers and other requests. */
  for (unsigned spins = 0; spins < 200; spins++) {
    if (job->done.load(std::memory_order_acquire) == job->chunks) break;
  }
  if (job->done.load(std::memory_order_acquire) < job->chunks) {
    std::unique_lock<std::mutex> lock(job->wait_mutex);
    job->wait_cv.wait(lock, [&] {
      return job->done.load(std::memory_order_acquire) == job->chunks;
    });
  }
  if (job->failed.load()) std::rethrow_exception(job->error);
}

}  // namespace

void parallel_for(std::size_t n, std::size_t grain,
                  const std::function<void(std::size_t, std::size_t)> &fn,
                  std::size_t max_helpers) {
  if (grain == 0) grain = 1;
  if (n == 0) return;
  if (g_pool == nullptr || n <= grain || max_helpers == 0) {
    fn(0, n);
    return;
  }
  auto job = make_job(n, grain, max_helpers);
  job->fn = &fn;
  /* The caller works too, so one chunk fewer needs a helper. */
  publish(job, job->chunks - 1);
  finish(job.get());
}

Task submit(std::size_t n, std::size_t grain,
            std::function<void(std::size_t, std::size_t)> fn,
            std::size_t max_helpers, const Task &share_with) {
  if (grain == 0) grain = 1;
  if (n == 0) return nullptr;
  if (g_pool == nullptr || g_pool->stopping || max_helpers == 0) {
    fn(0, n);
    return nullptr;
  }
  auto job = make_job(n, grain, max_helpers);
  job->owned_fn = std::move(fn);
  job->fn = &job->owned_fn;
  if (share_with != nullptr) job->active = share_with->active;
  publish(job, job->chunks);
  return job;
}

void wait(const Task &task) {
  if (task != nullptr) finish(task.get());
}

}  // namespace rdrs_parallel
