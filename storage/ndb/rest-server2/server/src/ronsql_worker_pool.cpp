/*
 * Copyright (c) 2026, 2026, Hopsworks and/or its affiliates.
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

#include "ronsql_worker_pool.hpp"

#include <chrono>
#include <cstdio>
#include <utility>

RonSQLWorkerPool *g_ronsql_worker_pool = nullptr;

RonSQLWorkerPool::RonSQLWorkerPool(Uint32 num_workers,
                                   Uint32 max_queued,
                                   Uint32 first_ndb_thread_index,
                                   Uint32 stack_size)
    : m_num_workers(num_workers),
      m_max_queued(max_queued),
      m_first_ndb_thread_index(first_ndb_thread_index),
      m_stack_size(stack_size) {}

RonSQLWorkerPool::~RonSQLWorkerPool() {
  stop();
}

bool RonSQLWorkerPool::start() {
  m_args.resize(m_num_workers);
  m_threads.reserve(m_num_workers);
  for (Uint32 i = 0; i < m_num_workers; i++) {
    m_args[i].pool = this;
    m_args[i].worker_no = i + 1;
    char name[32];
    snprintf(name, sizeof(name), "RonSQLWorker%u", i + 1);
    NdbThread *thread = NdbThread_Create(RonSQLWorkerPool::worker_main,
                                         (NDB_THREAD_ARG *)&m_args[i],
                                         m_stack_size,
                                         name,
                                         NDB_THREAD_PRIO_MEAN);
    if (thread == nullptr) {
      fprintf(stderr, "Failed to start RonSQL worker thread %u of %u\n",
              i + 1, m_num_workers);
      return false;
    }
    m_threads.push_back(thread);
  }
  // B2: the deadline watcher.
  m_deadline_thread = NdbThread_Create(RonSQLWorkerPool::deadline_main,
                                       (NDB_THREAD_ARG *)this,
                                       m_stack_size,
                                       "RonSQLDeadlines",
                                       NDB_THREAD_PRIO_MEAN);
  if (m_deadline_thread == nullptr) {
    fprintf(stderr, "Failed to start the RonSQL deadline thread\n");
    return false;
  }
  return true;
}

RonSQLWorkerPool::DeadlineId
RonSQLWorkerPool::add_deadline(Uint64 deadline_ms,
                               const std::weak_ptr<Deadline> &deadline) {
  bool first;
  DeadlineId id;
  {
    std::lock_guard<std::mutex> guard(m_deadline_mutex);
    id = DeadlineId(deadline_ms, ++m_deadline_seq);
    m_deadlines.emplace(id, deadline);
    first = (m_deadlines.begin()->first == id);
  }
  // The watcher sleeps until the earliest deadline; this one is earlier.
  if (first) m_deadline_cond.notify_one();
  return id;
}

void RonSQLWorkerPool::remove_deadline(const DeadlineId &id) {
  std::lock_guard<std::mutex> guard(m_deadline_mutex);
  m_deadlines.erase(id);
}

void *RonSQLWorkerPool::deadline_main(void *arg) {
  static_cast<RonSQLWorkerPool *>(arg)->deadline_loop();
  return nullptr;
}

void RonSQLWorkerPool::deadline_loop() {
  std::unique_lock<std::mutex> lock(m_deadline_mutex);
  while (!m_deadline_stopping) {
    if (m_deadlines.empty()) {
      m_deadline_cond.wait(lock);
      continue;
    }
    const Uint64 first_ms = m_deadlines.begin()->first.first;
    const Uint64 now_ms = NdbTick_CurrentMillisecond();
    if (first_ms > now_ms) {
      m_deadline_cond.wait_for(lock,
                               std::chrono::milliseconds(first_ms - now_ms));
      continue;
    }
    std::weak_ptr<Deadline> passed = m_deadlines.begin()->second;
    m_deadlines.erase(m_deadlines.begin());
    lock.unlock();
    {
      // Outside the lock: the call answers the client, and the last
      // reference may go here and remove its (erased) deadline.
      std::shared_ptr<Deadline> deadline = passed.lock();
      if (deadline != nullptr) deadline->deadline_passed();
    }
    lock.lock();
  }
}

RonSQLWorkerPool::SubmitResult
RonSQLWorkerPool::submit(std::unique_ptr<Job> &job) {
  job->m_enqueued = NdbTick_getCurrentTicks();
  {
    std::lock_guard<std::mutex> guard(m_mutex);
    if (m_stopping) {
      return SubmitResult::STOPPED;
    }
    if (m_queue.size() >= m_max_queued) {
      return SubmitResult::QUEUE_FULL;
    }
    m_queue.push_back(std::move(job));
  }
  m_cond.notify_one();
  return SubmitResult::OK;
}

void RonSQLWorkerPool::stop() {
  std::deque<std::unique_ptr<Job>> cancelled;
  {
    std::lock_guard<std::mutex> guard(m_mutex);
    if (m_stopping) {
      return;  // stopped before (stop() is never called concurrently)
    }
    m_stopping = true;
    cancelled.swap(m_queue);
  }
  m_cond.notify_all();
  {
    // B2: stop the deadline watcher.  The finishing and cancelled jobs
    // still remove their deadlines, which nobody watches any more.
    std::lock_guard<std::mutex> guard(m_deadline_mutex);
    m_deadline_stopping = true;
  }
  m_deadline_cond.notify_all();
  if (m_deadline_thread != nullptr) {
    void *deadline_status;
    NdbThread_WaitFor(m_deadline_thread, &deadline_status);
    NdbThread_Destroy(&m_deadline_thread);
  }
  /* Answer the jobs that never ran; the workers finish the running ones
   * and then find the queue empty and exit. */
  for (auto &job : cancelled) {
    job->cancel();
  }
  cancelled.clear();
  for (NdbThread *&thread : m_threads) {
    void *status;
    NdbThread_WaitFor(thread, &status);
    NdbThread_Destroy(&thread);
  }
  m_threads.clear();
}

void *RonSQLWorkerPool::worker_main(void *arg) {
  WorkerArg *worker_arg = static_cast<WorkerArg *>(arg);
  worker_arg->pool->worker_loop(worker_arg->worker_no);
  return nullptr;
}

void RonSQLWorkerPool::worker_loop(Uint32 worker_no) {
  const Uint32 ndb_thread_index = m_first_ndb_thread_index + worker_no - 1;
  for (;;) {
    std::unique_ptr<Job> job;
    {
      std::unique_lock<std::mutex> lock(m_mutex);
      m_cond.wait(lock, [this] { return m_stopping || !m_queue.empty(); });
      if (m_queue.empty()) {
        return;  // stopping, and stop() took the queued jobs
      }
      job = std::move(m_queue.front());
      m_queue.pop_front();
    }
    if (job->dropped()) {
      continue;  // B2: answered or cancelled in the queue; destroyed here
    }
    const Uint64 queue_us =
        NdbTick_Elapsed(job->m_enqueued, NdbTick_getCurrentTicks()).microSec();
    job->run(worker_no, ndb_thread_index, queue_us);
  }
}
