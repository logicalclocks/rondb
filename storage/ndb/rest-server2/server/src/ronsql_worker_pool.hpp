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

#ifndef STORAGE_NDB_REST_SERVER2_SERVER_SRC_RONSQL_WORKER_POOL_HPP_
#define STORAGE_NDB_REST_SERVER2_SERVER_SRC_RONSQL_WORKER_POOL_HPP_

#include <condition_variable>
#include <deque>
#include <map>
#include <memory>
#include <mutex>
#include <utility>
#include <vector>

#include <ndb_types.h>
#include <NdbTick.h>
#include "NdbThread.h"

/*
 * RonSQL worker pool (RONDB-1124, m3_run6_plan.md B2).
 *
 * A /ronsql statement used to run on the drogon IO loop that received it.
 * On Linux every IO loop has its own SO_REUSEPORT listener, so the kernel
 * decides which connections share a loop, and a statement that runs for
 * milliseconds or seconds stalled every other request of its loop -
 * pk-reads included - outside any server-side timing (census run 6: RonSQL
 * T=8 p99 +15-50 % in about 40 % of the cases).
 *
 * The /ronsql controller now parses, validates and authorizes a request on
 * its IO loop and submits it here.  A worker executes it with its own Ndb
 * object (a thread index of its own in RDRSRonDBConnectionPool) and calls
 * the drogon callback, which queues the send back onto the connection's
 * loop.  The pool is also this server's admission limit for RonSQL: at
 * most NumThreads statements run at once and at most MaxQueuedRequests
 * wait; a request beyond that fails at once with 503 (temporary).
 *
 * RONDB-1124 (ronsql_release_plan.md B2): the pool also watches the
 * deadlines of the statements.  One thread waits for the earliest
 * registered deadline and calls deadline_passed() of its Deadline (the
 * request's answer, which sends 504 and cancels the statement), so the
 * client is answered at its deadline while the worker still waits for
 * the data nodes, in the close of a scan, say.  The watcher holds weak
 * references only, and a request removes its deadline when it ends.  A
 * trantor timer per request would not do: an invalidated one stays in
 * its queue until it expires, 600 s by default.
 */
class RonSQLWorkerPool {
 public:
  class Job {
   public:
    virtual ~Job() = default;
    /*
     * Execute the job on a worker.  worker_no counts from 1 (0 is kept for
     * "ran on the IO loop"), ndb_thread_index is the worker's index in
     * RDRSRonDBConnectionPool and queue_us the time the job waited for a
     * worker.  The job is destroyed right after run() returns.
     */
    virtual void run(Uint32 worker_no,
                     Uint32 ndb_thread_index,
                     Uint64 queue_us) = 0;
    /*
     * The pool stopped before the job ran: answer the client (503).
     */
    virtual void cancel() = 0;
    /*
     * B2: the job was answered or cancelled while it waited (its deadline
     * passed); a worker drops it without running it.
     */
    virtual bool dropped() const { return false; }

   private:
    friend class RonSQLWorkerPool;
    NDB_TICKS m_enqueued;
  };

  /* B2: what the deadline watcher calls at a deadline. */
  class Deadline {
   public:
    virtual ~Deadline() = default;
    /* Called on the watcher thread, at most once. */
    virtual void deadline_passed() = 0;
  };
  /* A registered deadline: (deadline_ms, sequence number). */
  typedef std::pair<Uint64, Uint64> DeadlineId;

  enum class SubmitResult {
    OK,          // queued; the pool owns the job
    QUEUE_FULL,  // MaxQueuedRequests jobs are waiting
    STOPPED      // the pool is stopping (server shutdown)
  };

  RonSQLWorkerPool(Uint32 num_workers,
                   Uint32 max_queued,
                   Uint32 first_ndb_thread_index,
                   Uint32 stack_size);
  ~RonSQLWorkerPool();
  RonSQLWorkerPool(const RonSQLWorkerPool &) = delete;
  RonSQLWorkerPool &operator=(const RonSQLWorkerPool &) = delete;

  /* Start the worker threads; false if a thread could not be created. */
  bool start();

  /*
   * Queue a job.  On OK the pool takes ownership and `job` is left empty;
   * otherwise `job` is untouched and the caller answers the client.
   */
  SubmitResult submit(std::unique_ptr<Job> &job);

  /*
   * Stop accepting jobs, cancel the queued ones and wait for the running
   * ones to finish.  Idempotent, but not to be called concurrently with
   * itself.  Call it while the drogon IO loops still run, so that the
   * responses of the finishing and cancelled jobs are sent.
   */
  void stop();

  Uint32 max_queued() const { return m_max_queued; }
  Uint32 num_workers() const { return m_num_workers; }

  /*
   * B2: call deadline->deadline_passed() at deadline_ms (the clock of
   * NdbTick_CurrentMillisecond()), unless remove_deadline() came first or
   * the Deadline is gone by then.  Both may be called from any thread;
   * removing a deadline that was passed already does nothing.
   */
  DeadlineId add_deadline(Uint64 deadline_ms,
                          const std::weak_ptr<Deadline> &deadline);
  void remove_deadline(const DeadlineId &id);

 private:
  struct WorkerArg {
    RonSQLWorkerPool *pool;
    Uint32 worker_no;
  };
  static void *worker_main(void *arg);
  void worker_loop(Uint32 worker_no);
  static void *deadline_main(void *arg);
  void deadline_loop();

  const Uint32 m_num_workers;
  const Uint32 m_max_queued;
  const Uint32 m_first_ndb_thread_index;
  const Uint32 m_stack_size;

  std::mutex m_mutex;
  std::condition_variable m_cond;
  std::deque<std::unique_ptr<Job>> m_queue;  // protected by m_mutex
  bool m_stopping = false;                   // protected by m_mutex

  std::vector<WorkerArg> m_args;
  std::vector<NdbThread *> m_threads;

  // B2: the deadline watcher, all protected by m_deadline_mutex.
  std::mutex m_deadline_mutex;
  std::condition_variable m_deadline_cond;
  std::map<DeadlineId, std::weak_ptr<Deadline>> m_deadlines;
  Uint64 m_deadline_seq = 0;
  bool m_deadline_stopping = false;
  NdbThread *m_deadline_thread = nullptr;
};

/* Created in main.cc when RonSQL.NumThreads > 0, otherwise nullptr and
 * /ronsql statements execute on the IO loop that received them. */
extern RonSQLWorkerPool *g_ronsql_worker_pool;

#endif  // STORAGE_NDB_REST_SERVER2_SERVER_SRC_RONSQL_WORKER_POOL_HPP_
