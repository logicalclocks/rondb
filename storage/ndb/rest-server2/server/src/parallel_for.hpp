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

#ifndef STORAGE_NDB_REST_SERVER2_SERVER_SRC_PARALLEL_FOR_HPP_
#define STORAGE_NDB_REST_SERVER2_SERVER_SRC_PARALLEL_FOR_HPP_

#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>

/*
 * A small pool of helper threads that lets one request spread independent
 * per-row work (decoding the feature values of a batch) over several cores,
 * to cut the latency of that request.
 *
 * The calling request thread always works on its own job: helpers only
 * join it. So a request is never slower than running the work serially,
 * plus one wakeup, even when every helper is busy with other requests;
 * under full load the helpers simply find nothing left to claim.
 *
 * Helpers are shared fairly between concurrent requests: a helper runs one
 * chunk at a time and then joins the request with the fewest helpers, and
 * each request can cap its helpers. One large request therefore cannot
 * hold all helpers while other requests run.
 */
namespace rdrs_parallel {

/* Start `threads` helpers; 0 (or never calling this) runs everything on the
 * calling thread. Call once, before serving requests. */
void start(unsigned threads);

/* Join the helpers. Requests must have stopped. */
void stop();

/* Run fn(begin, end) over [0, n) in chunks of `grain` items, on the calling
 * thread and at most `max_helpers` helpers at a time, and return when all
 * chunks are done. fn must be safe to run concurrently on disjoint ranges.
 * An exception thrown by fn is rethrown here (the first one). */
void parallel_for(std::size_t n, std::size_t grain,
                  const std::function<void(std::size_t, std::size_t)> &fn,
                  std::size_t max_helpers = SIZE_MAX);

/* Number of helper threads (0 when disabled). */
unsigned helpers();

namespace detail {
struct Job;
}

/* Work handed to the helpers that the caller collects later. */
using Task = std::shared_ptr<detail::Job>;

/* Like parallel_for, but return at once: up to `max_helpers` helpers start
 * on the chunks while the caller does something else (waits for NDB). fn is
 * kept in the task. With no helpers (or max_helpers 0) fn runs here, now,
 * and the result is null.
 *
 * A request that submits several tasks passes an earlier one (non-null) as
 * `share_with`: max_helpers then caps the helpers of all those tasks
 * together, not of each, and the pool shares helpers fairly between
 * requests, not tasks. */
Task submit(std::size_t n, std::size_t grain,
            std::function<void(std::size_t, std::size_t)> fn,
            std::size_t max_helpers = SIZE_MAX,
            const Task &share_with = nullptr);

/* Run the chunks of `task` no helper has claimed, then wait for the rest.
 * Rethrows the first exception of fn. A null task is done. */
void wait(const Task &task);

}  // namespace rdrs_parallel

#endif  // STORAGE_NDB_REST_SERVER2_SERVER_SRC_PARALLEL_FOR_HPP_
