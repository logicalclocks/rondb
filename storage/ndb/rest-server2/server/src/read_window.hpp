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

#ifndef STORAGE_NDB_REST_SERVER2_SERVER_SRC_READ_WINDOW_HPP_
#define STORAGE_NDB_REST_SERVER2_SERVER_SRC_READ_WINDOW_HPP_

#include <ndb_types.h>

#include <algorithm>
#include <atomic>

/*
 * The bytes a batch read has in flight to NDB are capped, as well as the
 * number of reads (Internal.MaxBytesPerNdbExecute next to
 * MaxOperationsPerNdbExecute). The rows of a batch's reads all come back
 * through the data nodes' send buffers towards this rdrs2, which every
 * request shares: 256 reads of 30 KB rows are 7.7 MB, about a whole
 * default 8 MB send buffer.
 *
 * Unlike a scan, whose data node ends a batch at its byte limit, a key
 * read always returns its whole row, so a read is charged an estimate
 * before it is sent: the declared maximum of the columns it reads, or,
 * once reads of its feature group (or of its table, within one batch)
 * have completed, the learned size of their actual rows with a margin.
 * Feature columns are declared far larger than what they hold (20 KB
 * declared, 2.9 KB actual in the batch feature store benchmark), so the
 * declared size alone would shrink the window for no reason.
 */

/* The learned size of one read's actual row, in the same bytes as
 * rdrs_read_window::declared/actual count them. 0 = nothing learned.
 * Updated with relaxed atomics and no lock: concurrent requests may lose
 * an update, which only shifts the estimate a little. */
struct RS_RowSizeHint {
  std::atomic<Uint32> bytes{0};
};

namespace rdrs_read_window {

/* Bytes charged for one column of a read besides its value: the
 * AttributeHeader word NDB sends with it. */
constexpr Uint32 kColumnHeaderBytes = 4;

/* The charge of a read: `declared` until something is learned, then the
 * learned size plus a quarter, never more than declared. */
inline Uint32 charge(Uint32 declared, Uint32 learned) {
  if (learned == 0) return std::max<Uint32>(declared, 1);
  const Uint64 margin = static_cast<Uint64>(learned) * 5 / 4;
  return static_cast<Uint32>(
    std::max<Uint64>(1, std::min<Uint64>(margin, std::max<Uint32>(declared, 1))));
}

/* The next learned size after a read of `actual` bytes: up at least
 * halfway at once, down by a sixteenth of the difference. A larger row
 * widens the margin straight away; a run of small ones narrows it
 * slowly. */
inline Uint32 learn(Uint32 learned, Uint32 actual) {
  actual = std::max<Uint32>(actual, 1);
  if (learned == 0) return actual;
  if (actual >= learned) return learned + (actual - learned + 1) / 2;
  return learned - (learned - actual) / 16;
}

inline void note(RS_RowSizeHint *hint, Uint32 actual) {
  if (hint == nullptr) return;
  const Uint32 learned = hint->bytes.load(std::memory_order_relaxed);
  const Uint32 next = learn(learned, actual);
  /* A feature group's hint is shared by every request on its feature
   * view, and on a steady workload it stops changing: no store then, so
   * the reads of concurrent requests do not pass its cache line around. */
  if (next != learned) {
    hint->bytes.store(next, std::memory_order_relaxed);
  }
}

/* Times a batch read stopped adding reads to its window because the
 * bytes in flight would exceed the cap (rdrs_read_window_byte_cap_total
 * in /metrics). */
extern std::atomic<Uint64> g_byte_cap_holds;

}  // namespace rdrs_read_window

#endif  // STORAGE_NDB_REST_SERVER2_SERVER_SRC_READ_WINDOW_HPP_
