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

#ifndef STORAGE_NDB_REST_SERVER2_SERVER_SRC_BATCH_PROGRESS_HPP_
#define STORAGE_NDB_REST_SERVER2_SERVER_SRC_BATCH_PROGRESS_HPP_

#include <ndb_types.h>

/*
 * Lets the caller of pk_batch_read work on the first operations of a batch
 * while NDB still reads the later ones: pk_batch_read writes the responses
 * of the operations in order as their reads complete and reports how far
 * it got. Both calls come on the thread that called pk_batch_read, between
 * polls of NDB.
 */
struct RS_BatchProgress {
  virtual ~RS_BatchProgress() = default;
  /* An attempt starts. The responses of an earlier attempt (a retry after
   * a transient error) are about to be rewritten: stop using them. */
  virtual void restart() = 0;
  /* The responses of operations [0, done) are written. */
  virtual void ready(Uint32 done) = 0;
  /* How many of the entries handed over by ready() are still being worked
   * on. Only the fault injection below asks. */
  virtual Uint32 pending() const { return 0; }
};

/* Test-only fault injection, inert unless the environment variable
 * RDRS_TEST_FAIL_BATCH_WHILE_DECODING is set when rdrs2 starts (as the
 * MTR test rdrs2-golang.feature_store_batch_retry does). The first attempt
 * of each batch read with an RS_BatchProgress then fails with a transient
 * NDB error (266) as soon as entries it handed over are still pending(),
 * so the read is retried while they are worked on. Mirrors the getenv()
 * precedent RDRS_TTL_PURGE_FAIL_GETTABLE. */
bool rdrs_test_fail_batch_while_decoding();

#endif  // STORAGE_NDB_REST_SERVER2_SERVER_SRC_BATCH_PROGRESS_HPP_
