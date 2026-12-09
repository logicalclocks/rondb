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

/* The estimate behind the read window's byte cap (read_window.hpp). The
 * window itself is covered end to end by the Go tests
 * TestReadWindowByteCapWideRows (batchpkread) and
 * TestReadWindowLearnsFeatureGroupRowSize (batchfeaturestore). */

#include <gtest/gtest.h>

#include "read_window.hpp"

using rdrs_read_window::charge;
using rdrs_read_window::kColumnHeaderBytes;
using rdrs_read_window::learn;
using rdrs_read_window::note;

namespace {

constexpr Uint64 kBudget = 1024 * 1024;  // MaxBytesPerNdbExecute default

/* How many reads of one charge fit the budget. */
Uint64 readsThatFit(Uint32 one) { return kBudget / one; }

}  // namespace

TEST(ReadWindow, ChargesTheDeclaredSizeUntilSomethingIsLearned) {
  EXPECT_EQ(charge(20006, 0), 20006u);
  EXPECT_EQ(charge(0, 0), 1u);  // never free
}

TEST(ReadWindow, ChargesTheLearnedSizeWithAQuarterMarginUpToDeclared) {
  EXPECT_EQ(charge(20006, 4000), 5000u);
  EXPECT_EQ(charge(20006, 19000), 20006u);  // the margin never exceeds it
  EXPECT_EQ(charge(4000, 4000), 4000u);
}

TEST(ReadWindow, LearnsUpFastAndDownSlowly) {
  EXPECT_EQ(learn(0, 3000), 3000u);
  EXPECT_EQ(learn(3000, 3000), 3000u);
  EXPECT_EQ(learn(1000, 3000), 2000u);    // halfway up at once
  EXPECT_EQ(learn(3000, 1400), 2900u);    // a sixteenth down
  EXPECT_EQ(learn(0, 0), 1u);             // 0 stays "nothing learned"
  /* One wide row among narrow ones widens the margin at once. */
  Uint32 learned = 0;
  for (int i = 0; i < 100; i++) learned = learn(learned, 3000);
  learned = learn(learned, 30000);
  EXPECT_GE(learned, 16500u);
}

TEST(ReadWindow, NoteUpdatesTheHintAndKeepsASettledOne) {
  note(nullptr, 3000);  // no hint: nothing to update
  RS_RowSizeHint hint;
  note(&hint, 3000);
  EXPECT_EQ(hint.bytes.load(), 3000u);
  note(&hint, 3010);  // up halfway
  EXPECT_EQ(hint.bytes.load(), 3005u);
  note(&hint, 3000);  // within 16 bytes below: settled
  EXPECT_EQ(hint.bytes.load(), 3005u);
  note(&hint, 1405);  // a sixteenth down
  EXPECT_EQ(hint.bytes.load(), 2905u);
}

TEST(ReadWindow, ConvergesOnASteadyRowSize) {
  Uint32 learned = learn(0, 30000);  // an outlier first
  for (int i = 0; i < 400; i++) learned = learn(learned, 3000);
  EXPECT_LT(learned, 3100u);
  EXPECT_GE(learned, 3000u);
}

/* The batch feature store benchmark: one varbinary(20000) feature holding
 * about 2.9 KB. Declared, a 1 MiB window holds 52 reads; once learned,
 * the full 256. */
TEST(ReadWindow, BenchmarkRowsKeepTheFullWindowOnceLearned) {
  const Uint32 declared = kColumnHeaderBytes + 20000 + 2;
  EXPECT_EQ(readsThatFit(charge(declared, 0)), 52u);
  Uint32 learned = 0;
  for (int i = 0; i < 10; i++) {
    learned = learn(learned, kColumnHeaderBytes + 2 + 2948);
  }
  EXPECT_GE(readsThatFit(charge(declared, learned)), 256u);
}

/* Rows that fill a wide column are charged their size: 34 in 1 MiB, not
 * the 256 the operation count alone would send. */
TEST(ReadWindow, WideRowsShrinkTheWindow) {
  const Uint32 declared = kColumnHeaderBytes + 30000 + 2;
  Uint32 learned = 0;
  for (int i = 0; i < 10; i++) learned = learn(learned, declared - 100);
  EXPECT_EQ(readsThatFit(charge(declared, learned)), 34u);
}
