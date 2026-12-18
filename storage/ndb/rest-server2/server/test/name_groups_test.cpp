/*
 * Copyright (C) 2026 Hopsworks AB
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

/*
 * RONDB-1158: group_names, which a batch read uses to group its operations
 * by database and its databases by rate limit identity. Cluster-free.
 */

#include <gtest/gtest.h>

#include <string>
#include <string_view>
#include <vector>

#include "name_groups.hpp"

namespace {

std::vector<Uint32> groups_of(const std::vector<std::string_view> &names,
                              Uint32 *count) {
  std::vector<Uint32> group(names.size());
  std::vector<Uint32> slots(name_group_slots((Uint32)names.size()));
  *count = group_names(names.data(), (Uint32)names.size(), group.data(),
                       slots.data());
  return group;
}

}  // namespace

TEST(NameGroups, NumbersDistinctNamesInFirstSeenOrder) {
  Uint32 count = 0;
  std::vector<Uint32> group =
    groups_of({"db_b", "db_a", "db_b", "db_c", "db_a", "db_b"}, &count);
  EXPECT_EQ(count, 3u);
  EXPECT_EQ(group, (std::vector<Uint32>{0, 1, 0, 2, 1, 0}));
}

TEST(NameGroups, EmptyNamesAreOneGroup) {
  // Every identity is empty with rate limits off: one unmetered group.
  Uint32 count = 0;
  std::vector<Uint32> group = groups_of({"", "", ""}, &count);
  EXPECT_EQ(count, 1u);
  EXPECT_EQ(group, (std::vector<Uint32>{0, 0, 0}));
}

TEST(NameGroups, NoNames) {
  Uint32 count = 7;
  EXPECT_TRUE(groups_of({}, &count).empty());
  EXPECT_EQ(count, 0u);
}

TEST(NameGroups, ComparisonsGrowWithTheNamesNotTheirSquare) {
  // A batch of the default MaxOperationsPerBatchRequest operations, each on
  // a database of its own. Comparing every name with all the names seen
  // before it takes n * (n - 1) / 2 comparisons, 8,386,560 here.
  const Uint32 n = 4096;
  std::vector<std::string> storage;
  storage.reserve(n);
  for (Uint32 i = 0; i < n; i++) {
    storage.push_back("db_" + std::to_string(i));
  }
  std::vector<std::string_view> names(storage.begin(), storage.end());
  std::vector<Uint32> group(n);
  std::vector<Uint32> slots(name_group_slots(n));
  Uint64 comparisons = 0;
  Uint32 count = group_names(
    names.data(), n, group.data(), slots.data(),
    [&comparisons](std::string_view a, std::string_view b) {
      comparisons++;
      return a == b;
    });
  EXPECT_EQ(count, n);
  for (Uint32 i = 0; i < n; i++) {
    ASSERT_EQ(group[i], i);
  }
  EXPECT_LE(comparisons, Uint64(4) * n);
}
