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

#ifndef STORAGE_NDB_REST_SERVER2_SERVER_SRC_NAME_GROUPS_HPP_
#define STORAGE_NDB_REST_SERVER2_SERVER_SRC_NAME_GROUPS_HPP_

#include <functional>
#include <string_view>

#include <ndb_types.h>

/* The scratch entries group_names needs for n names: a power of two at
 * least twice n, so the table stays at most half full. */
inline Uint32 name_group_slots(Uint32 n) {
  Uint32 slots = 1;
  while (slots < 2 * n) {
    slots <<= 1;
  }
  return slots;
}

/*
 * RONDB-1158: sets group[i] to the index of names[i] among the distinct
 * names, numbered in first-seen order, and returns how many there are.
 * slots is scratch of name_group_slots(n) entries, which the caller takes
 * from the request's arena. A batch can name as many databases as it has
 * operations (MaxOperationsPerBatchRequest), so each name is found through
 * an open-addressing table of the first index holding each distinct name,
 * not by comparing it with every name before it.
 */
template <typename Equal = std::equal_to<std::string_view>>
Uint32 group_names(const std::string_view *names, Uint32 n, Uint32 *group,
                   Uint32 *slots, Equal equal = Equal()) {
  constexpr Uint32 EMPTY = ~Uint32(0);
  const Uint32 num_slots = name_group_slots(n);
  const Uint32 mask = num_slots - 1;
  for (Uint32 s = 0; s < num_slots; s++) {
    slots[s] = EMPTY;
  }
  Uint32 count = 0;
  for (Uint32 i = 0; i < n; i++) {
    Uint32 s = Uint32(std::hash<std::string_view>{}(names[i])) & mask;
    while (slots[s] != EMPTY && !equal(names[slots[s]], names[i])) {
      s = (s + 1) & mask;
    }
    if (slots[s] == EMPTY) {
      slots[s] = i;
      group[i] = count++;
    } else {
      group[i] = group[slots[s]];
    }
  }
  return count;
}

#endif  // STORAGE_NDB_REST_SERVER2_SERVER_SRC_NAME_GROUPS_HPP_
