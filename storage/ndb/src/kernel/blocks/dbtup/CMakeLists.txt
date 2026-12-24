# Copyright (c) 2008, 2026, Oracle and/or its affiliates.
#  Use is subject to license terms.
#
# This program is free software; you can redistribute it and/or modify
# it under the terms of the GNU General Public License, version 2.0,
# as published by the Free Software Foundation.
#
# This program is designed to work with certain software (including
# but not limited to OpenSSL) that is licensed under separate terms,
# as designated in a particular file or component or in included license
# documentation.  The authors of MySQL hereby grant you an additional
# permission to link the program and your derivative works with the
# separately licensed software that they have either included with
# the program or referenced in the documentation.
#
# This program is distributed in the hope that it will be useful,
# but WITHOUT ANY WARRANTY; without even the implied warranty of
# MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
# GNU General Public License, version 2.0, for more details.
#
# You should have received a copy of the GNU General Public License
# along with this program; if not, write to the Free Software
# Foundation, Inc., 51 Franklin St, Fifth Floor, Boston, MA 02110-1301  USA

# Unit test of the TTL expiry decision (include/util/ttl_expiry.hpp):
# asserts the optimized integer compare in Dbtup::checkTTL keeps the exact
# verdict of the original mysys/my_time.cc calendar path, and checks the
# BIGINT TTL column functions against an oracle.
NDB_ADD_TEST(ttl_expiry-t ttl_expiry-t.cpp LIBS ndbgeneral)

# GROUP BY hash table (AggHashTable.hpp): linear-hashing growth and the
# growth hint (m3_run6_plan.md D1a), with its own segment allocator.
NDB_ADD_TEST(gb_hash_table-t gb_hash_table-t.cpp LIBS ndbgeneral ndbportlib)

# RONDB-1056 — JIT arena substrate (Phase 0).
ADD_SUBDIRECTORY(jit)
