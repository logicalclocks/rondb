/*
   Copyright (c) 2003, 2026, Oracle and/or its affiliates.
   Copyright (c) 2026, 2026, Hopsworks and/or its affiliates.

   This program is free software; you can redistribute it and/or modify
   it under the terms of the GNU General Public License, version 2.0,
   as published by the Free Software Foundation.

   This program is designed to work with certain software (including
   but not limited to OpenSSL) that is licensed under separate terms,
   as designated in a particular file or component or in included license
   documentation.  The authors of MySQL hereby grant you an additional
   permission to link the program and your derivative works with the
   separately licensed software that they have either included with
   the program or referenced in the documentation.

   This program is distributed in the hope that it will be useful,
   but WITHOUT ANY WARRANTY; without even the implied warranty of
   MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
   GNU General Public License, version 2.0, for more details.

   You should have received a copy of the GNU General Public License
   along with this program; if not, write to the Free Software
   Foundation, Inc., 51 Franklin St, Fifth Floor, Boston, MA 02110-1301  USA
*/

#ifndef DictCache_H
#define DictCache_H

#include <NdbCondition.h>
#include <ndb_types.h>
#include <BaseString.hpp>
#include <Ndb.hpp>
#include <NdbDictionary.hpp>
#include <NdbError.hpp>
#include <UtilBuffer.hpp>
#include <Vector.hpp>
#include "NdbLinHash.hpp"

class Ndb_local_table_info {
 public:
  static Ndb_local_table_info *create(NdbTableImpl *table_impl, Uint32 sz = 0);
  static void destroy(Ndb_local_table_info *);
  NdbTableImpl *m_table_impl;

  // range of cached tuple ids per thread
  Ndb::TupleIdRange m_tuple_id_range;

  // Points to the next entry in the owning Ndb's stale list of evicted cache
  // entries whose global-cache release is deferred (see park_stale_object).
  // Only set while this entry is parked; nullptr while it is live in the
  // local hash.
  Ndb_local_table_info *m_next_stale;

  Uint64 m_local_data[1];  // Must be last member. Used to access extra space.
 private:
  Ndb_local_table_info(NdbTableImpl *table_impl);
  ~Ndb_local_table_info();
};

/**
 * A non thread safe dict cache
 */
class LocalDictCache {
 public:
  LocalDictCache();
  ~LocalDictCache();

  Ndb_local_table_info *get(const BaseString &name);

  void put(const BaseString &name, Ndb_local_table_info *);
  void drop(const BaseString &name);
  // Unlink an entry from the hash and return it WITHOUT destroying it; the
  // caller takes ownership of the wrapper. Returns nullptr if nothing is
  // cached under name (unlike drop(), a miss is not asserted). Used to park
  // stale entries.
  Ndb_local_table_info *remove(const BaseString &name);

  NdbLinHash<Ndb_local_table_info> m_tableHash;  // On name
};

/**
 * A thread safe dict cache
 */
class GlobalDictCache : public NdbLockable {
 public:
  GlobalDictCache();
  ~GlobalDictCache();

  NdbTableImpl *get(const BaseString &name, int *error);

  NdbTableImpl *put(const BaseString &name, NdbTableImpl *);
  void release(const NdbTableImpl *, int invalidate = 0);

  void alter_table_rep(const BaseString &name, Uint32 tableId,
                       Uint32 tableVersion, bool altered);

  unsigned get_size();
  // RONDB-1186: the references held on the cached versions of the name,
  // for tests. The caller holds the lock.
  unsigned get_ref_count(const BaseString &name);
  void invalidate_all();

  // update reference count by +1 or -1
  int inc_ref_count(const NdbTableImpl *impl) {
    return chg_ref_count(impl, +1);
  }
  int dec_ref_count(const NdbTableImpl *impl) {
    return chg_ref_count(impl, -1);
  }

  void invalidateDb(const char *name, size_t len);
  void invalidateTable(const BaseString &name);

 public:
  enum Status { OK = 0, DROPPED = 1, RETREIVING = 2 };

 private:
  void printCache();
  int chg_ref_count(const NdbTableImpl *, int value);

  struct TableVersion {
    Uint32 m_version;
    Uint32 m_refCount;
    NdbTableImpl *m_impl;
    Status m_status;
  };

  NdbLinHash<Vector<TableVersion>> m_tableHash;
  NdbCondition *m_waitForTableCondition;
};

#endif
