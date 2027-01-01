/*
   Copyright (c) 2003, 2026, Oracle and/or its affiliates.
   Copyright (c) 2024, 2025, Hopsworks and/or its affiliates.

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

#ifndef DBDICT_SCHEMA_FILE_HPP
#define DBDICT_SCHEMA_FILE_HPP

#include <ndb_types.h>
#include <ndb_version.h>
#include <string.h>

#define JAM_FILE_ID 466

#define NDB_SF_MAGIC "NDBSCHMA"

// page size 4k
#define NDB_SF_PAGE_SIZE_IN_WORDS_LOG2 10
#define NDB_SF_PAGE_SIZE_IN_WORDS (1 << NDB_SF_PAGE_SIZE_IN_WORDS_LOG2)
#define NDB_SF_PAGE_SIZE (NDB_SF_PAGE_SIZE_IN_WORDS << 2)

// 4k = (1 + 127) * 32
#define NDB_SF_PAGE_ENTRIES 127

// 160 pages = 20320 objects
#define OLD_NDB_SF_MAX_PAGES                160

// One page in schema file.
struct SchemaFile {
  // header size 32 bytes
  char Magic[8];
  Uint32 ByteOrder;
  Uint32 NdbVersion;
  Uint32 FileSize;  // In bytes
  Uint32 PageNumber;
  Uint32 CheckSum;          // Of this page
  Uint32 NoOfTableEntries;  // On this page (NDB_SF_PAGE_ENTRIES)

  struct Old {
    enum TableState {
      INIT = 0,
      ADD_STARTED = 1,
      TABLE_ADD_COMMITTED = 2,
      DROP_TABLE_STARTED = 3,
      DROP_TABLE_COMMITTED = 4,
      ALTER_TABLE_COMMITTED = 5,
      TEMPORARY_TABLE_COMMITTED = 6
    };
  };

  enum EntryState {
    SF_UNUSED = 0  // A free object entry

    /**
     * States valid for object(s)
     */
    ,
    SF_CREATE = 1  // An object being created
    ,
    SF_ALTER = 7  // An object being altered
    ,
    SF_DROP = 3  // An object being dropped
    ,
    SF_IN_USE = 2  // An object wo/ ongoing transactions

    /**
     * States valid for transaction(s)
     */
    ,
    SF_STARTED = 10  // A started transaction
    ,
    SF_PREPARE = 11  // Prepare has started (and maybe finished)
    ,
    SF_COMMIT = 12  // Commit has started (and maybe finished)
    ,
    SF_COMPLETE = 13  // Complete has started (and maybe finished)
    ,
    SF_ABORT = 14  // Abort (prepare) has started (and maybe finished)
  };

  // entry size 32 bytes
  struct TableEntry {
    Uint32 m_tableState;
    Uint32 m_tableVersion;
    Uint32 m_tableType;
    Uint32 m_info_words;
    Uint32 m_gcp;
    Uint32 m_transId;
    /**
     * Version and size of the definition from before a pending ALTER
     * (SF_ALTER), so that a restart can roll the entry back. Zero when no
     * ALTER is pending, and always zero if a version without these words
     * wrote the entry.
     */
    Uint32 m_oldTableVersion;
    Uint32 m_oldInfoWords;

    // cannot use ctor due to union
    void init() {
      m_tableState = 0;
      m_tableVersion = 0;
      m_tableType = 0;
      m_info_words = 0;
      m_gcp = 0;
      m_transId = 0;
      clearOldDefinition();
    }

    void setOldDefinition(const TableEntry &old) {
      m_oldTableVersion = old.m_tableVersion;
      m_oldInfoWords = old.m_info_words;
    }

    // a definition is never empty
    bool hasOldDefinition() const { return m_oldInfoWords != 0; }

    void clearOldDefinition() {
      m_oldTableVersion = 0;
      m_oldInfoWords = 0;
    }

    bool operator==(const TableEntry &o) const {
      return memcmp(this, &o, sizeof(*this)) == 0;
    }
  };

  // pre-5.0.6
  struct TableEntry_old {
    Uint32 m_tableState;
    Uint32 m_tableVersion;
    Uint32 m_tableType;
    Uint32 m_noOfPages;
    Uint32 m_gcp;
  };

  union {
    TableEntry TableEntries[NDB_SF_PAGE_ENTRIES];
    TableEntry_old TableEntries_old[1];
  };
};

#undef JAM_FILE_ID

#endif
