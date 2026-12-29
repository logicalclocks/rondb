/*
   Copyright (c) 2003, 2026, Oracle and/or its affiliates.
   Copyright (c) 2021, 2025, Hopsworks and/or its affiliates.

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

#ifndef NdbDictionaryImpl_H
#define NdbDictionaryImpl_H

#include <kernel_types.h>
#include <ndb_types.h>
#include <AttributeList.hpp>
#include <BaseString.hpp>
#include <Bitmask.hpp>
#include <EventLogger.hpp>
#include <Ndb.hpp>
#include <NdbDictionary.hpp>
#include <NdbError.hpp>
#include <NdbSqlUtil.hpp>
#include <SimpleProperties.hpp>
#include <UtilBuffer.hpp>
#include <Vector.hpp>
#include <signaldata/DictSignal.hpp>
#include "DictCache.hpp"
#include "my_byteorder.h"

class ListTablesReq;

bool is_ndb_blob_table(const char *name, Uint32 *ptab_id = nullptr,
                       Uint32 *pcol_no = nullptr);
bool is_ndb_blob_table(const class NdbTableImpl *t);

extern int ndb_dictionary_is_mysqld;
#define ASSERT_NOT_MYSQLD assert(ndb_dictionary_is_mysqld == 0)

class NdbDictObjectImpl {
 public:
  int m_id;
  Uint32 m_version;
  NdbDictionary::Object::Type m_type;
  NdbDictionary::Object::Status m_status;

  static NdbDictObjectImpl &getImpl(NdbDictionary::ObjectId &t) {
    return t.m_impl;
  }
  static const NdbDictObjectImpl &getImpl(const NdbDictionary::ObjectId &t) {
    return t.m_impl;
  }

 protected:
  friend class NdbDictionary::ObjectId;

  NdbDictObjectImpl(NdbDictionary::Object::Type type)
      : m_type(type), m_status(NdbDictionary::Object::New) {
    m_id = -1;
  }
};

/**
 * Column
 */
class NdbColumnImpl : public NdbDictionary::Column {
 public:
  NdbColumnImpl();
  NdbColumnImpl(NdbDictionary::Column &);  // This is not a copy constructor
  ~NdbColumnImpl();
  NdbColumnImpl &operator=(const NdbColumnImpl &);
  void init(Type t = Unsigned);

  int m_attrId;
  BaseString m_name;
  NdbDictionary::Column::Type m_type;
  int m_precision;
  int m_scale;
  int m_length;
  int m_column_no;
  CHARSET_INFO *m_cs;  // not const in MySQL

  bool m_pk;
  bool m_distributionKey;
  bool m_nullable;
  bool m_autoIncrement;
  Uint64 m_autoIncrementInitialValue;
  UtilBuffer m_defaultValue;
  /*
   * Table holding the blob parts.
   *
   * Note that if getPartSize() is 0, there is no parts table, so
   * m_blobTable==NULL.
   */
  NdbTableImpl *m_blobTable;

  /**
   * Internal types and sizes, and aggregates
   */
  Uint32 m_orgAttrSize;
  Uint32 m_attrSize;     // element size (size when arraySize==1)
  Uint32 m_arraySize;    // length or maxlength+1/2 for Var* types
  Uint32 m_arrayType;    // NDB_ARRAYTYPE_FIXED or _VAR
  Uint32 m_storageType;  // NDB_STORAGETYPE_MEMORY or _DISK
                         // for blob, storage type of NDB$DATA
  bool m_dynamic;

  bool m_indexSourced;  // Computed when column defined, or when
                        // table schema read.  Not stored in kernel

  /*
   * NdbTableImpl: if m_pk, 0-based index of key in m_attrId order
   * NdbIndexImpl: m_column_no of primary table column
   */
  Uint32 m_keyInfoPos;
  // TODO: use bits in attr desc 2
  bool getInterpretableType() const;
  bool getCharType() const;
  bool getStringType() const;
  bool getBlobType() const;

  int m_blobVersion;  // if blob, NDB_BLOB_V1 or NDB_BLOB_V2
  int getBlobVersion() const;
  void setBlobVersion(int blobVersion);

  enum supported_column_changes { COLUMN_NAME = 1 };
  typedef ulonglong column_change_flags;
  static bool check_change_flag(
      column_change_flags change_flags,
      enum supported_column_changes supported_change) {
    return (change_flags & (1ULL << supported_change));
  }
  static void remove_change_flag(
      column_change_flags &change_flags,
      enum supported_column_changes supported_change) {
    change_flags &= ~(1ULL << supported_change);
  }
  static void add_change_flag(column_change_flags &change_flags,
                              enum supported_column_changes supported_change) {
    change_flags |= 1ULL << supported_change;
  }
  /**
   * Compare two columns with optional skipping
   * of parts of the column properties. This is
   * to support for changing various parts of columns
   * as part of an inplace alter table.
   **/
  bool equal_skip(const NdbColumnImpl &, column_change_flags &) const;

  /**
   * Equality/assign
   */
  bool equal(const NdbColumnImpl &) const;

  /**
   * Online column alter support
   */
  bool alter_supported(const NdbColumnImpl &, column_change_flags &) const;

  static NdbColumnImpl &getImpl(NdbDictionary::Column &t);
  static const NdbColumnImpl &getImpl(const NdbDictionary::Column &t);
  NdbDictionary::Column *m_facade;

  static void create_pseudo_columns();
  static void destory_pseudo_columns();
  static NdbDictionary::Column *create_pseudo(const char *);

  // Get total length in bytes, used by NdbOperation
  bool get_var_length(const void *value, Uint32 &len) const;
};

class NdbTableImpl : public NdbDictionary::Table, public NdbDictObjectImpl {
 public:
  NdbTableImpl();
  NdbTableImpl(NdbDictionary::Table &);
  ~NdbTableImpl() override;

  static SimpleProperties::IndirectReader IndirectReader;
  static SimpleProperties::IndirectWriter IndirectWriter;

  void init();
  int setName(const char *name);
  const char *getName() const;
  void setFragmentCount(Uint32 count);
  Uint32 getFragmentCount() const;
  Uint32 getPartitionCount() const;
  void setPartitionHash(Uint32 base_key_count, Uint32 detail_key_count,
                        Uint32 fanout);
  Uint32 getPartitionHashBaseKeyCount() const;
  Uint32 getPartitionHashDetailKeyCount() const;
  Uint32 getPartitionHashFanout() const;
  int setFrm(const void *data, Uint32 len);
  const void *getFrmData() const;
  Uint32 getFrmLength() const;
  int setExtraMetadata(Uint32 version, const void *data, Uint32 data_length);
  int getExtraMetadata(Uint32 &extra_metadata_version, void **data,
                       Uint32 *data_length) const;
  // The version alone, from the header: nothing is unpacked. Returns false
  // when the table has no extra metadata.
  bool getExtraMetadataVersion(Uint32 &extra_metadata_version) const;

  int setFragmentData(const Uint32 *data, Uint32 cnt);
  const Uint32 *getFragmentData() const;
  Uint32 getFragmentDataLen() const;

  int setRangeListData(const Int32 *data, Uint32 cnt);
  const Int32 *getRangeListData() const;
  Uint32 getRangeListDataLen() const;

  Uint32 getFragmentNodes(Uint32 fragmentId, 
                          Uint32* nodeIdArrayPtr,
                          Uint32 arraySize);

  const char *getMysqlName() const;
  int updateMysqlName();

  bool matchDb(const char *name, size_t len) const;

  int aggregate();
  int validate();

  Uint32 m_primaryTableId;
  BaseString m_internalName;  // db/schema/table
  BaseString m_externalName;  //           table
  BaseString m_mysqlName;     //        db/table
  UtilBuffer m_frm;
  Vector<Uint32> m_fd;
  Vector<Int32> m_range;
  NdbDictionary::Object::FragmentType m_fragmentType;

  int getDbName(char *buf, size_t len) const;
  int getSchemaName(char *buf, size_t len) const;
  void setDbSchema(const char *db, const char *schema);

  // Return string with internal name format using same prefix
  // i.e name prefixed with "db/schema/" part of the internal name
  const BaseString get_internal_name_prefix(const char *name);

  /**
   *
   */
  Uint32 m_columnHashMask;
  Vector<Uint32> m_columnHash;
  /*
    List of all columns in the table.
    Note that for index table objects, there is one additional column at the
    end, NDB$TNODE (ordered index) or NDB$PK. This must be taken into account
    if iterating over columns.
  */
  Vector<NdbColumnImpl *> m_columns;
  Uint32 m_noOfAutoIncColumns;
  void computeAggregates();
  int buildColumnHash();

  /**
   * Fragment info
   */
  Uint32 m_hashValueMask;
  Uint32 m_hashpointerValue;
  Vector<Uint16> m_fragments;
  Vector<Uint16> m_hash_map;
  /**
   * To find the primary node of a fragment use the fragment id as index
   * into this array.
   *
   * Each entry in the m_primary nodes consists of 2 items.
   * The upper bits is the number of live nodes in the node group
   * for the fragment. The lower bits is the node id of the primary node.
   *
   * If we find that the primary node is no longer alive or that the
   * number of live nodes is no longer correct, in this case we will
   * recalculate the primary nodes of all fragments in the table.
   *
   * The recalculation will be done with mutex protection to ensure that
   * only one thread can update the array. During this update we will
   * always update 32 bits at a time, thus we can be certain that any
   * reader will see either the correct value or an old value. Seeing
   * an old value will in the worst case mean that we select a transaction
   * coordinator which isn't optimal.
   *
   * The variable m_node_change_count indicates the node change count
   * that we based the calculation of m_primary_nodes on. Each change in
   * node change count requires a new recalculation of primary nodes.
   */
  Vector<Uint32> m_primary_nodes;
  NdbMutex m_primary_node_mutex;
  Uint32 m_node_change_count;

  Uint64 m_max_rows;
  Uint64 m_min_rows;
  Uint32 m_default_no_part_flag;
  Uint32 m_row_checksum;
  bool m_linear_flag;
  bool m_logging;
  bool m_temporary;
  bool m_row_gci;
  bool m_force_var_part;
  bool m_has_default_values;
  bool m_read_backup;
  bool m_fully_replicated;
  bool m_use_varsized_disk_data;
  bool m_use_new_hash_function;
  int m_kvalue;
  int m_minLoadFactor;
  int m_maxLoadFactor;
  Uint16 m_keyLenInWords;
  Uint16 m_partitionCount;
  Uint16 m_fragmentCount;
  Uint32 m_base_partition_key_count;
  Uint32 m_detail_partition_key_count;
  Uint32 m_base_partition_fanout;
  // The partition hash above is derived by computeAggregates(), not set
  bool m_partition_hash_derived;
  NdbDictionary::Object::PartitionBalance m_partitionBalance;
  Uint8 m_single_user_mode;
  Uint8 m_storageType;  // NDB_STORAGETYPE_MEMORY or _DISK or DEFAULT
  Uint8 m_extra_row_gci_bits;
  Uint8 m_extra_row_author_bits;

  NdbIndexImpl *m_index;
  NdbColumnImpl *getColumn(unsigned attrId);
  NdbColumnImpl *getColumn(const char *name);
  const NdbColumnImpl *getColumn(std::string_view &name) const;
  const NdbColumnImpl *getColumn(unsigned attrId) const;
  const NdbColumnImpl *getColumn(const char *name) const;

 private:
  NdbColumnImpl *getColumnByHash(const char *name, Uint32 len) const;
  void dumpColumnHash() const;
  bool checkColumnHash() const;

 public:
  /**
   * Index only stuff
   */
  BaseString m_primaryTable;  // Name of table indexed by us
  NdbDictionary::Object::Type m_indexType;

  /**
   * Aggregates
   */
  Uint8 m_noOfKeys;
  // if all pk = dk then this is zero!
  Uint8 m_noOfDistributionKeys;
  Uint16 m_noOfBlobs;
  Uint16 m_noOfDiskColumns;
  Uint8 m_replicaCount;

  Uint16 m_numNodeGroups;

  /**
   * Default NdbRecord for this table or index
   * Currently used by old-Api scans to use NdbRecord API internally.
   */
  NdbRecord *m_ndbrecord;

  /**
   * Bitmask describing PK column positions for this table
   * Currently used by old-Api scans to use NdbRecord API internally.
   */
  const unsigned char *m_pkMask;

  /**
   * Equality/assign
   */
  bool equal(const NdbTableImpl &) const;
  int assign(const NdbTableImpl &);

  static NdbTableImpl &getImpl(NdbDictionary::Table &t);
  static NdbTableImpl &getImpl(const NdbDictionary::Table &t);
  NdbDictionary::Table *m_facade;

  /**
   * Return count
   */
  Uint32 get_nodes(NdbImpl *impl_ndb,
                   Uint32 partitionId,
                   const Uint16** nodes,
                   Uint32 & primary_node);

  /**
   * Calculate number of node groups
   */
  void calculate_node_groups();

  /**
   * Calculate primary replicas of the table.
   */
  void calculate_primary_replicas(bool initial,
                                  class NdbImpl*);
  /**
   * Disk stuff
   */
  BaseString m_tablespace_name;
  Uint32 m_tablespace_id;
  Uint32 m_tablespace_version;

  Uint32 m_hash_map_id;
  Uint32 m_hash_map_version;

  /**
   * TTL
   */
  Uint32 m_ttl_sec;
  Uint32 m_ttl_col_no;
  /* Units per second of a BIGINT TTL column, 0 for any other table */
  Uint32 m_ttl_units_per_sec;

  /**
   * Ring Buffer
   */
  Uint32 m_ring_buffer_size;
  Uint32 m_ring_idx_col_no;
  Uint32 m_ring_meta_col_no;
};

/**
 * Partition hash fanout (RONDB-1074), shared by the scan and the query
 * (pushed join) pruning; defined in NdbScanOperation.cpp.
 *
 * compute_base_hash_from_key_parts: the raw hash of the first 'parts'
 * primary-key columns of 'impl', the base key, in keyData (in key order,
 * each value as in a key: length bytes of a variable-size column
 * included), using buf of bufLen bytes for xfrm. The grouped base hash is
 * (*baseHash / fanout) * fanout. Returns 0, or an NDB API error code.
 *
 * index_has_base_partition_prefix: whether the first base_key_count
 * columns of the index record key_record are the first base_key_count
 * primary-key columns of the table record result_record, in key order.
 */
int compute_base_hash_from_key_parts(const NdbTableImpl *impl,
                                     const Ndb::Key_part_ptr *keyData,
                                     Uint32 parts, void *buf, Uint32 bufLen,
                                     Uint32 *baseHash);
bool index_has_base_partition_prefix(const NdbRecord *key_record,
                                     const NdbRecord *result_record,
                                     Uint32 base_key_count);

class NdbIndexImpl : public NdbDictionary::Index, public NdbDictObjectImpl {
 public:
  NdbIndexImpl();
  NdbIndexImpl(NdbDictionary::Index &);
  ~NdbIndexImpl() override;

  void init();
  int setName(const char *name);
  const char *getName() const;
  int setTableName(const char *table);
  const char *getTableName() const;
  const NdbTableImpl *getIndexTable() const;

  BaseString m_internalName;
  BaseString m_externalName;
  BaseString m_tableName;
  Uint32 m_table_id;
  Uint32 m_table_version;
  Vector<NdbColumnImpl *> m_columns;
  Vector<int> m_key_ids;

  bool m_logging;
  bool m_temporary;
  bool m_use_new_hash_function;
  
  /*
    The m_table member refers to the NDB table object that holds the actual
    index, not the table that is indexed by the index (so it is of index
    type, not table type).
  */
  NdbTableImpl *m_table;

  static NdbIndexImpl &getImpl(NdbDictionary::Index &t);
  static NdbIndexImpl &getImpl(const NdbDictionary::Index &t);
  NdbDictionary::Index *m_facade;

  // Return string with internal index name format
  static const BaseString internal_index_name(const NdbTableImpl *table,
                                              const char *index_name);
};

class NdbOptimizeTableHandleImpl : public NdbDictionary::OptimizeTableHandle {
  enum State { CREATED, INITIALIZED, FINISHED, ABORTED, CLOSED };

 private:
  int start();

  State m_state;
  Ndb *m_ndb;
  struct fifo_element_st {
    fifo_element_st(const NdbTableImpl *tab, fifo_element_st *prev) {
      table = tab;
      previous = prev;
      next = nullptr;
      if (prev) prev->next = this;
    }
    const NdbTableImpl *table;
    fifo_element_st *previous;
    fifo_element_st *next;
  };
  const NdbTableImpl *m_table;
  fifo_element_st *m_table_queue;
  fifo_element_st *m_table_queue_first;
  fifo_element_st *m_table_queue_end;
  NdbTransaction *m_trans;
  NdbScanOperation *m_scan_op;

  NdbDictionary::OptimizeTableHandle *m_facade;

 public:
  NdbOptimizeTableHandleImpl();
  ~NdbOptimizeTableHandleImpl();
  static NdbOptimizeTableHandleImpl &getImpl(
      NdbDictionary::OptimizeTableHandle &h) {
    return h.m_impl;
  }

  int init(Ndb *ndb, const NdbTableImpl &table);
  int next();
  int close();
};

class NdbOptimizeIndexHandleImpl : public NdbDictionary::OptimizeIndexHandle {
  enum State { CREATED, INITIALIZED, FINISHED, ABORTED, CLOSED };

 private:
  State m_state;
  Ndb *m_ndb;
  const NdbIndexImpl *m_index;
  class NdbDictionary::OptimizeTableHandle m_optimize_table_handle;
  NdbDictionary::OptimizeIndexHandle *m_facade;

 public:
  NdbOptimizeIndexHandleImpl();
  ~NdbOptimizeIndexHandleImpl();
  static NdbOptimizeIndexHandleImpl &getImpl(
      NdbDictionary::OptimizeIndexHandle &h) {
    return h.m_impl;
  }

  int init(Ndb *ndb, const NdbIndexImpl &index);
  int next();
  int close();
};

class NdbEventImpl : public NdbDictionary::Event, public NdbDictObjectImpl {
  friend class NdbDictInterface;
  friend class NdbDictionaryImpl;
  friend class NdbEventOperation;
  friend class NdbEventOperationImpl;
  friend class NdbEventBuffer;
  friend class EventBufData_hash;
  friend class NdbBlob;

 public:
  NdbEventImpl();
  NdbEventImpl(NdbDictionary::Event &);
  ~NdbEventImpl() override;

  int setName(const char *name);
  const char *getName() const;
  int setTable(const NdbDictionary::Table &table);
  int setTable(const NdbDictionary::Table *table);
  const NdbDictionary::Table *getTable() const;
  int setTable(const char *table);
  const char *getTableName() const;
  void addTableEvent(const NdbDictionary::Event::TableEvent t);
  bool getTableEvent(const NdbDictionary::Event::TableEvent t) const;
  void setReport(Uint32 report_options);
  Uint32 getReport() const;
  int getNoOfEventColumns() const;
  const NdbDictionary::Column *getEventColumn(unsigned no) const;

  void print() {
    g_eventLogger->info("NdbEventImpl: id=%d, key=%d", m_eventId, m_eventKey);
  }

  Uint32 m_eventId{RNIL};
  Uint32 m_eventKey{RNIL};
  AttributeMask m_attrListBitmask;
  Uint32 m_table_id;
  Uint32 m_table_version;
  BaseString m_name;
  Uint32 mi_type{0};
  Uint32 m_rep{ER_UPDATED};
  bool m_mergeEvents{false};

  BaseString m_tableName;
  Vector<NdbColumnImpl *> m_columns;
  Vector<unsigned> m_attrIds;

  static NdbEventImpl &getImpl(NdbDictionary::Event &t);
  static NdbEventImpl &getImpl(const NdbDictionary::Event &t);
  NdbDictionary::Event *const m_facade;

 private:
  NdbTableImpl *m_tableImpl{nullptr};
  void setTable(NdbTableImpl *tableImpl);
};

struct NdbFilegroupImpl : public NdbDictObjectImpl {
  NdbFilegroupImpl(NdbDictionary::Object::Type t);

  BaseString m_name;
  NdbDictionary::AutoGrowSpecification m_grow_spec;

  union {
    Uint32 m_extent_size;
    Uint32 m_undo_buffer_size;
  };

  BaseString m_logfile_group_name;
  Uint32 m_logfile_group_id;
  Uint32 m_logfile_group_version;
  Uint64 m_undo_free_words;
};

class NdbTablespaceImpl : public NdbDictionary::Tablespace,
                          public NdbFilegroupImpl {
 public:
  NdbTablespaceImpl();
  NdbTablespaceImpl(NdbDictionary::Tablespace &);
  ~NdbTablespaceImpl() override;

  int assign(const NdbTablespaceImpl &);

  static NdbTablespaceImpl &getImpl(NdbDictionary::Tablespace &t);
  static const NdbTablespaceImpl &getImpl(const NdbDictionary::Tablespace &);
  NdbDictionary::Tablespace *m_facade;
};

class NdbLogfileGroupImpl : public NdbDictionary::LogfileGroup,
                            public NdbFilegroupImpl {
 public:
  NdbLogfileGroupImpl();
  NdbLogfileGroupImpl(NdbDictionary::LogfileGroup &);
  ~NdbLogfileGroupImpl() override;

  int assign(const NdbLogfileGroupImpl &);

  static NdbLogfileGroupImpl &getImpl(NdbDictionary::LogfileGroup &t);
  static const NdbLogfileGroupImpl &getImpl(
      const NdbDictionary::LogfileGroup &);
  NdbDictionary::LogfileGroup *m_facade;
};

struct NdbFileImpl : public NdbDictObjectImpl {
  NdbFileImpl(NdbDictionary::Object::Type t);

  Uint64 m_size;
  Uint64 m_free;
  BaseString m_path;
  BaseString m_filegroup_name;
  Uint32 m_filegroup_id;
  Uint32 m_filegroup_version;
};

class NdbDatafileImpl : public NdbDictionary::Datafile, public NdbFileImpl {
 public:
  NdbDatafileImpl();
  NdbDatafileImpl(NdbDictionary::Datafile &);
  ~NdbDatafileImpl() override;

  int assign(const NdbDatafileImpl &);

  static NdbDatafileImpl &getImpl(NdbDictionary::Datafile &t);
  static const NdbDatafileImpl &getImpl(const NdbDictionary::Datafile &t);
  NdbDictionary::Datafile *m_facade;
};

class NdbUndofileImpl : public NdbDictionary::Undofile, public NdbFileImpl {
 public:
  NdbUndofileImpl();
  NdbUndofileImpl(NdbDictionary::Undofile &);
  ~NdbUndofileImpl() override;

  int assign(const NdbUndofileImpl &);

  static NdbUndofileImpl &getImpl(NdbDictionary::Undofile &t);
  static const NdbUndofileImpl &getImpl(const NdbDictionary::Undofile &t);
  NdbDictionary::Undofile *m_facade;
};

class NdbHashMapImpl : public NdbDictionary::HashMap, public NdbDictObjectImpl {
 public:
  NdbHashMapImpl();
  NdbHashMapImpl(NdbDictionary::HashMap &);
  ~NdbHashMapImpl() override;

  int assign(const NdbHashMapImpl &src);

  BaseString m_name;
  Vector<Uint32> m_map;
  NdbDictionary::HashMap *m_facade;

  static NdbHashMapImpl &getImpl(NdbDictionary::HashMap &t) { return t.m_impl; }

  static const NdbHashMapImpl &getImpl(const NdbDictionary::HashMap &t) {
    return t.m_impl;
  }
};

class NdbForeignKeyImpl : public NdbDictionary::ForeignKey,
                          public NdbDictObjectImpl {
 public:
  NdbForeignKeyImpl();
  NdbForeignKeyImpl(NdbDictionary::ForeignKey &);
  ~NdbForeignKeyImpl() override;

  void init();
  int assign(const NdbForeignKeyImpl &src);

  BaseString m_name;

  struct References {
    References() {
      m_objectId = RNIL;
      m_objectVersion = RNIL;
    }
    BaseString m_name;
    Uint32 m_objectId;
    Uint32 m_objectVersion;
  } m_references[4];  //
  Vector<Uint32> m_parent_columns;
  Vector<Uint32> m_child_columns;
  NdbDictionary::ForeignKey::FkAction m_on_update_action;
  NdbDictionary::ForeignKey::FkAction m_on_delete_action;

  NdbDictionary::ForeignKey *m_facade;

  static NdbForeignKeyImpl &getImpl(NdbDictionary::ForeignKey &t) {
    return t.m_impl;
  }

  static const NdbForeignKeyImpl &getImpl(const NdbDictionary::ForeignKey &t) {
    return t.m_impl;
  }
};

class NdbDictInterface {
 public:
  // one transaction per Dictionary instance is supported
  struct Tx {
    // api-side schema op, currently only for alter table
    struct Op {
      Uint32 m_gsn;
      NdbTableImpl *m_impl;
    };
    enum State { NotStarted, Started, Committed, Aborted };
    State m_state;
    // Allow update error from const methods
    mutable NdbError m_error;
    Uint32 m_transId;   // API
    Uint32 m_transKey;  // DICT
    Uint32 m_requestId;
    Vector<Op> m_op;
    Tx() : m_state(NotStarted), m_transId(0), m_transKey(0), m_requestId(0) {
      m_error.code = 0;
    }
    Uint32 transId() const { return (m_state == Started) ? m_transId : 0; }
    Uint32 transKey() const { return (m_state == Started) ? m_transKey : 0; }
    Uint32 nextRequestId() { return ++m_requestId; }
    bool checkRequestId(Uint32 requestId,
                        const char *signalName [[maybe_unused]]) {
      /* NdbDictInterface protocols are synchronous/serial, so each
       * NdbDictInterface object will have only one outstanding
       * request at a time */
      if (m_requestId != 0 && m_requestId != requestId) {
        // signal from different (possibly timed-out) transaction
        DBUG_PRINT(
            "info",
            ("Discarding %s with bad request ID, expected: %u, received: %u",
             signalName, m_requestId, requestId));
        return false;
      }
      return true;
    }
    Uint32 requestFlags() const {
      Uint32 flags = 0;
      // not yet supported in DICT
      return flags;
    }
  };

  NdbDictInterface(Tx &tx, NdbError &err, int &warn)
      : m_tx(tx), m_error(err), m_warn(warn) {
    m_reference = 0;
    m_masterNodeId = 0;
    m_impl = nullptr;
  }
  ~NdbDictInterface();

  bool setTransporter(class Ndb *ndb);
  class TransporterFacade *getTransporter() const;

  // To abstract the stuff that's made in all create/drop/lists below
  int dictSignal(NdbApiSignal *signal, LinearSectionPtr ptr[3], int secs,
                 int nodeId,  // -1 any, 0 = master, >1 = specified
                 Uint32 waitsignaltype, int timeout, Uint32 RETRIES,
                 const int *errcodes = nullptr, int temporaryMask = 0);

  int createTable(class Ndb &ndb, NdbTableImpl &);
  bool supportedAlterTable(const NdbTableImpl &, NdbTableImpl &);
  int alterTable(class Ndb &ndb, const NdbTableImpl &, NdbTableImpl &,
                 Uint32 &);
  void syncInternalName(Ndb &ndb, NdbTableImpl &impl);
  int compChangeMask(const NdbTableImpl &old_impl, const NdbTableImpl &impl,
                     Uint32 &change_mask);
  int serializeTableDesc(NdbTableImpl &impl, UtilBufferWriter &w);
  int sendAlterTable(const NdbTableImpl &impl, Uint32 change_mask);
  int sendCreateTable();

  int dropTable(const NdbTableImpl &);

  int createIndex(const NdbIndexImpl &, const NdbTableImpl &, bool offline);
  int dropIndex(const NdbTableImpl &);
  int doIndexStatReq(const NdbIndexImpl &, const NdbTableImpl &,
                     Uint32 requestType);
  int doIndexStatReq(Uint32 indexId, Uint32 indexVersion, Uint32 tableId,
                     Uint32 requestType);

  int createEvent(NdbEventImpl &, int getFlag);
  int dropEvent(const NdbEventImpl &);

  int executeSubscribeEvent(NdbEventOperationImpl &, Uint64 &setup_epoch);
  int stopSubscribeEvent(NdbEventOperationImpl &, Uint64 &stop_gci);

  int listObjects(NdbDictionary::Dictionary::List &list, ListTablesReq &ltreq,
                  bool fullyQualifiedNames);
  int listObjects(NdbApiSignal *signal, bool &listTablesLongSignal);

  int unpackListTables(NdbDictionary::Dictionary::List &list,
                       bool fullyQualifiedNames);
  int unpackOldListTables(NdbDictionary::Dictionary::List &list,
                          bool fullyQualifiedNames);

  NdbTableImpl *getTable(int tableId);
  // RONDB-1183: the version of the table with the id, read from the
  // dictionary without its columns. Returns 0, or -1 with m_error set.
  int getTableVersion(int tableId, Uint32 &version);
  NdbTableImpl *getTable(const BaseString &name);
  NdbTableImpl *getTable(class NdbApiSignal *signal, LinearSectionPtr ptr[3],
                         Uint32 noOfSections);

  int forceGCPWait(int type);
  int getRestartGCI(Uint32 *);

  static int parseTableInfo(NdbTableImpl **dst, const Uint32 *data, Uint32 len,
                            bool fullyQualifiedNames, class NdbImpl*,
                            Uint32 version = 0xFFFFFFFF);

  static int parseFileInfo(NdbFileImpl &dst, const Uint32 *data, Uint32 len);

  static int parseFilegroupInfo(NdbFilegroupImpl &dst, const Uint32 *data,
                                Uint32 len);

  static int parseHashMapInfo(NdbHashMapImpl &dst, const Uint32 *data,
                              Uint32 len);

  static int parseForeignKeyInfo(NdbForeignKeyImpl &dst, const Uint32 *data,
                                 Uint32 len);

  int create_file(const NdbFileImpl &, const NdbFilegroupImpl &, bool overwrite,
                  NdbDictObjectImpl *);
  int drop_file(const NdbFileImpl &);
  int create_filegroup(const NdbFilegroupImpl &, NdbDictObjectImpl *);
  int drop_filegroup(const NdbFilegroupImpl &);

  int get_filegroup(NdbFilegroupImpl &, NdbDictionary::Object::Type, Uint32);
  int get_filegroup(NdbFilegroupImpl &, NdbDictionary::Object::Type,
                    const char *);
  int get_file(NdbFileImpl &, NdbDictionary::Object::Type, int, int);
  int get_file(NdbFileImpl &, NdbDictionary::Object::Type, int, const char *);

  static int create_index_obj_from_table(NdbIndexImpl **dst,
                                         NdbTableImpl *index_table,
                                         const NdbTableImpl *primary_table);

  int create_hashmap(const NdbHashMapImpl &, NdbDictObjectImpl *, Uint32 flags,
                     Uint32 partitionBalance_Count);
  int get_hashmap(NdbHashMapImpl &, Uint32 id);
  int get_hashmap(NdbHashMapImpl &, const char *name);

  int create_fk(const NdbForeignKeyImpl &, NdbDictObjectImpl *, Uint32 flags);
  int get_fk(NdbForeignKeyImpl &, Uint32 id);
  int get_fk(NdbForeignKeyImpl &, const char *name);
  int drop_fk(const NdbDictObjectImpl &);

  int beginSchemaTrans(bool retry711 = true);
  int endSchemaTrans(Uint32 flags);
  Tx &m_tx;  // shared with NdbDictionaryImpl

  bool checkAllNodeVersionsMin(Uint32 minNdbVersion) const;

  const NdbError &getNdbError() const;
  NdbError &m_error;
  int &m_warn;

 private:
  Uint32 m_reference;
  Uint32 m_masterNodeId;

  class NdbImpl *m_impl;

  friend class Ndb;
  friend class NdbImpl;
  friend class NdbDictionaryImpl;
  static void execSignal(void *dictImpl, const class NdbApiSignal *signal,
                         const struct LinearSectionPtr ptr[3]);

  void execGET_TABINFO_REF(const NdbApiSignal *);
  void execGET_TABINFO_CONF(const NdbApiSignal *, const LinearSectionPtr p[3]);
  void execCREATE_TABLE_REF(const NdbApiSignal *);
  void execCREATE_TABLE_CONF(const NdbApiSignal *);
  void execALTER_TABLE_REF(const NdbApiSignal *);
  void execALTER_TABLE_CONF(const NdbApiSignal *);

  void execCREATE_INDX_REF(const NdbApiSignal *);
  void execCREATE_INDX_CONF(const NdbApiSignal *);
  void execDROP_INDX_REF(const NdbApiSignal *);
  void execDROP_INDX_CONF(const NdbApiSignal *);

  void execINDEX_STAT_CONF(const NdbApiSignal *);
  void execINDEX_STAT_REF(const NdbApiSignal *);

  void execCREATE_EVNT_REF(const NdbApiSignal *);
  void execCREATE_EVNT_CONF(const NdbApiSignal *, const LinearSectionPtr p[3]);
  void execSUB_START_CONF(const NdbApiSignal *);
  void execSUB_START_REF(const NdbApiSignal *);
  void execSUB_STOP_CONF(const NdbApiSignal *);
  void execSUB_STOP_REF(const NdbApiSignal *);
  void execDROP_EVNT_REF(const NdbApiSignal *);
  void execDROP_EVNT_CONF();

  void execDROP_TABLE_REF(const NdbApiSignal *);
  void execDROP_TABLE_CONF(const NdbApiSignal *);
  void execLIST_TABLES_CONF(const NdbApiSignal *,
                            const LinearSectionPtr ptr[3]);

  void execCREATE_FILE_REF(const NdbApiSignal *);
  void execCREATE_FILE_CONF(const NdbApiSignal *);

  void execCREATE_FILEGROUP_REF(const NdbApiSignal *);
  void execCREATE_FILEGROUP_CONF(const NdbApiSignal *);

  void execDROP_FILE_REF(const NdbApiSignal *);
  void execDROP_FILE_CONF(const NdbApiSignal *);

  void execDROP_FILEGROUP_REF(const NdbApiSignal *);
  void execDROP_FILEGROUP_CONF(const NdbApiSignal *);

  void execSCHEMA_TRANS_BEGIN_CONF(const NdbApiSignal *);
  void execSCHEMA_TRANS_BEGIN_REF(const NdbApiSignal *);
  void execSCHEMA_TRANS_END_CONF(const NdbApiSignal *);
  void execSCHEMA_TRANS_END_REF(const NdbApiSignal *);
  void execSCHEMA_TRANS_END_REP(const NdbApiSignal *);

  void execWAIT_GCP_CONF(const NdbApiSignal *);
  void execWAIT_GCP_REF(const NdbApiSignal *);

  void execCREATE_HASH_MAP_REF(const NdbApiSignal *);
  void execCREATE_HASH_MAP_CONF(const NdbApiSignal *);

  void execCREATE_FK_REF(const NdbApiSignal *);
  void execCREATE_FK_CONF(const NdbApiSignal *);

  void execDROP_FK_REF(const NdbApiSignal *);
  void execDROP_FK_CONF(const NdbApiSignal *);

  Uint32 m_fragmentId;
  UtilBuffer m_buffer;

  Uint32 m_noOfTables;
  UtilBuffer m_tableData;
  UtilBuffer m_tableNames;

  union {
    struct WaitGcpData {
      Uint32 gci_hi;
      Uint32 gci_lo;
    } m_wait_gcp_conf;
  } m_data;
};

class NdbDictionaryImpl;
class GlobalCacheInitObject {
 public:
  const BaseString &m_name;
  GlobalCacheInitObject(const BaseString &name) : m_name(name) {}
  virtual ~GlobalCacheInitObject() {}
  virtual int init(NdbDictionaryImpl *dict, NdbTableImpl &tab) const = 0;
};

class NdbDictionaryImpl : public NdbDictionary::Dictionary {
 public:
  NdbDictionaryImpl(Ndb &ndb);
  NdbDictionaryImpl(Ndb &ndb, NdbDictionary::Dictionary &f);
  ~NdbDictionaryImpl();

  bool setTransporter(class Ndb *ndb, class TransporterFacade *tf);

  int createTable(NdbTableImpl &t, NdbDictObjectImpl &);
  int optimizeTable(const NdbTableImpl &t, NdbOptimizeTableHandleImpl &h);
  int optimizeIndex(const NdbIndexImpl &index, NdbOptimizeIndexHandleImpl &h);
  int createBlobTables(const NdbTableImpl &t);
  bool supportedAlterTable(NdbTableImpl &old_impl, NdbTableImpl &impl);
  int alterTable(NdbTableImpl &old_impl, NdbTableImpl &impl);
  int dropTable(const char *name);
  int dropTable(const NdbTableImpl &);
  int dropBlobTables(const NdbTableImpl &);
  int alterBlobTables(const NdbTableImpl &old_impl, const NdbTableImpl &impl,
                      Uint32 tabChangeMask);
  int invalidateObject(NdbTableImpl &);
  int removeCachedObject(NdbTableImpl &);
  void releaseStaleTableReferences();

  int createIndex(NdbIndexImpl &ix, bool offline);
  int createIndex(NdbIndexImpl &ix, NdbTableImpl &tab, bool offline);
  int dropIndex(const char *indexName, const char *tableName, bool ignoreFKs);
  int dropIndex(NdbIndexImpl &, const char *tableName, bool ignoreFKs);

  int updateIndexStat(const NdbIndexImpl &, const NdbTableImpl &);
  int updateIndexStat(Uint32 indexId, Uint32 indexVersion, Uint32 tableId);
  int deleteIndexStat(const NdbIndexImpl &, const NdbTableImpl &);
  int deleteIndexStat(Uint32 indexId, Uint32 indexVersion, Uint32 tableId);

  int createEvent(NdbEventImpl &);
  int createBlobEvents(NdbEventImpl &);
  int dropEvent(const char *eventName, int force);
  int dropEvent(const NdbEventImpl &);
  int dropBlobEvents(const NdbEventImpl &);
  int listEvents(List &list);

  int executeSubscribeEvent(NdbEventOperationImpl &, Uint64 &setup_epoch);
  int stopSubscribeEvent(NdbEventOperationImpl &, Uint64 &stop_gci);

  int forceGCPWait(int type);
  int getRestartGCI(Uint32 *);

  int listObjects(List &list, NdbDictionary::Object::Type type,
                  bool fullyQualified);
  int listIndexes(List &list, Uint32 indexId, bool fullyQualified);
  int listDependentObjects(List &list, Uint32 tableId);

  NdbTableImpl *getTableGlobal(const char *tableName);
  NdbIndexImpl *getIndexGlobal(const char *indexName, NdbTableImpl &ndbtab);
  NdbIndexImpl *getIndexGlobal(const char *indexName, const char *tableName);
  int alterTableGlobal(NdbTableImpl &orig_impl, NdbTableImpl &impl);
  int dropTableGlobal(NdbTableImpl &, int flags);
  int dropIndexGlobal(NdbIndexImpl &, bool ignoreFKs);
  int releaseTableGlobal(const NdbTableImpl &impl, int invalidate);
  int releaseIndexGlobal(const NdbIndexImpl &impl, int invalidate);
  void invalidateTableGlobal(const char *dbName, const char *schemaName,
                             const char *tableName);

  NdbTableImpl *getTable(const char *tableName, void **data = nullptr);
  NdbTableImpl *getBlobTable(const NdbTableImpl &, uint col_no);
  NdbTableImpl *getBlobTable(uint tab_id, uint col_no);
  void putTable(NdbTableImpl *impl);
  int getBlobTables(NdbTableImpl &);
  Ndb_local_table_info *get_local_table_info(
      const BaseString &internalTableName);
  NdbIndexImpl *getIndex(const char *indexName, const char *tableName);
  NdbIndexImpl *getIndex(const char *indexName, const NdbTableImpl &prim);
  /**
   * RONDB-1183: an index is fetched by the id of the table it indexes, and
   * table ids are reused. Called after an index fetch: returns 0 if the table
   * with prim's id is still prim, so that the fetched index is prim's.
   * Otherwise sets m_error to 241 (prim was dropped or recreated) or to the
   * error of the lookup, and returns that code. Makes one GET_TABINFOREQ, and
   * reads only the table part of the reply.
   */
  int checkIndexPrimaryTable(const NdbTableImpl &prim);
  /**
   * Marks prim Invalid in the global cache, as the report of its drop does,
   * when a lookup has shown that prim is not the current definition of its
   * table. A lookup of the table by name then fetches it again.
   */
  void invalidateStaleTable(const NdbTableImpl &prim);
  NdbEventImpl *getEvent(const char *eventName, NdbTableImpl * = nullptr);
  NdbEventImpl *getBlobEvent(const NdbEventImpl &ev, uint col_no);

  int createDatafile(const NdbDatafileImpl &, bool force, NdbDictObjectImpl *);
  int dropDatafile(const NdbDatafileImpl &);
  int createUndofile(const NdbUndofileImpl &, bool force, NdbDictObjectImpl *);
  int dropUndofile(const NdbUndofileImpl &);

  int createTablespace(const NdbTablespaceImpl &, NdbDictObjectImpl *);
  int dropTablespace(const NdbTablespaceImpl &);

  int createLogfileGroup(const NdbLogfileGroupImpl &, NdbDictObjectImpl *);
  int dropLogfileGroup(const NdbLogfileGroupImpl &);

  int beginSchemaTrans(bool retry711 = true);
  int endSchemaTrans(Uint32 flags);
  bool hasSchemaTrans() const {
    return (m_tx.m_state == NdbDictInterface::Tx::Started);
  }
  NdbDictInterface::Tx m_tx;

  const NdbError &getNdbError() const;
  // Allow update error from const methods
  mutable NdbError m_error;
  int m_warn;
  Uint32 m_local_table_data_size;

  LocalDictCache m_localHash;
  GlobalDictCache *m_globalHash;
  /*
   * Head of this Ndb's singly-linked list of stale table/index cache entries
   * evicted from the local hash whose global-cache release is deferred (see
   * park_stale_object). The list is linked through the evicted
   * Ndb_local_table_info entries themselves (their m_next_stale pointer), so
   * parking one needs no allocation. Released by releaseStaleTableReferences(),
   * at the latest from the destructor.
   */
  Ndb_local_table_info *m_staleLocalTableInfoHead;
  void park_stale_object(const BaseString &internalName);
  bool unpark_stale_object(const NdbTableImpl *impl);
  void detach_local_reference(NdbTableImpl &impl, int invalidate);

  static NdbDictionaryImpl &getImpl(NdbDictionary::Dictionary &t);
  static const NdbDictionaryImpl &getImpl(const NdbDictionary::Dictionary &t);
  NdbDictionary::Dictionary *m_facade;
  int initialiseColumnData(bool isIndex, Uint32 flags,
                           const NdbDictionary::RecordSpecification *recSpec,
                           Uint32 colNum, NdbRecord *rec);

  NdbDictInterface m_receiver;
  Ndb &m_ndb;

  int createDefaultNdbRecord(NdbTableImpl *tableOrIndex,
                             const NdbTableImpl *baseTableForIndex);

  bool validateRecordSpec(const NdbDictionary::RecordSpecification *recSpec,
                          Uint32 length, Uint32 flags);

  NdbRecord *createRecord(const NdbTableImpl *table,
                          const NdbDictionary::RecordSpecification *recSpec,
                          Uint32 length, Uint32 elemSize, Uint32 flags,
                          bool defaultRecord);
  NdbRecord *createRecordInternal(
      const NdbTableImpl *table,
      const NdbDictionary::RecordSpecification *recSpec, Uint32 length,
      Uint32 flags, bool defaultRecord);
  void releaseRecord_impl(NdbRecord *rec);

  static NdbDictionary::RecordType getRecordType(const NdbRecord *record);
  static const char *getRecordTableName(const NdbRecord *record);
  static const char *getRecordIndexName(const NdbRecord *record);
  static bool getNextAttrIdFrom(const NdbRecord *record, Uint32 startAttrId,
                                Uint32 &nextAttrId);
  static bool getOffset(const NdbRecord *record, Uint32 attrId, Uint32 &offset);
  static bool getNullBitOffset(const NdbRecord *record, Uint32 attrId,
                               Uint32 &nullbit_byte_offset,
                               Uint32 &nullbit_bit_in_byte);
  static const char *getValuePtr(const NdbRecord *record, const char *row,
                                 Uint32 attrId);
  static char *getValuePtr(const NdbRecord *record, char *row, Uint32 attrId);
  static bool isNull(const NdbRecord *record, const char *row, Uint32 attrId);
  static int setNull(const NdbRecord *record, char *row, Uint32 attrId,
                     bool value);
  static Uint32 getRecordRowLength(const NdbRecord *record);

  /* Empty NdbRecord column mask for user convenience */
  static const Uint32 m_emptyMask[MAXNROFATTRIBUTESINWORDS];

  int getDefaultHashmapSize() const;

 private:
  NdbTableImpl *fetchGlobalTableImplRef(const GlobalCacheInitObject &obj);

  // Check that both database and schema name is set on this Ndb object
  bool checkDatabaseAndSchemaName();
};

inline NdbEventImpl &NdbEventImpl::getImpl(const NdbDictionary::Event &t) {
  return t.m_impl;
}

inline NdbEventImpl &NdbEventImpl::getImpl(NdbDictionary::Event &t) {
  return t.m_impl;
}

inline NdbColumnImpl &NdbColumnImpl::getImpl(NdbDictionary::Column &t) {
  return t.m_impl;
}

inline const NdbColumnImpl &NdbColumnImpl::getImpl(
    const NdbDictionary::Column &t) {
  return t.m_impl;
}

inline bool NdbColumnImpl::getInterpretableType() const {
  return (m_type == NdbDictionary::Column::Unsigned ||
          m_type == NdbDictionary::Column::Bigunsigned);
}

inline bool NdbColumnImpl::getCharType() const {
  return (m_type == NdbDictionary::Column::Char ||
          m_type == NdbDictionary::Column::Varchar ||
          m_type == NdbDictionary::Column::Text ||
          m_type == NdbDictionary::Column::Longvarchar);
}

inline bool NdbColumnImpl::getStringType() const {
  return (m_type == NdbDictionary::Column::Char ||
          m_type == NdbDictionary::Column::Varchar ||
          m_type == NdbDictionary::Column::Longvarchar ||
          m_type == NdbDictionary::Column::Binary ||
          m_type == NdbDictionary::Column::Varbinary ||
          m_type == NdbDictionary::Column::Longvarbinary);
}

inline bool NdbColumnImpl::getBlobType() const {
  return (m_type == NdbDictionary::Column::Blob ||
          m_type == NdbDictionary::Column::Text);
}

inline int NdbColumnImpl::getBlobVersion() const { return m_blobVersion; }

inline void NdbColumnImpl::setBlobVersion(int blobVersion) {
  if (blobVersion == NDB_BLOB_V1) {
    m_arrayType = NDB_ARRAYTYPE_FIXED;
  } else if (blobVersion == NDB_BLOB_V2) {
    // always 2 length bytes for head+inline
    m_arrayType = NDB_ARRAYTYPE_MEDIUM_VAR;
  }
  // invalid value should be detected at validate
  m_blobVersion = blobVersion;
}

inline bool NdbColumnImpl::get_var_length(const void *value,
                                          Uint32 &len) const {
  DBUG_ENTER("NdbColumnImpl::get_var_length");
  Uint32 max_len = m_attrSize * m_arraySize;
  switch (m_arrayType) {
    case NDB_ARRAYTYPE_SHORT_VAR:
      len = 1 + *((const Uint8 *)value);
      DBUG_PRINT("info", ("SHORT_VAR: len=%u max_len=%u", len, max_len));
      break;
    case NDB_ARRAYTYPE_MEDIUM_VAR:
      len = 2 + uint2korr((const char *)value);
      DBUG_PRINT("info", ("MEDIUM_VAR: len=%u max_len=%u", len, max_len));
      break;
    default:
      len = max_len;
      DBUG_PRINT("info", ("FIXED: len=%u max_len=%u", len, max_len));
      DBUG_RETURN(true);
  }
  DBUG_RETURN(len <= max_len);
}

inline NdbTableImpl &NdbTableImpl::getImpl(NdbDictionary::Table &t) {
  return t.m_impl;
}

inline NdbTableImpl &NdbTableImpl::getImpl(const NdbDictionary::Table &t) {
  return t.m_impl;
}

inline NdbColumnImpl *NdbTableImpl::getColumn(unsigned attrId) {
  if (m_columns.size() > attrId) {
    return m_columns[attrId];
  }
  return nullptr;
}

inline const char *NdbTableImpl::getMysqlName() const {
  return m_mysqlName.c_str();
}

inline bool NdbTableImpl::matchDb(const char *name, size_t len) const {
  return len < m_internalName.length() &&
         memcmp(name, m_internalName.c_str(), len) == 0;
}

static const Uint32 ColNameHashThresh = 5;

inline NdbColumnImpl *NdbTableImpl::getColumn(const char *name) {
  const Uint32 sz = m_columns.size();

  if (sz > ColNameHashThresh) {
    return getColumnByHash(name, strlen(name));
  } else {
    NdbColumnImpl **cols = m_columns.getBase();
    for (Uint32 i = 0; i < sz; i++) {
      NdbColumnImpl *col = *cols++;
      if (col != nullptr && strcmp(name, col->m_name.c_str()) == 0) return col;
    }
  }
  return nullptr;
}

inline const NdbColumnImpl *NdbTableImpl::getColumn(unsigned attrId) const {
  if (m_columns.size() > attrId) {
    return m_columns[attrId];
  }
  return nullptr;
}

inline const NdbColumnImpl *NdbTableImpl::getColumn(const char *name) const {
  Uint32 sz = m_columns.size();

  if (sz > ColNameHashThresh) {
    return getColumnByHash(name, strlen(name));
  } else {
    NdbColumnImpl *const *cols = m_columns.getBase();
    for (Uint32 i = 0; i < sz; i++, cols++) {
      NdbColumnImpl *col = *cols;
      if (col != nullptr && strcmp(name, col->m_name.c_str()) == 0) return col;
    }
    return nullptr;
  }
}

inline const NdbColumnImpl *NdbTableImpl::getColumn(
  std::string_view &name) const {

  Uint32 sz = m_columns.size();

  if (sz > ColNameHashThresh) {
    return getColumnByHash(name.data(), name.size());
  } else {
    NdbColumnImpl *const *cols = m_columns.getBase();
    for (Uint32 i = 0; i < sz; i++, cols++) {
      NdbColumnImpl *col = *cols;
      // Compare the lengths too, the name is not null-terminated
      if (col != nullptr && col->m_name.length() == name.size() &&
          memcmp(name.data(), col->m_name.c_str(), name.size()) == 0) {
        return col;
      }
    }
    return nullptr;
  }
}

inline NdbIndexImpl &NdbIndexImpl::getImpl(NdbDictionary::Index &t) {
  return t.m_impl;
}

inline NdbIndexImpl &NdbIndexImpl::getImpl(const NdbDictionary::Index &t) {
  return t.m_impl;
}

inline NdbDictionaryImpl &NdbDictionaryImpl::getImpl(
    NdbDictionary::Dictionary &t) {
  return t.m_impl;
}

inline const NdbDictionaryImpl &NdbDictionaryImpl::getImpl(
    const NdbDictionary::Dictionary &t) {
  return t.m_impl;
}

/*****************************************************************
 * Inline:d getters
 */

class InitTable : public GlobalCacheInitObject {
 public:
  InitTable(const BaseString &name) : GlobalCacheInitObject(name) {}
  int init(NdbDictionaryImpl *dict, NdbTableImpl &tab) const override {
    int res = dict->getBlobTables(tab);
    if (res == 0) res = dict->createDefaultNdbRecord(&tab, nullptr);

    return res;
  }
};

inline NdbTableImpl *NdbDictionaryImpl::getTableGlobal(const char *table_name) {
  if (unlikely(strchr(table_name, '$') != nullptr)) {
    if (is_ndb_blob_table(table_name)) {
      /* Could attempt to get the Blob table here, but
       * instead we will generate an error.
       * The non-global getTable() calls can fetch Blob
       * tables correctly if necessary.
       *
       * 4307 Invalid Table name
       */
      m_error.code = 4307;
      return nullptr;
    }
  }

  // Don't allow opening table without database or schema name specified,
  // the internal name format depends on those to be set
  if (!checkDatabaseAndSchemaName()) return nullptr;

  const BaseString internal_tabname(m_ndb.internalize_table_name(table_name));
  return fetchGlobalTableImplRef(InitTable(internal_tabname));
}

inline NdbTableImpl *NdbDictionaryImpl::getTable(const char *table_name,
                                                 void **data) {
  DBUG_ENTER("NdbDictionaryImpl::getTable");
  DBUG_PRINT("enter", ("table: %s", table_name));

  if (unlikely(strchr(table_name, '$') != nullptr)) {
    Uint32 tab_id, col_no;
    if (is_ndb_blob_table(table_name, &tab_id, &col_no)) {
      NdbTableImpl *t = getBlobTable(tab_id, col_no);
      DBUG_RETURN(t);
    }
  }

  // Don't allow opening table without database or schema name specified,
  // the internal name format depends on those to be set
  if (!checkDatabaseAndSchemaName()) DBUG_RETURN(nullptr);

  const BaseString internal_tabname(m_ndb.internalize_table_name(table_name));
  Ndb_local_table_info *info = get_local_table_info(internal_tabname);
  if (info == nullptr) DBUG_RETURN(nullptr);
  if (data) *data = info->m_local_data;
  DBUG_RETURN(info->m_table_impl);
}

inline Ndb_local_table_info *NdbDictionaryImpl::get_local_table_info(
    const BaseString &internalTableName) {
  DBUG_ENTER("NdbDictionaryImpl::get_local_table_info");
  DBUG_PRINT("enter", ("table: %s", internalTableName.c_str()));

  Ndb_local_table_info *info = m_localHash.get(internalTableName);
  if (info != nullptr) {
    /**
     * A schema-change notification (GSN_ALTER_TABLE_REP ->
     * GlobalDictCache::alter_table_rep) marks the shared NdbTableImpl
     * Invalid/Altered. This local cache entry points at that same object, so
     * honor the mark: drop the stale entry and re-resolve below from the
     * global cache (which self-heals on Invalid). The re-resolution reflects
     * the current schema -- a fresh incarnation after a recreate, or "table
     * not found" if it was dropped. Without this a pooled Ndb keeps serving
     * the stale object after a schema change.
     *
     * The global-cache release of the stale object is PARKED, not performed
     * here: Table/Column/NdbRecord pointers handed out by earlier getTable()
     * calls through this Ndb still rely on this reference, and releasing it
     * inline can delete the object under them (observed use-after-free in
     * batch reads that touch one table twice during a drop+recreate). Parked
     * objects are released by releaseStaleTableReferences() - at the latest
     * on Ndb destruction, or earlier at application-chosen safe points.
     */
    const NdbDictionary::Object::Status st = info->m_table_impl->m_status;
    if (unlikely(st == NdbDictionary::Object::Invalid ||
                 st == NdbDictionary::Object::Altered)) {
      park_stale_object(internalTableName);
      info = nullptr;
    }
  }
  if (info == nullptr) {
    NdbTableImpl *tab = fetchGlobalTableImplRef(InitTable(internalTableName));
    if (tab) {
      info = Ndb_local_table_info::create(tab, m_local_table_data_size);
      if (info) {
        m_localHash.put(internalTableName, info);
      } else {
        // RONDB-1186: no local cache entry took over the reference to tab
        releaseTableGlobal(*tab, 0);
        m_error.code = 4000;
      }
    }
  }
  DBUG_RETURN(info);  // autoincrement already initialized
}

class InitIndex : public GlobalCacheInitObject {
 public:
  const char *m_index_name;
  const NdbTableImpl &m_prim;

  InitIndex(const BaseString &internal_indexname, const char *index_name,
            const NdbTableImpl &prim)
      : GlobalCacheInitObject(internal_indexname),
        m_index_name(index_name),
        m_prim(prim) {}

  int init(NdbDictionaryImpl *dict, NdbTableImpl &tab) const override {
    DBUG_ENTER("InitIndex::init");
    assert(tab.m_indexType != NdbDictionary::Object::TypeUndefined);
    // RONDB-1183: the index is built against m_prim below, and its table id
    // and version are copied from m_prim, so check first that it is m_prim's.
    const int error = dict->checkIndexPrimaryTable(m_prim);
    if (error != 0) DBUG_RETURN(error);
    /**
     * Create index impl
     */
    NdbIndexImpl *idx;
    if (NdbDictInterface::create_index_obj_from_table(&idx, &tab, &m_prim) ==
        0) {
      idx->m_table = &tab;
      if (!idx->m_externalName.assign(m_index_name) ||
          !idx->m_internalName.assign(m_name))
        DBUG_RETURN(4000);
      tab.m_index = idx;

      /* Finally, create default NdbRecord for this index */
      DBUG_RETURN(dict->createDefaultNdbRecord(&tab, &m_prim));
    }
    // RONDB-1183: the index has a column that m_prim lacks, so m_prim is an
    // older definition of the table (or an allocation failed).
    dict->invalidateStaleTable(m_prim);
    dict->m_error.code = 241;  // Invalid schema object version
    DBUG_RETURN(241);
  }
};

inline NdbIndexImpl *NdbDictionaryImpl::getIndexGlobal(const char *index_name,
                                                       NdbTableImpl &ndbtab) {
  DBUG_ENTER("NdbDictionaryImpl::getIndexGlobal");
  m_error.code = 0;  // RONDB-1187: the code below picks the path

  const BaseString internal_indexname(
      NdbIndexImpl::internal_index_name(&ndbtab, index_name));
  int retry = 2;

  while (retry) {
    NdbTableImpl *tab = fetchGlobalTableImplRef(
        InitIndex(internal_indexname, index_name, ndbtab));
    if (tab) {
      // tab->m_index should be set. otherwise tab == 0
      NdbIndexImpl *idx = tab->m_index;
      if (idx->m_table_id != (unsigned)ndbtab.getObjectId() ||
          idx->m_table_version != (unsigned)ndbtab.getObjectVersion()) {
        releaseIndexGlobal(*idx, 1);
        retry--;
        continue;
      }
      DBUG_RETURN(idx);
    }
    break;
  }
  // Two cached indexes in a row that are not ndbtab's
  if (retry == 0) m_error.code = 241;  // Invalid schema object version
  // Indexes are treated as tables while fetching them from the
  // NdbDictionary. So if an index is not found, the error 723
  // "table not found" is returned. Map 723 to 4243 "index not found"
  // RONDB-1187: any other error, such as a dictionary timeout (4008), is
  // the result of the lookup.
  if (m_error.code == 0 || m_error.code == 723) m_error.code = 4243;
  DBUG_RETURN(nullptr);
}

inline NdbIndexImpl *NdbDictionaryImpl::getIndexGlobal(const char *indexName,
                                                       const char *tableName) {
  DBUG_ENTER("NdbDictionaryImpl::getIndexGlobal");
  NdbTableImpl *t = getTableGlobal(tableName);
  if (t == nullptr) DBUG_RETURN(nullptr);
  NdbIndexImpl *index = getIndexGlobal(indexName, *t);
  // The index holds a reference of its own, and the caller never sees the
  // table, so release the reference taken above.
  releaseTableGlobal(*t, 0);
  DBUG_RETURN(index);
}

inline int NdbDictionaryImpl::releaseTableGlobal(const NdbTableImpl &impl,
                                                 int invalidate) {
  DBUG_ENTER("NdbDictionaryImpl::releaseTableGlobal");
  DBUG_PRINT("enter", ("internal_name: %s", impl.m_internalName.c_str()));
  m_globalHash->lock();
  m_globalHash->release(&impl, invalidate);
  m_globalHash->unlock();
  DBUG_RETURN(0);
}

inline int NdbDictionaryImpl::releaseIndexGlobal(const NdbIndexImpl &impl,
                                                 int invalidate) {
  DBUG_ENTER("NdbDictionaryImpl::releaseIndexGlobal");
  DBUG_PRINT("enter", ("internal_name: %s", impl.m_internalName.c_str()));
  m_globalHash->lock();
  m_globalHash->release(impl.m_table, invalidate);
  m_globalHash->unlock();
  DBUG_RETURN(0);
}

inline NdbIndexImpl *NdbDictionaryImpl::getIndex(const char *index_name,
                                                 const char *table_name) {
  if (table_name == nullptr) {
    assert(0);
    // Indexes are treated as tables while fetching them from the
    // NdbDictionary. So if an index is not found, the error 723
    // "table not found" is returned. Map 723 to 4243 "index not found"
    if (m_error.code == 0 || m_error.code == 723) m_error.code = 4243;
    return nullptr;
  }

  NdbTableImpl *prim = getTable(table_name);
  if (prim == nullptr) {
    // Indexes are treated as tables while fetching them from the
    // NdbDictionary. So if an index is not found, the error 723
    // "table not found" is returned. Map 723 to 4243 "index not found"
    if (m_error.code == 0 || m_error.code == 723) m_error.code = 4243;
    return nullptr;
  }

  return getIndex(index_name, *prim);
}

/**
 * Whether an index object that does not match prim was built for the same
 * incarnation of the table: same table id and same major version, so it
 * differs only by online ALTER TABLEs of prim.
 *
 * An index object takes its table id and version from the table it is
 * built for (NdbDictInterface::create_index_obj_from_table), not from
 * DBDICT. Fetched again for a stale prim, the index of a table created
 * later with the same id would match it, which is what RONDB-1075 must
 * prevent. A dropped and created table gets a new major version, so only
 * an index of the same incarnation may be fetched again.
 */
static inline bool index_built_for_same_incarnation(const NdbIndexImpl &idx,
                                                    const NdbTableImpl &prim) {
  return idx.m_table_id == (unsigned)prim.getObjectId() &&
         table_version_major(idx.m_table_version) ==
             table_version_major((Uint32)prim.getObjectVersion());
}

inline NdbIndexImpl *NdbDictionaryImpl::getIndex(const char *index_name,
                                                 const NdbTableImpl &prim) {
  m_error.code = 0;  // RONDB-1187: the code below picks the path
  const BaseString internal_indexname(
      NdbIndexImpl::internal_index_name(&prim, index_name));

  /**
   * An index cached before an online ALTER TABLE of prim records the
   * table version from before the ALTER. Such an index is fetched once
   * more instead of reporting 241, see index_built_for_same_incarnation().
   */
  int refetches = 1;
  Ndb_local_table_info *info;
  NdbTableImpl *tab;

fetch:
  info = m_localHash.get(internal_indexname);
  if (info != nullptr) {
    // Honor a DROP/ALTER invalidation on a local hit so the stale index entry
    // is refetched instead of reused. The release is parked, not inline -
    // see the matching check in get_local_table_info.
    const NdbDictionary::Object::Status st = info->m_table_impl->m_status;
    if (unlikely(st == NdbDictionary::Object::Invalid ||
                 st == NdbDictionary::Object::Altered)) {
      park_stale_object(internal_indexname);
      info = nullptr;
    }
  }
  if (info == nullptr) {
    tab = fetchGlobalTableImplRef(
        InitIndex(internal_indexname, index_name, prim));
    if (!tab) goto err;

    info = Ndb_local_table_info::create(tab, 0);
    if (!info) {
      // RONDB-1186: no local cache entry took over the reference to tab
      releaseTableGlobal(*tab, 0);
      m_error.code = 4000;
      return nullptr;
    }
    m_localHash.put(internal_indexname, info);
  } else
    tab = info->m_table_impl;

  {
    NdbIndexImpl *idx = tab->m_index;
    if (unlikely(idx == nullptr)) {
      // Not an index object (or one whose index part is gone): treat it as a
      // stale entry rather than dereferencing it.
      tab->m_status = NdbDictionary::Object::Invalid;
      park_stale_object(internal_indexname);
      m_error.code = 241;  // Invalid schema object version
      return nullptr;
    }
    /**
     * The index cache is keyed by base-table id (sys/def/<tabid>/<index_name>).
     * After a table is dropped and recreated the base-table id can be reused by
     * a sibling table, so a stale cached entry may resolve to the sibling's
     * (currently valid) index and silently return the wrong table's rows with
     * no error. Validate -- as getIndexGlobal() already does -- that the
     * resolved index still belongs to this base-table incarnation; otherwise
     * drop the stale entry and report a schema-version error (241) so the
     * caller refreshes its dictionary cache and retries. An entry cached
     * before an ALTER of this incarnation is fetched once more instead.
     */
    if (idx->m_table_id == (unsigned)prim.getObjectId() &&
        idx->m_table_version == (unsigned)prim.getObjectVersion()) {
      return idx;
    }
    // Mark the wrong-incarnation entry Invalid so the global cache refetches
    // for future callers, but park our reference instead of releasing it
    // inline - earlier pointers from this Ndb may still be in use.
    tab->m_status = NdbDictionary::Object::Invalid;
    park_stale_object(internal_indexname);
    if (refetches-- > 0 && index_built_for_same_incarnation(*idx, prim))
      goto fetch;
    m_error.code = 241;  // Invalid schema object version
    return nullptr;
  }

err:
  // Indexes are treated as tables while fetching them from the
  // NdbDictionary. So if an index is not found, the error 723
  // "table not found" is returned. Map 723 to 4243 "index not found"
  // RONDB-1187: any other error, such as a dictionary timeout (4008), is
  // the result of the lookup.
  if (m_error.code == 0 || m_error.code == 723) m_error.code = 4243;
  return nullptr;
}

inline NdbTablespaceImpl &NdbTablespaceImpl::getImpl(
    NdbDictionary::Tablespace &t) {
  return t.m_impl;
}

inline const NdbTablespaceImpl &NdbTablespaceImpl::getImpl(
    const NdbDictionary::Tablespace &t) {
  return t.m_impl;
}

inline NdbLogfileGroupImpl &NdbLogfileGroupImpl::getImpl(
    NdbDictionary::LogfileGroup &t) {
  return t.m_impl;
}

inline const NdbLogfileGroupImpl &NdbLogfileGroupImpl::getImpl(
    const NdbDictionary::LogfileGroup &t) {
  return t.m_impl;
}

inline NdbDatafileImpl &NdbDatafileImpl::getImpl(NdbDictionary::Datafile &t) {
  return t.m_impl;
}

inline const NdbDatafileImpl &NdbDatafileImpl::getImpl(
    const NdbDictionary::Datafile &t) {
  return t.m_impl;
}

inline NdbUndofileImpl &NdbUndofileImpl::getImpl(NdbDictionary::Undofile &t) {
  return t.m_impl;
}

inline const NdbUndofileImpl &NdbUndofileImpl::getImpl(
    const NdbDictionary::Undofile &t) {
  return t.m_impl;
}

#endif
