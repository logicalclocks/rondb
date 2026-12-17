/*
   Copyright (c) 2011, 2026, Oracle and/or its affiliates.
   Copyright (c) 2021, 2026, Hopsworks and/or its affiliates.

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

#ifndef DBSPJ_H
#define DBSPJ_H

#include <ArenaPool.hpp>
#include <AttributeHeader.hpp>
#include <Bitmask.hpp>
#include <DataBuffer.hpp>
#include <IntrusiveList.hpp>
#include <SimulatedBlock.hpp>
#include <signaldata/DbspjErr.hpp>
#include <signaldata/LqhKey.hpp>
#include <signaldata/QueryTree.hpp>
#include <signaldata/ScanFrag.hpp>
#include <stat_utils.hpp>
#include "../dbtc/Dbtc.hpp"
#include "../dbtup/tuppage.hpp"

#define JAM_FILE_ID 481

class SectionReader;
class JoinAggInterpreter;
struct QueryNode;
struct QueryNodeParameters;

//#define SPJ_TRACE_TIME

class Dbspj : public SimulatedBlock {
 public:
  Dbspj(Block_context &ctx, Uint32 instanceNumber = 0);
  ~Dbspj() override;

 protected:
  /* A larger FragmentInfoPool: batch replies with rows
   * (CTE_LOOKUP_CONF) come fragmented from many LDM and query threads. */
  bool getParam(const char *name, Uint32 *count) override;

 public:
  struct Request;
  struct TreeNode;
  struct ScanFragHandle;

 private:
  BLOCK_DEFINES(Dbspj);

  /**
   * Signals from DICT
   */
  void execTC_SCHVERREQ(Signal *signal);
  void execTAB_COMMITREQ(Signal *signal);
  void execPREP_DROP_TAB_REQ(Signal *signal);
  void execDROP_TAB_REQ(Signal *signal);
  void execALTER_TAB_REQ(Signal *signal);

  /**
   * Signals from TC
   */
  void execLQHKEYREQ(Signal *signal);
  void execSCAN_FRAGREQ(Signal *signal);
  void execSCAN_NEXTREQ(Signal *signal);

  void execDIH_SCAN_TAB_REF(Signal *);
  void execDIH_SCAN_TAB_CONF(Signal *);

  void execSIGNAL_DROPPED_REP(Signal *);

  /**
   * Signals from LQH
   */
  void execLQHKEYREF(Signal *signal);
  void execLQHKEYCONF(Signal *signal);
  void execSCAN_FRAGREF(Signal *signal);
  void execSCAN_FRAGCONF(Signal *signal);
  void execSCAN_HBREP(Signal *signal);
  void execTRANSID_AI(Signal *signal);
  void execJOIN_AGG_NULL_ROW_CONF(Signal *signal);
  void execJOIN_AGG_NULL_ROW_REF(Signal *signal);

  /**
   * General signals
   */
  void execSET_DOMAIN_ID_REQ(Signal *signal);
  void execDUMP_STATE_ORD(Signal *signal);  // DbspjMain.cpp, leak checks
  void execREAD_NODESCONF(Signal*);
  void execREAD_CONFIG_REQ(Signal *signal);
  void execSTTOR(Signal *signal);
  void execDBINFO_SCANREQ(Signal *signal);
  void execCONTINUEB(Signal*);
  void execNODE_FAILREP(Signal*);
  void execINCL_NODEREQ(Signal*);
  void execAPI_FAILREQ(Signal*);

  void sendSTTORRY(Signal *signal);

  /**
   * Security layer:
   *   Provide verification of 'i-pointers' used in the signaling protocol.
   *   - 'insert' the GuardedPtr to allow it to be referred.
   *   - 'remove' at end of lifecycle.
   *   - 'get' will fetch the 'real' pointer to the object.
   * Crash if ptrI is unknown to us.
   */
  void insertGuardedPtr(Ptr<Request>, Ptr<TreeNode>);
  void removeGuardedPtr(Ptr<TreeNode>);
  bool getGuardedPtr(Ptr<TreeNode> &, Uint32 ptrI);

  void insertGuardedPtr(Ptr<Request>, Ptr<ScanFragHandle>);
  void removeGuardedPtr(Ptr<ScanFragHandle>);
  bool getGuardedPtr(Ptr<ScanFragHandle> &, Uint32 ptrI);

  /**
   * Calculate a reasonable good hashKey for an i-pointer.
   * Lower 13 bits in i-pointer is the page offset, with those above
   * the page no. As the same page_no is reused for multiple object,
   * and the objects are of same size, there *will* be repeating patterns.
   * Thus a good hash function is required, based on murmur3 hash.
   */
  static Uint32 hashPtrI(Uint32 ptrI) {
    Uint32 k = (ptrI >> 13) ^ ptrI;  // Fold page_no and pos
    // Murmur scramble:
    k *= 0xcc9e2d51;
    k = (k << 15) | (k >> 17);
    k *= 0x1b873593;
    return k;
  }

 public:
  typedef DataBuffer<14, LocalArenaPool<DataBufferSegment<14>>>
      Correlation_list;
  typedef LocalDataBuffer<14, LocalArenaPool<DataBufferSegment<14>>>
      Local_correlation_list;
  typedef DataBuffer<14, LocalArenaPool<DataBufferSegment<14>>> Dependency_map;
  typedef LocalDataBuffer<14, LocalArenaPool<DataBufferSegment<14>>>
      Local_dependency_map;
  typedef DataBuffer<14, LocalArenaPool<DataBufferSegment<14>>> PatternStore;
  typedef LocalDataBuffer<14, LocalArenaPool<DataBufferSegment<14>>>
      Local_pattern_store;
  typedef Bitmask<(NDB_SPJ_MAX_TREE_NODES + 31) / 32> TreeNodeBitMask;

  /* *********** TABLE RECORD ********************************************* */

  /********************************************************/
  /* THIS RECORD CONTAINS THE CURRENT SCHEMA VERSION OF   */
  /* ALL TABLES IN THE SYSTEM.                            */
  /********************************************************/
  struct TableRecord {
    TableRecord()
        : m_currentSchemaVersion(0),
          m_flags(0),
          m_partition_hash_base_key_count(0),
          m_partition_hash_detail_key_count(0),
          m_partition_hash_fanout(1) {}

    TableRecord(Uint32 schemaVersion)
        : m_currentSchemaVersion(schemaVersion),
          m_flags(TR_PREPARED),
          m_partition_hash_base_key_count(0),
          m_partition_hash_detail_key_count(0),
          m_partition_hash_fanout(1) {}

    Uint32 m_currentSchemaVersion;
    Uint16 m_flags;
    Uint8 m_partition_hash_base_key_count;
    Uint8 m_partition_hash_detail_key_count;
    Uint16 m_partition_hash_fanout;

    enum {
      TR_ENABLED      = 1 << 0,
      TR_DROPPING     = 1 << 1,
      TR_PREPARED     = 1 << 2
      ,TR_READ_BACKUP = (1 << 5)
      ,TR_FULLY_REPLICATED = (1 << 6)
      ,TR_HASH_FUNCTION = (1 << 7)
    };
    Uint8 get_enabled() const { return (m_flags & TR_ENABLED) != 0; }
    Uint8 get_dropping() const { return (m_flags & TR_DROPPING) != 0; }
    Uint8 get_prepared() const { return (m_flags & TR_PREPARED) != 0; }
    void set_enabled(Uint8 f) {
      f ? m_flags |= (Uint16)TR_ENABLED : m_flags &= ~(Uint16)TR_ENABLED;
    }
    void set_dropping(Uint8 f) {
      f ? m_flags |= (Uint16)TR_DROPPING : m_flags &= ~(Uint16)TR_DROPPING;
    }
    void set_prepared(Uint8 f) {
      f ? m_flags |= (Uint16)TR_PREPARED : m_flags &= ~(Uint16)TR_PREPARED;
    }

    Uint32 checkTableError(Uint32 schemaVersion) const;
  };
  typedef Ptr<TableRecord> TableRecordPtr;

  struct RowRef {
    Uint32 m_page_id;
    Uint16 m_page_pos;

    void copyto_link(Uint32 *dst) const {
      dst[0] = m_page_id;
      dst[1] = m_page_pos;
    }
    void assign_from_link(const Uint32 *src) {
      m_page_id = src[0];
      m_page_pos = src[1];
    }

    void copyto_map(Uint16 *dst) const {
      dst[0] = Uint16(m_page_id);
      dst[1] = Uint16(m_page_id >> 16);
      dst[2] = m_page_pos;
    }

    void assign_from_map(const Uint16 *src) {
      m_page_id = src[0];
      m_page_id += Uint32(src[1]) << 16;
      m_page_pos = src[2];
    }

    static bool map_is_null(const Uint16 *src) { return src[2] == 0xFFFF; }

    void setNull() { m_page_id = RNIL; }
    bool isNull() const { return m_page_id == RNIL; }
  };

  static const RowRef NullRowRef;

  /**
   * This struct represent a row being passed to a child
   */
  struct RowPtr {
    Uint32 m_src_node_ptrI;
    Uint32 m_src_correlation;

    TreeNodeBitMask *m_matched;  // If 'T_BUFFER_MATCH' is specified, else NULL

    struct Header {
      Uint32 m_len;
      Uint32 m_offset[1];
    };

    struct Row {
      const Header *m_header;
      const Uint32 *m_data;
    };

    struct Row m_row_data;
  };

  struct RowBuffer;  // forward decl.

  /**
   * Define overlaid 'base class' for SLFifoRowList and RowMap.
   * As we want these to be POD struct, we does not use
   * inheritance, but have to take care that first part
   * of these struct are correctly overlaid.
   */
  struct RowCollectionBase {
    RowBuffer *m_rowBuffer;
  };

  struct SLFifoRowList  //: public RowCollectionBase
  {
    /**
     * BEWARE: Overlaid 'struct RowCollectionBase'
     */
    RowBuffer *m_rowBuffer;

    /**
     * Data used for a single linked list of rows
     */
    Uint32 m_first_row_page_id;
    Uint32 m_last_row_page_id;
    Uint16 m_first_row_page_pos;
    Uint16 m_last_row_page_pos;

    void construct(RowBuffer &rowBuffer) {
      m_rowBuffer = &rowBuffer;
      init();
    }
    void init() { m_first_row_page_id = RNIL; }
    bool isNull() const { return m_first_row_page_id == RNIL; }
  };

  struct RowMap  //: public RowCollectionBase
  {
    /**
     * BEWARE: Overlaid 'struct RowCollectionBase'
     */
    RowBuffer *m_rowBuffer;

    /**
     * Data used for a map with rows (key is correlation id)
     *   currently a single array is used to store row references
     *   (size == batch size)
     */
    RowRef m_map_ref;
    Uint16 m_size;      // size of array
    Uint16 m_elements;  // #elements in array

    void construct(RowBuffer &rowBuffer, Uint32 capacity) {
      m_rowBuffer = &rowBuffer;
      m_size = capacity;
      init();
    }
    void init() {
      m_map_ref.setNull();
      m_elements = 0;
    }

    bool isNull() const { return m_map_ref.isNull(); }

    void assign(RowRef ref) { m_map_ref = ref; }

    void copyto(RowRef &ref) const { ref = m_map_ref; }

    /**
     * functions for manipulating *content* of map
     */
    void clear(Uint32 *ptr) {
      memset(ptr, 0xFF, MAP_SIZE_PER_REF_16 * m_size * sizeof(Uint16));
    }
    void store(Uint32 *_ptr, Uint32 pos, RowRef ref) {
      Uint16 *ptr = (Uint16 *)_ptr;
      ptr += MAP_SIZE_PER_REF_16 * pos;
      ref.copyto_map(ptr);
      m_elements++;
    }
    static void load(const Uint32 *_ptr, Uint32 pos, RowRef &ref) {
      const Uint16 *ptr = (const Uint16 *)_ptr;
      ptr += MAP_SIZE_PER_REF_16 * pos;
      ref.assign_from_map(ptr);
    }
    static bool isNull(const Uint32 *_ptr, Uint32 pos) {
      const Uint16 *ptr = (const Uint16 *)_ptr;
      ptr += MAP_SIZE_PER_REF_16 * pos;
      return RowRef::map_is_null(ptr);
    }

    static constexpr Uint32 MAP_SIZE_PER_REF_16 = 3;
  };

  /**
   * Define overlaid 'base class' for SLFifoRowListIterator
   * and RowMapIterator.
   * As we want these to be POD struct, we does not use
   * inheritance, but have to take care that first part
   * of these struct are correctly overlaid.
   */
  struct RowIteratorBase {
    RowRef m_ref;
    Uint32 *m_row_ptr;

    bool isNull() const { return m_ref.isNull(); }
    void setNull() { m_ref.setNull(); }
  };

  struct SLFifoRowListIterator  //: public RowIteratorBase
  {
    /**
     * BEWARE: Overlaid 'struct RowIteratorBase'
     */
    RowRef m_ref;
    Uint32 *m_row_ptr;

    bool isNull() const { return m_ref.isNull(); }
    void setNull() { m_ref.setNull(); }
    // END: RowIteratorBase
  };

  struct RowMapIterator  //: public RowIteratorBase
  {
    /**
     * BEWARE: Overlaid 'struct RowIteratorBase'
     */
    RowRef m_ref;
    Uint32 *m_row_ptr;

    bool isNull() const { return m_ref.isNull(); }
    void setNull() { m_ref.setNull(); }
    // END: RowIteratorBase

    Uint32 *m_map_ptr;
    Uint16 m_size;
    Uint16 m_element_no;
  };

  /**
   * Abstraction of SLFifoRowList & RowMap
   */
  struct RowCollection {
    enum collection_type { COLLECTION_VOID, COLLECTION_MAP, COLLECTION_LIST };
    union {
      RowCollectionBase m_base;  // Common part for map & list
      SLFifoRowList m_list;
      RowMap m_map;
    };

    RowCollection() : m_type(COLLECTION_VOID) {}

    void construct(collection_type type, RowBuffer &rowBuffer,
                   Uint32 capacity) {
      m_type = type;
      if (m_type == COLLECTION_MAP)
        m_map.construct(rowBuffer, capacity);
      else if (m_type == COLLECTION_LIST)
        m_list.construct(rowBuffer);
    }

    void init() {
      if (m_type == COLLECTION_MAP)
        m_map.init();
      else if (m_type == COLLECTION_LIST)
        m_list.init();
    }

    Uint32 rowOffset() const { return (m_type == COLLECTION_MAP) ? 0 : 2; }

    collection_type m_type;
  };

  struct RowIterator {
    union {
      RowIteratorBase m_base;  // Common part for map & list
      SLFifoRowListIterator m_list;
      RowMapIterator m_map;
    };
    RowCollection::collection_type m_type;

    RowIterator() { init(); }
    void init() { m_base.setNull(); }
    bool isNull() const { return m_base.isNull(); }
  };

  /**
   * A struct used when building an TreeNode
   */
  struct Build_context {
    Uint32 m_cnt;
    Uint32 m_scanPrio;
    Uint32 m_savepointId;
    Uint32 m_resultRef;   // API
    Uint32 m_resultData;  // API
    Uint32 m_senderRef;   // TC (used for routing)
    Uint32 m_scan_cnt;
    Uint32 m_aggregate_node_count;  // Nodes with NI_AGGREGATE flag
    Signal *m_start_signal;  // Argument to first node in tree

    TreeNodeBitMask m_scans;  // TreeNodes doing scans

    // CTE subtree context: set by cte_subtree_build(), consumed by build loop.
    // When m_cteSubtreeRemaining > 0, the next N nodes belong to this CTE.
    Uint32 m_cteSubtreeRemaining;  // Embedded nodes remaining in current CTE
    Uint32 m_cteSubtreeCteId;      // CTE identifier for current subtree

    // Set by parseDA on a protocol violation; NUM_VIOLATION_TYPES = none.
    // Reported by the caller after the early-ref epilogue (deferred: signal
    // buffer is still needed for the REF at that point).
    Uint32 m_maliciousViolationType;
    Uint32 m_maliciousNodeId;  // offending API node

    // Used for resolving dependencies
    Ptr<TreeNode> m_node_list[NDB_SPJ_MAX_TREE_NODES];
  };

  struct RowPage {
    /**
     * NOTE: This contains various padding to be binary aligned with Tup_page
     *       (for storing into DLFifoList<RowPage>
     */
    RowPage() {}
    struct File_formats::Page_header m_page_header;
    Uint32 unused0;
    Uint32 unused1;
    Uint32 nextList;
    Uint32 prevList;
    Uint32 m_data[GLOBAL_PAGE_SIZE_WORDS - 7];
    static constexpr Uint32 SIZE = GLOBAL_PAGE_SIZE_WORDS - 7;
  };
  typedef ArrayPool<RowPage> RowPage_pool;
  // Use 'counted' list to keep track of GlobalSharedMemory size used.
  typedef SLCList<RowPage_pool> RowPage_list;
  typedef LocalSLCList<RowPage_pool> Local_RowPage_list;
  typedef DLCFifoList<RowPage_pool> RowPage_fifo;
  typedef LocalDLCFifoList<RowPage_pool> Local_RowPage_fifo;

  struct RowBuffer {
    RowBuffer() {}
    RowPage_fifo::Head m_page_list;

    void init() {
      new (&m_page_list) RowPage_fifo::Head();
      reset();
    }
    void reset() { m_stack_pos = 0xFFFF; }

    Uint32 m_stack_pos;  // Next free position in head-page
  };

  /**
   * A struct for building DA-part
   *   that is shared between QN_LookupNode & QN_ScanFragNode
   */
  struct DABuffer {
    const Uint32 *ptr;
    const Uint32 *end;
  };

  /**
   * A struct with "virtual" functions for different operations
   */
  struct OpInfo {
    /**
     * This function create a operation suitable
     *   for execution
     */
    Uint32 (Dbspj::*m_build)(Build_context &ctx, Ptr<Request>,
                             const QueryNode *, const QueryNodeParameters *);

    /**
     * This function is called after build, but before start
     *   it's allowed to block (i.e send signals)
     *   and should if so increase request::m_outstanding
     */
    void (Dbspj::*m_prepare)(Signal *, Ptr<Request>, Ptr<TreeNode>);

    /**
     * This function is used for starting a request
     */
    void (Dbspj::*m_start)(Signal *, Ptr<Request>, Ptr<TreeNode>);

    /**
     * This function is called when a waited for signal arrives.
     * Sets Request::m_completed_tree_nodes if this completed the
     * wait for this treeNode
     */
    void (Dbspj::*m_countSignal)(Signal *, Ptr<Request>, Ptr<TreeNode>,
                                 Uint32 cnt);

    /**
     * This function is used when getting a LQHKEYREF
     */
    void (Dbspj::*m_execLQHKEYREF)(Signal *, Ptr<Request>, Ptr<TreeNode>);

    /**
     * This function is used when getting a LQHKEYCONF
     */
    void (Dbspj::*m_execLQHKEYCONF)(Signal *, Ptr<Request>, Ptr<TreeNode>);

    /**
     * This function is used when getting a SCAN_FRAGREF
     */
    void (Dbspj::*m_execSCAN_FRAGREF)(Signal *, Ptr<Request>, Ptr<TreeNode>,
                                      Ptr<ScanFragHandle>);

    /**
     * This function is used when getting a SCAN_FRAGCONF
     */
    void (Dbspj::*m_execSCAN_FRAGCONF)(Signal *, Ptr<Request>, Ptr<TreeNode>,
                                       Ptr<ScanFragHandle>);

    /**
     * This function is called on the *child* by the *parent* when passing rows
     */
    void (Dbspj::*m_parent_row)(Signal *, Ptr<Request>, Ptr<TreeNode>,
                                const RowPtr &);

    /**
     * This function is called on the *child* by the *parent* when *parent*
     *   has completed a batch
     */
    void (Dbspj::*m_parent_batch_complete)(Signal *, Ptr<Request>,
                                           Ptr<TreeNode>);

    /**
     * This function is called on the *child* by the *parent* when this
     *   child should prepare to resend results related to parents current batch
     */
    void (Dbspj::*m_parent_batch_repeat)(Signal *, Ptr<Request>, Ptr<TreeNode>);

    /**
     * This function is called on the *child* by the *parent* when
     *   child should release buffers related to parents current batch
     */
    void (Dbspj::*m_parent_batch_cleanup)(Ptr<Request>, Ptr<TreeNode>, bool);

    /**
     * This function is called when getting a SCAN_NEXTREQ
     */
    void (Dbspj::*m_execSCAN_NEXTREQ)(Signal *, Ptr<Request>, Ptr<TreeNode>);

    /**
     * This function is called when all nodes in tree are finished
     *   it's allowed to "block" (by increaseing requestPtr.p->m_outstanding)
     */
    void (Dbspj::*m_complete)(Signal *, Ptr<Request>, Ptr<TreeNode>);

    /**
     * This function is called when a tree is aborted
     *   it's allowed to "block" (by increaseing requestPtr.p->m_outstanding)
     */
    void (Dbspj::*m_abort)(Signal *, Ptr<Request>, Ptr<TreeNode>);

    /**
     * This function is called on node-failure
     */
    Uint32 (Dbspj::*m_execNODE_FAILREP)(Signal *, Ptr<Request>, Ptr<TreeNode>,
                                        const NdbNodeBitmask);
    /**
     * This function is called when request/node(s) is/are removed
     *  should only do local cleanup(s)
     */
    void (Dbspj::*m_cleanup)(Ptr<Request>, Ptr<TreeNode>);

    /**
     * This function is called to check the node validity within
     * the request during debug execution
     */
    bool (Dbspj::*m_checkNode)(const Ptr<Request>, const Ptr<TreeNode>);

    /**
     * This function is called to dump request info to the node
     * log for debugging purposes.  It should be used for
     * treenode type-specific data, the generic treenode info
     * is handled by dumpNodeCommon()
     */
    void (Dbspj::*m_dumpNode)(const Ptr<Request>, const Ptr<TreeNode>);
  };  // struct OpInfo

  struct LookupData {
    Uint32 m_api_resultRef;
    Uint32 m_api_resultData;
    /**
     * This is the number of outstanding messages. When this number is zero
     * and m_parent_batch_complete is true, we know that we have received
     * all rows for this operation in this batch.
     */
    Uint32 m_outstanding;
    Uint32 m_lqhKeyReq[LqhKeyReq::FixedSignalLength + 4];
  };

  /**
   * Data stored per CTE lookup TreeNode.
   * CTE lookups query a materialized CTE hash table instead of LQH.
   */
  struct CteLookupData {
    Uint32 m_cteId;           // CTE identifier (matches CteSubtreeNode::cteId)
    Uint32 m_numResultCols;   // Number of result columns from CTE aggregation
    Uint32 m_outstanding;     // Outstanding lookup requests
    Uint32 m_pendingCount;    // Parent rows queued while CTE is materializing
    Uint32 m_api_resultRef;   // FLUSH_AI target: API block reference
    Uint32 m_api_resultData;  // FLUSH_AI connect ptr: API receiver ID
    /* Per-column inline type info (2 words/col, encoded per
     * CteLinkedAttr.hpp) carried in the QueryTree.  Used by
     * appendFromParent / emitNullAttrinfo when this CTE op is the
     * source of a linked-attr column for a downstream operation.
     * lc_ndbd_pool_malloc'd in cte_lookup_build, freed in
     * cleanup_common.  nullptr when m_numResultCols == 0. */
    Uint32 *m_virtTypeInfo;
    /* Single-row CTE subset keys (cte_single_row_kernel_plan.md):
     * projected-column position bound by each key operand, in key
     * order, decoded from QN_CteLookupNode (count in bits 16-23 of
     * the numResultCols word).  cte_lookup_send stamps these into
     * the key AttributeHeaders in place of the sequential GROUP BY
     * normalization.  0 = none declared. */
    Uint32 m_numKeyPositions;
    Uint32 m_keyPositions[QN_CteLookupNode::MaxKeyPositions];
    // Keep the topology used by this query: a node failure invalidates
    // CTE ownership even when no lookup currently awaits a reply.
    NdbNodeBitmask m_nodes;
    Uint32 m_nodeOutstanding[ABS_MAX_NDB_NODES];
    /* Batched lookups (cte_lookup_batch_plan.md).  m_batching is decided
     * once per request (cte_lookup_plan_batching): the node then appends
     * the key (and per-key AttrInfo) of a parent row to the open buffer
     * of the owner node instead of sending a CTE_LOOKUP_REQ, and sends
     * one CTE_LOOKUP_BATCH_REQ per buffer at the key cap and when its
     * parent batch is complete (cte_lookup_parent_batch_complete).
     * m_batchOpen: the owner nodes with an open buffer.  An open buffer
     * holds one outstanding count (request, node and
     * m_nodeOutstanding[owner]) from its first key until its batch is
     * answered, so the node cannot complete before the flush.  The
     * arrays are valid for the nodes in m_batchOpen only. */
    bool m_batching;
    /* A batching node in the middle of an aggregation chain
     * (cte_lookup_batch_intermediate_plan.md): its rows come back in the
     * CONF of each batch (ROWS_TO_SENDER), and each key entry carries
     * the probe's correlation.  False for an aggregation leaf. */
    bool m_batchRows;
    NdbNodeBitmask m_batchOpen;
    Uint32 m_batchKeyPtrI[ABS_MAX_NDB_NODES];   // [keyLenBytes][key]...
    Uint32 m_batchAttrPtrI[ABS_MAX_NDB_NODES];  // [len][AttrInfo]... or RNIL
    Uint16 m_batchKeyCount[ABS_MAX_NDB_NODES];
  };

  /**
   * Data stored per CTE subtree container TreeNode.
   * The CTE subtree is a lightweight container that marks the boundary
   * of an embedded CTE scan sub-tree in the compound query.
   */
  struct CteSubtreeData {
    Uint32 m_cteId;           // CTE identifier (0-based)
    Uint32 m_numNodes;        // Number of embedded standard nodes
  };

  /**
   * Data stored per QN_CTE_SCAN TreeNode — scans all groups from an
   * earlier CTE's materialized hash table.
   */
  struct CteScanData {
    Uint32 m_cteId;           // Source CTE to scan
    Uint32 m_numResultCols;   // GROUP BY + aggregate result columns
    Uint32 m_aggStateKey;     // DBLQH aggStateKey for the source CTE
    Uint32 m_outstanding;     // Source batches awaiting reply and/or rows
    Uint32 m_batchSize;       // Max groups per batch
    bool m_endOfData;         // All groups sent by DBLQH
    /* RONDB-1124 (QN_CteScanNode::LINKED_CTE_FLAG): RNIL, or the scalar
     * CTE whose result the scan's filter reads as linked columns.
     * cte_scan_start appends the result to the node's AttrInfo as its
     * subroutine region, once (m_linkedCteAppended). */
    bool m_linkedCteAppended;
    Uint32 m_linkedCteId;
    Uint32 m_api_resultRef;   // FLUSH_AI target: API block reference
                              // (saved at build time from ctx.m_resultRef)
    Uint32 m_joinAggStateKey; // RNIL for non-agg-feed scans (rows go to
                              // API/DBSPJ via TRANSID_AI); else encoded
                              // [baseKey,leafIdx] for the target
                              // JoinAggInterpreter (CTE-2-reads-CTE-1)
                              // on the node of the first part.  Tells
                              // the two cases apart; each request sent
                              // takes the key of its part's node
                              // (cte_scan_joinAggStateKey).

    /* Per-source-node scan iterator state for multi-batch continuation.
     * Each DBLQH node that participates in this CTE_SCAN gets a slot
     * allocated on its first REQ; subsequent CONFs update m_scanIterI,
     * and continuation REQs echo it back as CteScanReq::scanIterI so
     * DBLQH can resume from the saved CteScanIterState pool record
     * (O(1) hash-bucket resume instead of restarting from bucket 0).
     * Slots are compact: m_numNodeSlots in [0, MAX_CTE_SCAN_NODE_SLOTS]. */
    struct NodeSlot {
      Uint32 m_ownerInstance;  // DBLQH instance that owns scanIterI
      Uint32 m_scanIterI;      // RNIL before first CONF and after EndOfData
      Uint16 m_sourceNodeId;   // DBLQH nodeId this slot tracks
      Int16 m_rowsOutstanding; // Declared rows minus received rows;
                               // negative before CONF/REF, bounded by 256
      bool m_endOfData;
      bool m_close_pending;   // Close after the current batch drains
      bool m_confPending;     // Awaiting CONF/REF for this batch
      bool m_batchPending;    // One request obligation until reply AND rows
    };
    /* One slot for each part of the CTE that this request reads
     * (cte_scan_start): a part is on one data node.  Sized to cover every
     * possible data node in the cluster (ABS_MAX_NDB_NODES = 145).  A
     * slot whose part is not yet started has no m_scanIterI, is not at
     * m_endOfData and has no batch pending (cte_scan_sendBatch); there is
     * no flag for it, which would grow every TreeNode by a word a slot. */
    static constexpr Uint32 MAX_CTE_SCAN_NODE_SLOTS = ABS_MAX_NDB_NODES;
    NodeSlot m_nodeSlots[MAX_CTE_SCAN_NODE_SLOTS];
    Uint32 m_numNodeSlots;
    NdbNodeBitmask m_nodes;   // Topology captured before CTE execution

    /* Per-column inline type info (2 words/col, encoded per
     * CteLinkedAttr.hpp).  Same role as CteLookupData::m_virtTypeInfo
     * — see comment there. */
    Uint32 *m_virtTypeInfo;
  };

  /* The batch buffers of a CTE lookup (CteLookupData) must not make the
   * TreeNode union larger: CteScanData, with its node slots, is the
   * largest member. */
  static_assert(sizeof(CteLookupData) <= sizeof(CteScanData),
                "CteLookupData grows the TreeNode union");

  /**
   * CTE materialization state tracked per CTE sub-tree in a compound query.
   * Each CTE progresses: NOT_STARTED → MATERIALIZING → READY (or FAILED).
   * CTE_LOOKUP nodes check this state to decide whether to send a lookup
   * request immediately or queue it for later.
   */
  struct CteContext {
    enum State {
      CTE_NOT_STARTED = 0,    // Waiting for its dependency masks' CTEs
      CTE_MATERIALIZING = 1,  // CTE scan in progress, hash table building
      CTE_READY = 2,          // Hash table complete, lookups can proceed
      CTE_FAILED = 3,         // CTE scan failed
      CTE_LOCAL_DONE = 4      // Local scans done + reported to DBTC;
                              // waiting for the cluster-wide READY
                              // broadcast (redistribution complete)
    };
    /* G2a/G2b probe-outcome cache (cte_single_group_plan.md): for
     * single-row / single-group CTEs the post-READY state is immutable
     * and holds at most one group, so a probe's outcome is a pure
     * function of its key bytes (guarded: no per-row-constructed
     * attrinfo, no outer-chain protocol, one owning tree node).  One
     * slot per CTE: the first eligible probe records its key and
     * correlation (FILLING); a GROUP_NOT_FOUND REF for that probe
     * makes it a cached MISS, after which byte-identical keys from the
     * same tree node are served locally — no CTE_LOOKUP round-trip.
     * G2b: for row-delivery leaves the fill probe additionally sets
     * CTE_LOOKUP_CACHE_FILL_FLAG, and DBLQH dual-ships the API-bound
     * payload as a CONF section ([fRef, fData, payload...]) — the slot
     * then becomes CACHE_ROW and byte-identical keys are served by
     * re-sending the payload to the API with a patched correlation.
     * A CONF for the fill probe WITHOUT a section (agg-feed/non-leaf
     * fill, or DBLQH capture failure) parks as ROW_EXISTS, a terminal
     * do-nothing state. */
    enum CacheKind {
      CACHE_NONE = 0,        // no fill attempted yet
      CACHE_FILLING = 1,     // fill probe in flight
      CACHE_MISS = 2,        // cached: key -> GROUP_NOT_FOUND
      CACHE_ROW_EXISTS = 3,  // terminal: a row exists, payload not captured
      CACHE_ROW = 4          // cached: key -> API payload (m_cachedRowPtrI)
    };
    Uint64 m_depMask;         // Bitmask: bit c set = depends on cteId c
    Uint32 m_cteId;           // CTE identifier (0-based)
    Uint32 m_state;           // CteContext::State
    Uint32 m_numResultCols;   // Number of aggregate result columns
    Uint32 m_scanTreeNodeNo;  // Tree node number of the CTE's scan node
    Uint32 m_flags;           // Bit 0 = CTE_SINGLE_ROW
    Uint32 m_cachedRowPtrI;   // RNIL or [fRef, fData, payload...] section (G2b)
    Uint32 m_cachedRowLen;    // Word count of the cached row section
    Uint32 m_cachedKeyPtrI;   // RNIL or key section of the cache slot
    Uint32 m_cachedKeyLen;    // Word count of the cached key
    Uint32 m_cacheFillTreeNodeI;    // Tree node owning the cache slot
    Uint32 m_cacheFillCorrelation;  // Correlation of the fill probe
    Uint32 m_cacheKind;             // CacheKind
    /* RONDB-1124: RNIL, or a section with the result of this scalar CTE
     * as linked entries, from section 1 of a READY signal
     * (CteStartMainReq::ScalarValuesSectionNum).  A CTE scan whose filter
     * reads it (CteScanData::m_linkedCteId) appends it to its AttrInfo. */
    Uint32 m_scalarValuesPtrI;
    /* No per-CTE node tracking for single-row CTEs: states exist on
     * every node and the redistribute owner is the constant DBTC node
     * (refToNode(m_senderRef)) — cte_single_row_kernel_plan.md. */
  };

  struct ScanFragHandle {
    enum SFH_State {
      SFH_NOT_STARTED = 0,
      SFH_SCANNING = 1,  // in LQH
      SFH_WAIT_NEXTREQ = 2,
      SFH_COMPLETE = 3,
      SFH_WAIT_CLOSE = 4,
      SFH_SCANNING_WAIT_CLOSE = 5
    };

    void init(Uint32 fid, bool readBackup) {
      m_fragId = fid;
      m_state = SFH_NOT_STARTED;
      m_readBackup = readBackup;
      m_ref = 0;
      m_rangeCnt = 0;
      m_rangePtrI = RNIL;
      m_paramPtrI = RNIL;
      m_keysSent = 0;
      m_totalRows = 0;
      m_bsRows = 0;
      m_bsBytes = 0;
    }

    Uint32 m_magic;
    Uint32 m_treeNodePtrI;
    Uint16 m_fragId;
    Uint8 m_state;
    Uint8 m_readBackup;
    Uint32 m_ref;
    Uint32 m_next_ref;
    Uint32 m_rangeCnt;
    Uint32 m_rangePtrI;  // Set of lower/upper bound keys.
    Uint32 m_paramPtrI;  // Set of interpreter parameters

    /**
     * Number of range/keys sent to this fragment in last SCAN_FRAGREQ.
     */
    Uint32 m_keysSent;

    /**
     * Total number of rows received from this fragment
     * for the active SCAN_FRAGREQ.
     */
    Uint32 m_totalRows;

    /**
     * The rows and bytes this fragment was given in its last SCAN_FRAGREQ
     * or SCAN_NEXTREQ: its part of the batch. Only read to tell what
     * stopped a fragment scan that has more rows (the batch statistics).
     */
    Uint32 m_bsRows;
    Uint32 m_bsBytes;

    // Below are requirements for the hash lists
    bool equal(const ScanFragHandle &other) const { return key == other.key; }
    Uint32 hashValue() const { return hashPtrI(key); }

    Uint32 key;  // Its own ptrI, used as hash key
    Uint32 nextHash, prevHash;

    union {
      Uint32 nextList;
      Uint32 nextPool;
    };
  };

  typedef RecordPool<ArenaPool<ScanFragHandle>> ScanFragHandle_pool;
  typedef SLFifoList<ScanFragHandle_pool> ScanFragHandle_list;
  typedef LocalSLFifoList<ScanFragHandle_pool> Local_ScanFragHandle_list;
  typedef KeyTable<ScanFragHandle_pool> ScanFragHandle_hash;

  /**
   * This class computes mean and standard deviation incrementally for a series
   * of samples. It is based on the NdbStatistics class which implement a
   * 'moving average' where the weight of older samples decrease exponentially.
   * The statistics may then adapt if different regions of the retrieved data
   * set has different properties.
   */
  class IncrementalStatistics : public NdbStatistics {
   public:
    IncrementalStatistics() : NdbStatistics(5) {}

    void sample(double observation) { update(observation); }

    bool isValid() const { return (m_noOfSamples > 0); }

    /* Upper 95% percentile of estimated rows returned pr key range */
    double getUpperEstimate() const {
      return (m_noOfSamples >= 2) ? getMean() + (2 * getStdDev())
                                  : getMean() * 1.20;
    }
  };  // IncrementalStatistics

  struct ScanFragData {
    Uint16 m_frags_complete;
    Uint16 m_frags_outstanding;
    /**
     * The number of fragment for which we have not yet sent SCAN_FRAGREQ but
     * will eventually do so.
     */
    Uint16 m_frags_not_started;
    /**
     * Number of outstanding JOIN_AGG_NULL_ROW_REQ operations for this scan
     * node. Used to defer scanFrag_parent_batch_complete until all CONFs
     * have been received, preventing premature restart of the scan while
     * null row operations are in flight.
     */
    Uint16 m_null_row_outstanding;
    Uint16 m_agg_range_cnt;   // Range counter for bitmask
    Uint32 *m_agg_range_corrs; // Parent corrs in range order
    Uint32 m_rows_received;   // #execTRANSID_AI
    Uint32 m_rows_expecting;  // Sum(ScanFragConf)
    Uint32 m_batch_chunks;    // #SCAN_FRAGREQ + #SCAN_NEXTREQ to retrieve batch
    Uint32 m_scanCookie;
    Uint32 m_schema_version_scanCookie;
    // DBDIH registered the scan (DIH_SCAN_TAB_CONF): scanFrag_complete
    // must report its completion
    bool m_dihScanRegistered;
    Uint32 m_fragCount;
    // The number of fragments that we scan in parallel.
    Uint32 m_parallelism;

    /**
     * The next correlation id known to be available if starting
     * more fragment scans.
     */
    Uint32 m_corrIdStart;

    /**
     * Mean and standard deviation statistic for the 'record pr key'
     * (fanout) returned for each key/bound sent *pr fragment*
     */
    IncrementalStatistics m_recsPrKeyStat;

    /**
     * Statistics for the 'BatchByteSize' consumed for each record.
     */
    IncrementalStatistics m_recSizeStat;

    /**
     * Total number of key/bounds in the process of being sent to
     * the fragments. (Not yet sent)
     */
    Uint32 m_keysToSend;

    /**
     * Total number of key/bounds sent and where the frag scans
     * has been reported as completed.
     */
    Uint32 m_completedKeys;

    /**
     * Number of rows returned from fragment scans where the scans
     * has been reported as completed.
     */
    Uint32 m_completedRows;

    /**
     * Total number of rows/bytes reported by SCAN_FRAGCONF for the current
     * execution of this operation.
     */
    Uint32 m_totalRows;
    Uint32 m_totalBytes;

    /**
     * Per-fragment row limit. When > 0, close the fragment scan after
     * this many rows instead of sending SCAN_NEXTREQ. Used for
     * MIN/MAX index optimization (maxRows=1).
     */
    Uint32 m_maxRows;

    /**
     * Fragments to scan at once in this request, when the API asked for
     * parallel scans of this scan, the root scan or a scan with a parent:
     * the request's share of the parallel scans of its query
     * (scanFrag_build).
     * 0: not asked for, scanFrag_parallelism() decides.
     */
    Uint32 m_fixedParallelism;

    /**
     * RONDB-1124: what the batches of this scan did in this request,
     * printed when the request ends (DUMP 2651,
     * scanFrag_printBatchStats). A round is one set of fragment requests
     * and continuations after which the scan reports its batch: one when
     * the scan starts for a batch of its parent, one for each time it
     * continues.
     */
    Uint32 m_statStarts;      // Started: the first table once, a joined
                              // table once per batch of its parent
    Uint32 m_statNextRounds;  // Continued with the next batch
    Uint32 m_statFragReqs;    // SCAN_FRAGREQ sent
    Uint32 m_statNextReqs;    // SCAN_NEXTREQ sent
    Uint32 m_statMoreRows;    // Answers with more to come: rows part full
    Uint32 m_statMoreBytes;   // ... bytes part full
    Uint32 m_statMoreOther;   // ... neither
    Uint64 m_statRows;        // Rows of all answers
    Uint64 m_statBytes;       // Bytes of all answers
    /**
     * Dynamic first match (dynamic_first_match_plan.md): the batches
     * started on one fragment, and the keys removeMatchedKeys() took out
     * of the later rounds (a key taken out is not sent to any of the
     * fragments of those rounds).
     */
    Uint32 m_statDfmBatches;
    Uint64 m_statKeysRemoved;
    /**
     * NULL-extended rows sent for this scan, and the JOIN_AGG_NULL_ROW_REQ
     * signals that carried them (null_row_batch_plan.md).
     */
    Uint64 m_statNullRows;
    Uint32 m_statNullRowSignals;
    /**
     * The query asked for dynamic first match on this scan
     * (QN_ScanFragParameters::SFP_DYNAMIC_FIRST_MATCH, set by
     * NdbQueryOptions::setDynamicFirstMatch). appendTreeNode uses it on an
     * existence join leaf whose keys go to every fragment, and ignores it
     * on any other scan.
     */
    bool m_dfmAsked;

    /**
     * Non-pruned firstMatch may save their original range and param's
     * before removeMatchedKeys()
     */
    Uint32 m_rangeCntSave;
    Uint32 m_rangePtrISave;  // Set of lower/upper bound keys.
    Uint32 m_paramPtrISave;  // Set of interpreter parameters

    ScanFragHandle_list::HeadPOD m_fragments;  // ScanFrag states
    union {
      PatternStore::HeadPOD m_prunePattern;
      Uint32 m_constPrunePtrI;
    };
    Uint32 m_scanFragReq[ScanFragReq::SignalLength + 2];

    ScanFragData()
        : m_frags_complete(0),
          m_frags_outstanding(0),
          m_frags_not_started(0),
          m_null_row_outstanding(0),
          m_agg_range_cnt(0),
          m_agg_range_corrs(nullptr),
          m_rows_received(0),
          m_rows_expecting(0),
          m_batch_chunks(0),
          m_scanCookie(0),
          m_dihScanRegistered(false),
          m_fragCount(0),
          m_parallelism(0),
          m_corrIdStart(0),
          m_recsPrKeyStat(),
          m_recSizeStat(),
          m_keysToSend(0),
          m_completedKeys(0),
          m_completedRows(0),
          m_totalRows(0),
          m_totalBytes(0),
          m_maxRows(0),
          m_fixedParallelism(0),
          m_statStarts(0),
          m_statNextRounds(0),
          m_statFragReqs(0),
          m_statNextReqs(0),
          m_statMoreRows(0),
          m_statMoreBytes(0),
          m_statMoreOther(0),
          m_statRows(0),
          m_statBytes(0),
          m_statDfmBatches(0),
          m_statKeysRemoved(0),
          m_statNullRows(0),
          m_statNullRowSignals(0),
          m_dfmAsked(false),
          m_rangeCntSave(0),
          m_rangePtrISave(RNIL),
          m_paramPtrISave(RNIL),
          m_fragments() {
      m_fragments.init();
    }
  };

  struct DeferredParentOps {
    /**
     * m_correlations contains a list of Correlation Values (Uint32)
     * which identifies parent rows which has been deferred.
     * m_it iterates this list, identifying the next parent row
     * for which to resume operation.
     */
    Correlation_list::Head m_correlations;
    Correlation_list::ConstDataBufferIterator m_it;

    DeferredParentOps() : m_correlations() { m_it.setNull(); }
    void init() {
      m_correlations.init();
      m_it.setNull();
    }
  };

  /**
   * A node in a Query
   *   (This is an instantiated version of QueryNode in
   *    include/kernel/signal/QueryTree.hpp)
   */
  struct TreeNode {
    static constexpr Uint32 MAGIC = ~RT_SPJ_TREENODE;

    TreeNode()
        : m_magic(MAGIC),
          m_state(TN_END),
          m_parentPtrI(RNIL),
          m_requestPtrI(RNIL),
          m_ancestors(),
          m_coverage(),
          m_predecessors(),
          m_dependencies(),
          m_resumeEvents(0),
          m_scanAncestorPtrI(RNIL),
          m_agg_match_bitmask(nullptr),
          m_agg_num_ranges(0)
#ifdef SPJ_TRACE_TIME
          ,m_scan_fragconf_count(0)
          ,m_scan_fragconf_len(0)
          ,m_lqhkeyconf_count(0)
          ,m_lqhkeyref_count(0)
          ,m_trace_first_send_us(~Uint32(0))
          ,m_trace_first_conf_us(~Uint32(0))
          ,m_trace_last_conf_us(~Uint32(0))
#endif
    {}

    TreeNode(Uint32 request)
        : m_magic(MAGIC),
          m_info(0),
          m_bits(T_LEAF),
          m_state(TN_BUILDING),
          m_parentPtrI(RNIL),
          m_agg_leaf_index(0),
          m_cteId(RNIL),
          m_requestPtrI(request),
          m_ancestors(),
          m_coverage(),
          m_predecessors(),
          m_dependencies(),
          m_resumeEvents(0),
          m_scanAncestorPtrI(RNIL),
          m_agg_match_bitmask(nullptr),
          m_agg_num_ranges(0),
          nextList(RNIL),
          prevList(RNIL),
          nextCursor(RNIL)
#ifdef SPJ_TRACE_TIME
          ,m_scan_fragconf_count(0)
          ,m_scan_fragconf_len(0)
          ,m_lqhkeyconf_count(0)
          ,m_lqhkeyref_count(0)
          ,m_trace_first_send_us(~Uint32(0))
          ,m_trace_first_conf_us(~Uint32(0))
          ,m_trace_last_conf_us(~Uint32(0))
#endif
    {
      //    m_send.m_ref = 0;
      m_send.m_correlation = 0;
      m_send.m_keyInfoPtrI = RNIL;
      m_send.m_attrInfoPtrI = RNIL;
    }

    // TreeNode represent either a 'lookup' or 'scan' operation.
    // CTE subtree containers are lightweight and treated as lookups.
    bool isLookup() const {
      return (m_info == &g_LookupOpInfo ||
              m_info == &g_CteLookupOpInfo ||
              m_info == &g_CteSubtreeOpInfo) &&
             m_info != &g_CteScanOpInfo;
    }
    bool isScan() const { return !isLookup(); }

    const Uint32 m_magic;
    const struct OpInfo *m_info;

    enum TreeNodeState {
      /**
       * Initial
       */
      TN_BUILDING = 1,

      /**
       * Tree node is preparing
       */
      TN_PREPARING = 2,

      /**
       * Tree node is build and prepared, but not active
       */
      TN_INACTIVE = 3,

      /**
       * Tree node is active (i.e has outstanding request(s))
       */
      TN_ACTIVE = 4,

      /**
       * Tree node is "finishing" (after TN_INACTIVE)
       */
      TN_COMPLETING = 5,

      /**
       * end-marker, not a valid state
       */
      TN_END = 0
    };

    enum TreeNodeBits {
      T_ATTR_INTERPRETED = 0x1,

      /**
       * Will node be executed only once (::parent_row())
       *   implies key/attr-info will be disowned (by send-signal)
       */
      T_ONE_SHOT = 0x2,

      /**
       * Is keyinfo "constructed"
       *   (implies key info will be disowned (by send-signal)
       */
      T_KEYINFO_CONSTRUCTED = 0x4,

      /**
       * Is attrinfo "constructed"
       *   (implies attr info will be disowned (by send-signal)
       */
      T_ATTRINFO_CONSTRUCTED = 0x8,

      /**
       * Is this node a leaf-node
       */
      T_LEAF = 0x10,

      /**
       * Does this node have a user projection. (The index access part of
       * an index lookup operation has no user projection, since only the
       * base table tuple is sent to the API.)
       */
      T_USER_PROJECTION = 0x20,

      /**
       * Is this a unique index lookup (on index table)
       *   (implies some extra error handling code)
       */
      T_UNIQUE_INDEX_LOOKUP = 0x40,

      /**
       * Should this node buffers its rows or 'm_matched' bitmask?
       *  We could request the buffer to store either the 'ROW',
       *  as received by TRANSID_AI, and/or a 'MATCH' bitMask.
       *  If 'ROW' is not specified, the correlationId of the
       *  row is stored nevertheless.
       */
      T_BUFFER_ROW = 0x80,
      T_BUFFER_MATCH = 0x100,
      T_BUFFER_ANY = (T_BUFFER_ROW | T_BUFFER_MATCH),

      /**
       * Should row/match buffers have dictionary (i.e random access capability)
       *  This is typically used when having nodes depending on multiple parents
       *  so that when row gets available from "last" parent, a key can be
       *  constructed using correlation value from parents
       */
      T_BUFFER_MAP = 0x200,

      /**
       * Do *I need* to know when all ancestors has completed this batch
       */
      T_NEED_REPORT_BATCH_COMPLETED = 0x400,

      /**
       * Constant prune pattern
       */
      T_CONST_PRUNE = 0x800,

      /**
       * Prune pattern
       */
      T_PRUNE_PATTERN = 0x1000,

      /**
       * Should fragment scan be parallel
       */
      T_SCAN_PARALLEL = 0x2000,

      /**
       * Possible requesting resultset for this fragment scan to be repeated
       */
      T_SCAN_REPEATABLE = 0x4000,

      /**
       * An anti-join (NI_ANTI_JOIN, MatchNullOnly in the API): the result
       * has the parent rows without a match.  T_FIRST_MATCH is set too.
       * As a scan T_AGGREGATE_LEAF it is the leaf of an existence join
       * (RONDB-1167): scanFrag_send() asks DBLQH not to aggregate the rows
       * of the scan, and the parent rows without a match reach the
       * aggregation as the NULL rows of an outer join do
       * (handleAggLeafScanComplete()).
       */
      T_ANTI_JOIN = 0x8000,

      /**
       * Does this node need the m_prepare() method to be called.
       *  (Also implies RT_NEED_PREPARE is set)
       */
      T_NEED_PREPARE = 0x10000,

      /**
       * Does this node need the m_complete() method to be called.
       *  (Also implies RT_NEED_COMPLETE is set)
       *
       */
      T_NEED_COMPLETE = 0x20000,

      /**
       * Allow inner-join optimizations for this treeNode.
       * (No outer-join semantics required)
       */
      T_INNER_JOIN = 0x40000,

      /**
       * A TRANSID_AI signal is returned for each row found by the datanodes.
       */
      T_EXPECT_TRANSID_AI = 0x80000,

      /**
       * Results from this TreeNode need to be produced in sorted
       * order, as defined by the index being used.
       * (Also require that T_SCAN_PARALLEL is set)
       */
      T_SORTED_ORDER = 0x100000,

      /**
       * Allow FirstMatch elimination when multiple rows matching the
       * same key or range
       */
      T_FIRST_MATCH = 0x200000,

      /**
       * Need congestion control of this TreeNode. Possible suspend it
       * and later resume the operations on it.
       */
      T_CHK_CONGESTION = 0x400000,

      /**
       * Reduce number of keys/ranges to be requested in remaining
       * SCAN_FRAGREQ. Is a part of firstMatch optimization, which in
       * some cases allows us to conclude the 'firstMatch' after the
       * first matching row was found.
       */
      T_REDUCE_KEYS = 0x800000,

      /**
       * This node is the aggregation leaf - only this node sends
       * results to the API when aggregation is active.
       * The aggregation program is executed by DBLQH (black box to SPJ).
       */
      T_AGGREGATE_LEAF = 0x1000000,

      /**
       * Set together with T_CONST_PRUNE or T_PRUNE_PATTERN on a scan of
       * a table with partition hash fanout (SF_PRUNE_INTERVAL): the prune
       * key holds the base-key columns, and it maps to the fanout
       * fragments of the raw hashes [H, H + fanout), where H is the
       * grouped base hash (computeBasePartitionHash).
       * A const-pruned interval scan has one ScanFragHandle per fragment
       * of the interval and keeps its ranges on the first handle, shared
       * by all of them, as a scan without pruning does. Code that has to
       * know whether each handle holds its own ranges tests
       * T_PRUNE_PATTERN only.
       * A pattern-pruned interval scan has a handle for every fragment,
       * as any pattern-pruned scan, and scanFrag_parent_row appends the
       * range of a parent row to the handle of each fragment of its
       * interval, a copy each (scanFrag_appendRange).
       */
      T_PRUNE_INTERVAL = 0x2000000,

      /**
       * Set on every TreeNode that is a proper ancestor of the
       * T_AGGREGATE_LEAF node. Used to detect intermediate outer join
       * nodes that need null row propagation for chained outer joins.
       */
      T_AGGREGATE_ANCESTOR = 0x4000000,

      /**
       * Set on a scan T_AGGREGATE_LEAF node when
       * scanFrag_parent_batch_complete is deferred because there are
       * outstanding JOIN_AGG_NULL_ROW_REQ operations. The restart is
       * triggered from execJOIN_AGG_NULL_ROW_CONF when
       * m_null_row_outstanding reaches 0.
       */
      T_NULL_ROW_DEFERRED_RESTART = 0x8000000,

      /**
       * This scan node belongs to a CTE materialization sub-tree.
       * scanFrag_send() uses CTE aggStateKey instead of the main one.
       * When all fragments complete, CTE completion is reported to DBTC.
       */
      T_CTE_SCAN = 0x10000000,

      /**
       * Part A: the enclosing CTE subtree feeds its aggregator
       * indirectly — via a nested CTE_LOOKUP leaf whose result rows
       * (not the base scan rows) are what populate the CTE's hash
       * table. The base scan marked with this bit must NOT set
       * JoinAggFlag on its SCAN_FRAGREQ; its rows come back to DBSPJ
       * as plain TRANSID_AI and drive cte_lookup_parent_row / cte_lookup_send
       * for each scanned row. The CTE_LOOKUP leaf carries the real
       * agg feed via joinAggStateKey.
       */
      T_CTE_INDIRECT_FEED = 0x20000000,

      /**
       * The first scan of a CTE body (no parent). It scans this
       * worker's share of the fragments of its table: fragment f is
       * scanned by the worker holding fragment (f % R) of the query's
       * routing table, R being the routing table's fragment count
       * (cteRootShareHolds). It is prepared like a child scan: DIH
       * gives the fragments and their nodes, and execDIH_SCAN_TAB_CONF
       * keeps the share, which can be empty.
       */
      T_CTE_ROOT_SHARE = 0x40000000,

      // End marker...
      T_END = 0
    };

    /**
     * Describe whether a node operation should wait for operations
     * it depends on to complete, and the resume when all result
     * rows has been sent. (Used as a bitmask)
     */
    enum TreeNodeResumeEvents { TN_EXEC_WAIT = 0x08, TN_RESUME_NODE = 0x10 };

    bool isLeaf() const { return (m_bits & T_LEAF) != 0; }

    // table or index this TreeNode operates on, and its schemaVersion
    Uint32 m_tableOrIndexId;
    Uint32 m_schemaVersion;

    // TableId if 'm_tableOrIndexId' is an index, else equal
    Uint32 m_primaryTableId;

    Uint32 m_bits;
    Uint32 m_state;
    Uint32 m_node_no;
    Uint32 m_batch_size;
    Uint32 m_parentPtrI;
    Uint32 m_agg_leaf_index;   // Multi-leaf: 0..255, encoded in aggStateKey
    Uint32 m_cteId;            // CTE identifier when T_CTE_SCAN, else RNIL
    const Uint32 m_requestPtrI;

    /**
     * The TreeNode organize its descendant nodes in two different lists:
     *
     * m_child_nodes: (The dependent nodes)
     *   Are the list of descendant nodes as organized by the request sent
     *   from the SPJ API. All child-TreeNodes will have their 'm_parentPtrI'
     *   referring 'this' TreeNode.
     *
     * m_next_nodes: (The execution order)
     *   The list of TreeNodes having operations to be started after
     *   this TreeNode, either when a single operation completes, or
     *   after completion of entire 'batch' from this TreeNode.
     *   All 'm_child_nodes' will either be directly included in
     *   the 'next' list, or be included in the 'next' list of some
     *   'next' TreeNodes.
     *   Usage is to set up a more sequential execution plan than what
     *   is available through the 'child' list.
     */
    Dependency_map::Head m_child_nodes;
    Dependency_map::Head m_next_nodes;

    /**
     * We provide some TreeNodeBitMap's. Useful to check how
     * a specific node relates to other TreeNodes:
     *
     * - 'ancestors' are the set of TreeNodes reachable through
     *    this node's (grand-)parentPtr(s)
     * - 'coverage' is the set of (grand-)children reachable through
     *    a 'm_child_nodes' dive. Also include this TreeNode itself.
     * - 'predecessors' are the TreeNodes which will be executed prior
     *    to this TreeNode. This include all 'ancestors', as well as
     *    other TreeNodes which the SPJ 'query planner' may decide
     *    to execute prior to this TreeNode.
     * - 'dependencies' are the sub set of 'predecessors' where
     *    there are an inner-join relation specified between the
     *    TreeNodes.
     *
     * 'ancestors' and 'coverage' relates to the topology of the query
     * as represented by parentPtrI and m_child_nodes. 'predecessors' and
     * 'dependencies' relates to the order of execution, as represented by
     * 'm_next_nodes'.
     */
    TreeNodeBitMask m_ancestors;
    TreeNodeBitMask m_coverage;
    TreeNodeBitMask m_predecessors;
    TreeNodeBitMask m_dependencies;

    PatternStore::Head m_keyPattern;
    PatternStore::Head m_attrParamPattern;

    // Memory Arena with lifetime limited to current result batch / node
    ArenaHead m_batchArena;

    // RowBuffers for this TreeNode only
    RowBuffer m_rowBuffer;

    /**
     * Rows buffered by this node
     */
    RowCollection m_rows;

    /**
     * T_CHK_CONGESTION may cause execution of child operations to
     * be deferred.  These operations are queued in the 'struct
     * DeferredParentOps' The congestion check will always happen on a Scan
     * TreeNode having some Lookup children, which are the operations which
     * might be deferred.
     */
    DeferredParentOps m_deferred;

    /**
     * Set of TreeNodeResumeEvents, possibly or'ed.
     */
    Uint32 m_resumeEvents;

    /**
     * The Scan-TreeNode being the head of the inner-joined-branch
     * this node is a member of.
     */
    Uint32 m_scanAncestorPtrI;

    Uint32 *m_agg_match_bitmask;     // Combined match bitmask (ndbd_malloc'd)
    Uint32 m_agg_num_ranges;         // Number of parent rows (= scan ranges)

    union {
      LookupData m_lookup_data;
      ScanFragData m_scanFrag_data;
      CteLookupData m_cteLookup_data;
      CteSubtreeData m_cteSubtree_data;
      CteScanData m_cteScan_data;
    };

    struct {
      Uint32 m_ref;  // dst for signal
      /** Each tuple has a 16-bit id that is unique within that operation,
       * batch and SPJ block instance. The upper half word of m_correlation
       * is the id of the parent tuple, and the lower half word is the
       * id of the current tuple.*/
      Uint32 m_correlation;
      Uint32 m_keyInfoPtrI;   // keyInfoSection
      Uint32 m_attrInfoPtrI;  // attrInfoSection
    } m_send;

    // Below are requirements for the hash lists
    bool equal(const TreeNode &other) const { return key == other.key; }
    Uint32 hashValue() const { return hashPtrI(key); }

    Uint32 key;  // Its own ptrI, used as hash key
    Uint32 nextHash, prevHash;

    union {
      Uint32 nextList;
      Uint32 nextPool;
    };
    Uint32 prevList;
    Uint32 nextCursor;
#ifdef SPJ_TRACE_TIME
    Uint32 m_scan_fragconf_count;
    Uint32 m_scan_fragconf_len;
    Uint32 m_lqhkeyconf_count;
    Uint32 m_lqhkeyref_count;
    /**
     * Microseconds from the start of the request (Request::m_trace_start)
     * to the first LQHKEYREQ / SCAN_FRAGREQ this node sent, and to the
     * first and the last LQHKEYCONF / SCAN_FRAGCONF it received.
     * ~0: none yet.
     */
    Uint32 m_trace_first_send_us;
    Uint32 m_trace_first_conf_us;
    Uint32 m_trace_last_conf_us;
#endif
  };  // struct TreeNode

  static const Ptr<TreeNode> NullTreeNodePtr;

  typedef RecordPool<ArenaPool<TreeNode>> TreeNode_pool;
  typedef KeyTable<TreeNode_pool> TreeNode_hash;
  typedef DLFifoList<TreeNode_pool> TreeNode_list;
  typedef LocalDLFifoList<TreeNode_pool> Local_TreeNode_list;

  typedef SLList<TreeNode_pool, IA_Cursor> TreeNodeCursor_list;
  typedef LocalSLList<TreeNode_pool, IA_Cursor> Local_TreeNodeCursor_list;

  /**
   * A request (i.e a query + parameters)
   */
  struct Request {
    enum RequestBits {
      RT_SCAN = 0x1  // unbounded result set, scan interface
      ,
      RT_MULTI_SCAN = 0x4  // Is there several scans in request
      ,
      RT_NEED_PREPARE = 0x10  // Does any node need m_prepare hook
      ,
      RT_NEED_COMPLETE = 0x20  // Does any node need m_complete hook
      ,
      RT_REPEAT_SCAN_RESULT = 0x40  // Repeat bushy scan result when required
      ,
      RT_AGGREGATE = 0x80  // Request contains aggregation (only leaf sends to API)
      ,
      RT_AGG_ANCESTOR_MATCH = 0x100,  // Match tracking for intermediate agg ancestors
      RT_CTE_PHASE = 0x200,   // CTE materialization scans in progress
      RT_REQUESTER_FAILED = 0x400  // Scan: the requesting TC's node failed,
                                   // no SCAN_NEXTREQ can arrive any more
    };

    enum RequestState {
      RS_BUILDING = 0x1,
      RS_PREPARING = 0x2,
      RS_RUNNING = 0x3,
      RS_COMPLETING = 0x4,

      RS_ABORTING = 0x1000,  // Or:ed together with other states
      RS_WAITING = 0x2000,   // Waiting for SCAN_NEXTREQ

      RS_ABORTED = 0x2008,  // Aborted and waiting for SCAN_NEXTREQ
      RS_END = 0
    };

    Request() {}
    Request(const ArenaHead &arena) : m_arena(arena) {}
    Uint32 m_magic;
    Uint32 m_bits;
    Uint32 m_state;
    Uint32 m_errCode;
    Uint32 m_node_cnt;
    Uint32 m_senderRef;
    Uint32 m_senderData;
    Uint32 m_rootResultData;
    Uint32 m_rootFragId;
    Uint32 m_rootFragCnt;
    /**
     * RONDB-1124: this request's share of the parallel scans of its
     * query, from DBTC (ScanFragReq::getParallelScansShare): the fragments
     * it scans at once on each of its scans. 0: none given.
     */
    Uint32 m_parallelScansShare;
    /**
     * The fragments of the routing table this worker holds, which give
     * its share of the fragments of each CTE body's first scan
     * (T_CTE_ROOT_SHARE), set by cteRootShareInit at the first one:
     * the routing table's fragment count, 0 before, and the fragment
     * ids of a MultiFrag request modulo that count (m_cteRootFragCnt of
     * them; nullptr when the request has the single fragment
     * m_rootFragId).
     */
    Uint32 m_cteRootPartitionCount;
    Uint32 m_cteRootFragCnt;
    Uint32 *m_cteRootFragIds;
    Uint32 m_transId[2];
    Uint32 m_user_id;
    TreeNode_list::Head m_nodes;
    TreeNodeCursor_list::Head m_cursor_nodes;
    Uint32 m_cnt_active;  // No of "running" nodes
    TreeNodeBitMask
        m_active_tree_nodes;  // Nodes which will return more data in NEXTREQ
    TreeNodeBitMask
        m_completed_tree_nodes;  // Nodes wo/ any 'outstanding' signals
    TreeNodeBitMask
        m_suspended_tree_nodes;  // Nodes suspended by SPJ congestion control
    Uint32 m_rows;               // Rows accumulated in current batch
    Uint32 m_outstanding;        // Outstanding signals, when 0, batch is done
    Uint16 *m_lookup_node_data;  // Dynamically allocated [MAX_NDB_NODES]
    Uint32 *m_aggStateKeys;      // Dynamically allocated [MAX_NDB_NODES]
    NdbNodeBitmask m_aggNodes;
    NDB_TICKS m_lastHbrepTicks;  // Last time SCAN_HBREP was sent during JoinAgg bypass

    // CTE tracking — compound queries with CTE sub-trees.
    // Dynamically allocated via lc_ndbd_pool_malloc on first CTE registration.
    CteContext *m_cteContexts;
    Uint32 m_numCtes;       // Number of CTE contexts registered (0 if no CTEs)
    Uint32 m_ctesReady;     // Count of CTEs that reached CTE_READY state
    Uint32 m_cteScansComplete; // Count of CTE scans fully completed
    /* RONDB-1120 P1: DBTC's per-query discriminator (its scan record
     * index, = JoinAggSetupReq::senderData) from the aggKeys section.
     * Forwarded to DBLQH beside every joinAggStateKey word so DBLQH
     * resolves the state by identity (transid, queryTag, cteId).
     * RNIL when the aggKeys section carried no tag. */
    Uint32 m_joinAggQueryTag;
    /**
     * Per-CTE per-node aggStateKeys.  Flat array indexed as
     * [cteIndex * MAX_NDB_NODES + nodeId].  Dynamically allocated
     * when CTE keys are parsed from the aggKeys section.
     */
    Uint32 *m_cteAggStateKeys;
    Uint32 *m_cteAggOwnerInstances;
    /**
     * Per-CTE owner list (RONDB-1120): DBTC's SETUP target set for that
     * CTE in ascending node order, from the aggKeys section.  Flat
     * array [cteIndex * MAX_NDB_NODES + k] with m_cteOwnerCount[cteIndex]
     * entries, m_numCteKeyBlocks CTE blocks; lives in the
     * m_cteAggStateKeys allocation.  DBLQH builds the same list from
     * JoinAggSetupReq::setupNodes, so owner = hash % count agrees
     * cluster-wide by construction; virtual CTE fragment K scans the
     * K-th owner.
     */
    Uint32 *m_cteOwnerNodes;
    Uint32 *m_cteOwnerCount;
    Uint32 m_numCteKeyBlocks;

    ArenaHead m_arena;

#ifdef SPJ_TRACE_TIME
    Uint32 m_cnt_batches;
    Uint32 m_sum_rows;
    Uint32 m_sum_running;
    Uint32 m_sum_waiting;
    NDB_TICKS m_save_time;
    // When DBSPJ received the request; the per tree node times count from it
    NDB_TICKS m_trace_start;
#endif

    // Entire query may be either a 'scan' or 'lookup' type
    bool isScan() const { return (m_bits & RT_SCAN) != 0; }
    bool isLookup() const { return (m_bits & RT_SCAN) == 0; }

    bool equal(const Request &key) const {
      return m_senderData == key.m_senderData &&
             m_transId[0] == key.m_transId[0] &&
             m_transId[1] == key.m_transId[1];
    }

    Uint32 hashValue() const { return m_transId[0] ^ m_senderData; }

    union {
      Uint32 nextHash;
      Uint32 nextPool;
    };
    Uint32 prevHash;
  };  // struct Request

 private:
  /**
   * These are the rows in ndbinfo.counters that concerns the SPJ block.
   * @see Ndbinfo::counter_id.
   */
  enum CounterId {
    /**
     * This is the number of incoming LQHKEYREQ messages (i.e queries with a
     * lookup as root).
     */
    CI_READS_RECEIVED = 0,

    /**
     * This is the number of lookup operations (LQHKEYREQ) sent to a local
     * LQH block.
     */
    CI_LOCAL_READS_SENT = 1,

    /**
     * This is the number of lookup operations (LQHKEYREQ) sent to a remote
     * LQH block.
     */
    CI_REMOTE_READS_SENT = 2,

    /**
     * No of lookup operations which did not return a row (LQHKEYREF).
     * (Most likely due to non matching key, or predicate
     * filter which evaluated  to 'false').
     */
    CI_READS_NOT_FOUND = 3,

    /**
     * This is the number of incoming queries where the root operation is a
     * fragment scan and this is a "direct scan" that does not go via an index.
     */
    CI_TABLE_SCANS_RECEIVED = 4,

    /**
     * This is the number of "direct" fragment scans (i.e. no via an ordered
     * index)sent to the local LQH block.
     */
    CI_LOCAL_TABLE_SCANS_SENT = 5,

    /**
     * This is the number of incoming queries where the root operation is a
     * fragment scan which scans the fragment via an ordered index..
     */
    CI_RANGE_SCANS_RECEIVED = 6,

    /**
     * This the number of scans using ordered indexes that have been sent to the
     * local LQH block.
     */
    CI_LOCAL_RANGE_SCANS_SENT = 7,

    /**
     * This the number of scans using ordered indexes that have been sent to a
     * remote LQH block.
     */
    CI_REMOTE_RANGE_SCANS_SENT = 8,

    /**
     * No of scan batches (on range or full table) returned to ndbapi
     */
    CI_SCAN_BATCHES_RETURNED = 9,

    /**
     * Total no of rows returned from scans.
     */
    CI_SCAN_ROWS_RETURNED = 10,

    /**
     * No of prunable indexscans that has been received
     */
    CI_PRUNED_RANGE_SCANS_RECEIVED = 11,

    /**
     * No of "const" prunable index scans that has been received
     * i.e index-scan only access 1 partition
     */
    CI_CONST_PRUNED_RANGE_SCANS_RECEIVED = 12,

    CI_END = 13  // End marker - not a valid counter id.
  };

  /**
   * This is a set of counters for monitoring the behavior of the SPJ block.
   * They may be read through the ndbinfo.counters SQL table.
   */
  class MonotonicCounters {
   public:
    MonotonicCounters() {
      for (int i = 0; i < CI_END; i++) {
        m_counters[i] = 0;
      }
    }

    Uint64 get_counter(CounterId id) const { return m_counters[id]; }

    void incr_counter(CounterId id, Uint64 delta) { m_counters[id] += delta; }

   private:
    Uint64 m_counters[CI_END];

  } c_Counters;

  typedef RecordPool<ArenaPool<Request>> Request_pool;
  typedef DLList<Request_pool> Request_list;
  typedef LocalDLList<Request_pool> Local_Request_list;
  typedef DLHashTable<Request_pool> Request_hash;
  typedef DLHashTable<Request_pool>::Iterator Request_iterator;

  ArenaAllocator m_arenaAllocator;
  Request_pool m_request_pool;
  Request_hash m_scan_request_hash;
  Request_hash m_lookup_request_hash;
  ArenaPool<DataBufferSegment<14>> m_dependency_map_pool;
  TreeNode_pool m_treenode_pool;
  TreeNode_hash m_treenode_hash;
  ScanFragHandle_pool m_scanfraghandle_pool;
  ScanFragHandle_hash m_scanfraghandle_hash;

  TableRecord *m_tableRecord;
  UintR c_tabrecFilesize;

  NdbNodeBitmask c_alive_nodes;

  /* The owner list of CTE 'cteIdx' in a request (Request::m_cteOwnerNodes):
   * DBTC's SETUP target set, the list every DBLQH routes over too. */
  Uint32 cteOwnerCount(const Request *req, Uint32 cteIdx) const {
    ndbrequire(req->m_cteOwnerCount != nullptr &&
               cteIdx < req->m_numCteKeyBlocks);
    return req->m_cteOwnerCount[cteIdx];
  }
  Uint32 cteOwnerNode(const Request *req, Uint32 cteIdx, Uint32 k) const {
    ndbrequire(k < cteOwnerCount(req, cteIdx));
    return req->m_cteOwnerNodes[cteIdx * MAX_NDB_NODES + k];
  }
  void cteOwnerNodes(const Request *req, Uint32 cteIdx,
                     NdbNodeBitmask &mask) const;

  // False when query memory for the per-node arrays is exhausted; the
  // Request is then fully initialized for cleanup() (F27).
  bool do_init(Request *, const LqhKeyReq *, Uint32 senderRef);
  void store_lookup(Ptr<Request>);
  void handle_early_lqhkey_ref(Signal *, const LqhKeyReq *, Uint32 err);
  void rejectMalformedLqhKeyReq(Signal *, const LqhKeyReq *, SectionHandle &,
                                Uint32 err) __attribute__((cold, noinline));
  void sendTCKEYREF(Signal *signal, Uint32 ref, Uint32 routeRef);
  void sendTCKEYCONF(Signal *signal, Uint32 len, Uint32 ref, Uint32 routeRef);

  bool do_init(Request *, const ScanFragReq *, Uint32 senderRef);
  bool alloc_request_node_arrays(Request *);
  void store_scan(Ptr<Request>);
  void handle_early_scanfrag_ref(Signal *, const ScanFragReq *, Uint32 err);
  void rejectMalformedScanFragReq(Signal *, const ScanFragReq *,
                                  SectionHandle &, Uint32 err)
      __attribute__((cold, noinline));

  // The per-CTE metadata of the aggregation keys of a SCAN_FRAGREQ, kept
  // until build() has created the CteContexts
  struct ParsedCteMeta {
    Uint32 cteId;
    Uint64 depMask;
    Uint32 flags;
  };
  static constexpr Uint32 MaxCteKeyBlocks = 64;
  Uint32 parseJoinAggKeys(Ptr<Request>, Uint32 ptrI, Uint32 offset,
                          ParsedCteMeta *cteMeta, Uint32 &cteMetaCount);
  void setRootKeyInfo(Ptr<TreeNode> rootNodePtr, Uint32 keyPtrI);

  bool checkRequest(const Ptr<Request>);

  struct BuildKeyReq {
    Uint32 hashInfo[4];  // Used for hashing
    Uint32 fragId;
    Uint32 fragDistKey;
    Uint32 receiverRef;  // NodeId + InstanceNo
  };

  /**
   * Build
   */
  const OpInfo *getOpInfo(Uint32 op);
  Uint32 build(Build_context &, Ptr<Request>, SectionReader &, SectionReader &);
  Uint32 validateAggregateFlags(Build_context &, Ptr<Request>);
  void setLocalBatchSizes(Ptr<Request> requestPtr);
  Uint32 scansOfJoin(Ptr<Request> requestPtr, Uint32 cteId);
  Uint32 initRowBuffers(Ptr<Request>);

  void setupAncestors(Ptr<Request> requestPtr, Ptr<TreeNode> treeNodePtr,
                      Uint32 scanAncestorPtrI);

  Uint32 buildExecPlan(Ptr<Request> requestPtr);
  Uint32 planParallelExec(Ptr<Request> requestPtr, Ptr<TreeNode> treeNodePtr);

  Uint32 planSequentialExec(Ptr<Request> requestPtr,
                            const Ptr<TreeNode> branchPtr,
                            Ptr<TreeNode> prevExecPtr,
                            TreeNodeBitMask outerJoins = TreeNodeBitMask());

  Uint32 appendTreeNode(Ptr<Request> requestPtr, Ptr<TreeNode> treeNodePtr,
                        Ptr<TreeNode> prevExecPtr);

  void dumpExecPlan(Ptr<Request>, Ptr<TreeNode> node);

  /**
   * Prepare and execute
   */
  void prepare(Signal *, Ptr<Request>);
  void checkPrepareComplete(Signal *, Ptr<Request>);
  void checkBatchComplete(Signal *, Ptr<Request>);
  void batchComplete(Signal *, Ptr<Request>);
  void handleJoinAggNextBatch(Signal *, Ptr<Request>);
  void handleCtePhaseNextBatch(Signal *, Ptr<Request>);
  void prepareNextBatch(Signal *, Ptr<Request>);
  void sendConf(Signal *, Ptr<Request>, bool is_complete);
  void complete(Signal *, Ptr<Request>);
  void cleanup(Ptr<Request>, bool in_hash);
  void cleanupBatch(Ptr<Request>, bool done);
  void abort(Signal *, Ptr<Request>, Uint32 errCode);
  void abortAndCheckBatchComplete(Signal *, Ptr<Request>, Uint32 errCode)
      __attribute__((cold, noinline));
  Uint32 nodeFail(Signal *, Ptr<Request>, NdbNodeBitmask mask);

  Uint32 createNode(Build_context &, Ptr<Request>, Ptr<TreeNode> &);
  void handleTreeNodeComplete(Signal *, Ptr<Request>, Ptr<TreeNode>);
  void reportAncestorsComplete(Signal *, Ptr<Request>, Ptr<TreeNode>);
  void registerActiveCursor(Ptr<Request>, Ptr<TreeNode>);
  void nodeFail_checkRequests(Signal *);
  void cleanup_common(Ptr<Request>, Ptr<TreeNode>);

  void removeMatchedKeys(Ptr<Request>, Ptr<TreeNode>, Ptr<ScanFragHandle>);
  static bool isDynamicFirstMatchLeaf(const TreeNode *treeNode);

  /**
   * The per-row part of execTRANSID_AI, for a row of tree node
   * treeNodePtr in linear memory (m_buffer1): the scan ancestors' match
   * bits, the row buffer or the congestion deferral, and the next tree
   * nodes.  Also run for each row of a batch reply with rows
   * (cte_lookup_batch_rows).  The caller counts the signal(s) that
   * carried the row; senderRef is their sender (error insert 17122).
   */
  void handleReceivedRow(Signal *, Ptr<Request>, Ptr<TreeNode>,
                         LinearSectionPtr linearPtr, Uint32 senderRef);

  /**
   * Row buffering
   */
  Uint32 storeRow(Ptr<TreeNode> treeNodePtr, const RowPtr &row);
  Uint32 *stackAlloc(RowBuffer &dst, RowRef &, Uint32 len);

  void add_to_list(SLFifoRowList &list, RowRef);
  Uint32 add_to_map(RowMap &map, Uint32, RowRef);

  void setupRowPtr(Ptr<TreeNode> treeNodePtr, RowPtr &dst, const Uint32 *src);
  Uint32 *get_row_ptr(RowRef pos);

  void getBufferedRow(const Ptr<TreeNode>, Uint32 rowId, RowPtr *row);

  void resumeBufferedNode(Signal *, Ptr<Request>, Ptr<TreeNode>);
  void resumeCongestedNode(Signal *, Ptr<Request>, Ptr<TreeNode>);

  /**
   * SLFifoRowListIterator
   */
  bool first(const SLFifoRowList &list, SLFifoRowListIterator &);
  bool next(SLFifoRowListIterator &);

  /**
   * RowMapIterator
   */
  bool first(const RowMap &map, RowMapIterator &);
  bool next(RowMapIterator &);

  /**
   * RowIterator:
   * Abstraction which may iterate either a RowList or Map
   */
  bool first(const RowCollection &, RowIterator &);
  bool next(RowIterator &);

  /**
   * Misc
   */
  Uint32 buildRowHeader(RowPtr::Header *, LinearSectionPtr, Uint32 maxCnt);
  void requireRowColumnCount(LinearSectionPtr, Uint32 maxCnt)
      __attribute__((cold, noinline));
  Uint32 buildParamRowHeader(RowPtr::Header *, const Uint32 *&src,
                             const Uint32 *end, Uint32 cnt);
  void getCorrelationData(const RowPtr::Row &row, Uint32 col,
                          Uint32 &correlationNumber);
  Uint32 appendToPattern(Local_pattern_store &, DABuffer &tree, Uint32);
  Uint32 appendParamToPattern(Local_pattern_store &, const RowPtr::Row &,
                              Uint32);
  Uint32 appendParamHeadToPattern(Local_pattern_store &, const RowPtr::Row &,
                                  Uint32);

  Uint32 appendReaderToSection(Uint32 &ptrI, SectionReader &, Uint32);
  Uint32 appendColToSection(Uint32 &ptrI, const RowPtr::Row &, Uint32 col,
                            bool &hasNull);
  Uint32 appendPkColToSection(Uint32 &ptrI, const RowPtr::Row &, Uint32 col);
  Uint32 appendAttrinfoToSection(Uint32 &, const RowPtr::Row &, Uint32 col,
                                 bool &hasNull);
  Uint32 appendAttrinfoWithTableMeta(Uint32 &dst, const RowPtr::Row &row,
                                     Uint32 col, Uint32 tableId,
                                     Uint32 schemaVersion, bool &hasNull);
  /**
   * Emit a CTE virt-column linked-attr entry: 2-word inline type info
   * (CteLinkedAttr.hpp encoding) followed by the column's
   * AttributeHeader + data.  Used in place of
   * appendAttrinfoWithTableMeta when the source TreeNode is a CTE op
   * (m_primaryTableId == 0).  See cte_filter_phase_e1k.md for design.
   */
  Uint32 appendCteAttrinfoWithVirtMeta(Uint32 &dst, const RowPtr::Row &row,
                                        Uint32 col, Ptr<TreeNode> srcNode,
                                        bool &hasNull);
  /**
   * Resolve (virtTypeInfo, numResultCols) for a CTE op TreeNode.
   * Asserts the TreeNode is a CTE op (CteScan or CteLookup).
   */
  void cteVirtTypeInfo(Ptr<TreeNode> srcNode,
                        const Uint32 *&virtInfoOut,
                        Uint32 &numColsOut) const;
  Uint32 appendDataToSection(Uint32 &ptrI, Local_pattern_store &,
                             Local_pattern_store::ConstDataBufferIterator &,
                             Uint32 len, bool &hasNull);
  /**
   * parentLevelAdjust, nullNodes and nullOwnerParentPtrI are for the
   * NULL-extended row of an aggregation (sendJoinAggNullRow): the row
   * comes from parentLevelAdjust levels above the parent of the node that
   * owns the pattern, nullNodes are the nodes without a row, and
   * nullOwnerParentPtrI is that parent.
   */
  Uint32 appendFromParent(Uint32 &ptrI, Local_pattern_store &,
                          Local_pattern_store::ConstDataBufferIterator &,
                          Uint32 level, const RowPtr &, bool &hasNull,
                          bool addTableMeta = false,
                          Uint32 parentLevelAdjust = 0,
                          Uint64 nullNodes = 0,
                          Uint32 nullOwnerParentPtrI = RNIL);
  /**
   * Emit a NULL attribute entry.  When addTableMeta is true, prepend
   * the per-entry 2-word CteLinkedAttr typed-NULL header.  Real table
   * NULL linked columns keep their table id/schema in appendFromParent().
   * Synthetic NULL linked columns must never use a raw 0/0 prefix.
   */
  Uint32 emitNullAttrinfo(Uint32 &dst, Uint32 attrId,
                          bool &hasNull, bool addTableMeta);
  Uint32 emitNullFromParent(Uint32 &dst, Local_pattern_store &,
                             Local_pattern_store::ConstDataBufferIterator &,
                             bool &hasNull, bool addTableMeta);
  Uint32 expand(Uint32 &ptrI, Local_pattern_store &p, const RowPtr &r,
                bool &hasNull, bool addTableMeta = false,
                Uint32 parentLevelAdjust = 0,
                Uint64 nullNodes = 0,
                Uint32 nullOwnerParentPtrI = RNIL);
  Uint32 expand(Uint32 &ptrI, DABuffer &pattern, Uint32 len, DABuffer &param,
                Uint32 cnt, bool &hasNull);
  Uint32 expand(Local_pattern_store &dst, Ptr<TreeNode> treeNodePtr,
                DABuffer &pattern, Uint32 len, DABuffer &param, Uint32 cnt);
  Uint32 parseDA(Build_context &, Ptr<Request>, Ptr<TreeNode>, DABuffer &tree,
                 Uint32 treeBits, DABuffer &param, Uint32 paramBits);

  /**
   * Data node security: flag a tree-parse protocol violation on ctx so the
   * caller reports it after the early-ref epilogue (see execLQHKEYREQ /
   * execSCAN_FRAGREQ; the signal buffer is still needed for the REF here).
   * Returns errCode so each check site reads: err = flagMaliciousTreeNode(...);
   * break;  Call jam() at the site (preserved for per-site crash tracing).
   */
  Uint32 flagMaliciousTreeNode(Build_context &ctx, Uint32 violationType,
                               Uint32 errCode);
  Uint32 readPatternHeader(Build_context &ctx, DABuffer &tree, Uint32 &len,
                           Uint32 &cnt);
  Uint32 checkV1ScanParameters(Build_context &ctx, Uint32 param_len,
                               Uint32 nodeSize, Uint32 extra);

  Uint32 getResultRef(Ptr<Request> requestPtr);

  Uint32 checkTableError(Ptr<TreeNode> treeNodePtr) const;
  Uint32 getNodes(Signal *, BuildKeyReq &, Uint32 tableId);
#ifdef SPJ_TRACE_TIME
  Uint32 traceElapsedUs(Ptr<Request> requestPtr) const;
  void traceSend(Ptr<Request> requestPtr, Ptr<TreeNode> treeNodePtr);
  void traceConf(Ptr<Request> requestPtr, Ptr<TreeNode> treeNodePtr);
#endif

  void startNextNodes(Signal *, Ptr<Request>, Ptr<TreeNode>, const RowPtr &);

  void dumpScanFragHandle(const Ptr<ScanFragHandle> fragPtr) const;
  void dumpNodeCommon(const Ptr<TreeNode>) const;
  void dumpRequest(const char *reason, const Ptr<Request> requestPtr);

  /**
   * Lookup
   */
  static const OpInfo g_LookupOpInfo;
  Uint32 lookup_build(Build_context &, Ptr<Request>, const QueryNode *,
                      const QueryNodeParameters *);
  void lookup_start(Signal *, Ptr<Request>, Ptr<TreeNode>);
  void lookup_send(Signal *, Ptr<Request>, Ptr<TreeNode>);
  void lookup_countSignal(Signal *, Ptr<Request>, Ptr<TreeNode>, Uint32 cnt);
  void lookup_execLQHKEYREF(Signal *, Ptr<Request>, Ptr<TreeNode>);
  void lookup_execLQHKEYCONF(Signal *, Ptr<Request>, Ptr<TreeNode>);
  void lookup_stop_branch(Signal *, Ptr<Request>, Ptr<TreeNode>, Uint32 err);
  void lookup_parent_row(Signal *, Ptr<Request>, Ptr<TreeNode>, const RowPtr &);
  void lookup_abort(Signal *, Ptr<Request>, Ptr<TreeNode>);
  Uint32 lookup_execNODE_FAILREP(Signal *signal, Ptr<Request>, Ptr<TreeNode>,
                                 NdbNodeBitmask);

  void lookup_sendLeafCONF(Signal *, Ptr<Request>, Ptr<TreeNode>, Uint32 node);
  Uint32 sendJoinAggNullRow(Signal *, Ptr<Request>, Ptr<TreeNode>,
                            const RowPtr &,
                            Uint32 parentLevelAdjust = 0,
                            Uint64 nullNodes = 0);
  /**
   * RONDB-1124 (null_row_batch_plan.md): the NULL-extended rows that
   * handleAggLeafScanComplete() collects for one JOIN_AGG_NULL_ROW_REQ
   * of the batch form, as [length][row] entries in one section.
   * m_sectionI is RNIL while the batch is empty; m_signals counts the
   * batches sent so far.
   */
  struct NullRowBatch {
    Uint32 m_sectionI;
    Uint32 m_rows;
    Uint32 m_words;
    Uint32 m_signals;
    NullRowBatch() : m_sectionI(RNIL), m_rows(0), m_words(0), m_signals(0) {}
  };
  Uint32 buildJoinAggNullRow(Ptr<Request>, Ptr<TreeNode>, const RowPtr &,
                             Uint32 &sectionI, Uint32 parentLevelAdjust,
                             Uint64 nullNodes);
  Uint32 sendJoinAggNullRowReq(Signal *, Ptr<Request>, Ptr<TreeNode>,
                               Uint32 sectionI, Uint32 rowCount);
  Uint32 appendJoinAggNullRow(Signal *, Ptr<Request>, Ptr<TreeNode>,
                              const RowPtr &, NullRowBatch &);
  Uint32 flushJoinAggNullRows(Signal *, Ptr<Request>, Ptr<TreeNode>,
                              NullRowBatch &);
  void releaseJoinAggNullRows(NullRowBatch &);
  Uint32 propagateNullToAggLeaf(Signal *, Ptr<Request>, Ptr<TreeNode>,
                                const RowPtr &);
  Uint32 handleAggAncestorComplete(Signal *, Ptr<Request>, Ptr<TreeNode>);
  Uint32 handleScanAggAncestorComplete(Signal *, Ptr<Request>,
                                       Ptr<TreeNode>, ScanFragData &);
  Uint32 handleAggScanBatchComplete(Signal *, Ptr<Request>, Ptr<TreeNode>);
  Uint32 handleAggCteScanBatchComplete(Signal *, Ptr<Request>);
  Uint32 mergeAggMatchBitmask(Ptr<TreeNode>, ScanFragData &,
                               SegmentedSectionPtr &);
  Uint32 handleAggLeafScanComplete(Signal *, Ptr<Request>, Ptr<TreeNode>);
  Uint32 scanFrag_aggScanComplete(Signal *, Ptr<Request>, Ptr<TreeNode>);
  void lookup_cleanup(Ptr<Request>, Ptr<TreeNode>);

  // Log that the error insert fired at tree node 'treeNodePtr', and clear it
  void errorInsertFired(Ptr<TreeNode> treeNodePtr, const char *what)
      __attribute__((cold, noinline));
  bool fiDiGetNodesFails(Local_ScanFragHandle_list &list,
                         Ptr<ScanFragHandle> fragPtr, Uint32 fragCnt)
      __attribute__((cold, noinline));

  Uint32 handle_special_hash(Uint32 tableId, Uint32 dstHash[4],
                             const Uint32* src,
                             Uint32 srcLen,       // Len in #32bit words
                             const struct KeyDescriptor* desc,
                             bool use_new_hash_function);
  Uint32 handle_partition_hash(Uint32 dstHash[4],
                               const Uint32 *src,
                               Uint32 srcLen,
                               const struct KeyDescriptor *desc,
                               const Uint32 *keyPartLen,
                               bool use_new_hash_function);

  Uint32 computeHash(Signal*, BuildKeyReq&, Uint32 table, Uint32 keyInfoPtrI);
  Uint32 computePartitionHash(Signal*, BuildKeyReq&, Uint32 table, Uint32 keyInfoPtrI);
  Uint32 computeBasePartitionHash(Signal *, BuildKeyReq &, Uint32 table,
                                  Uint32 keyInfoPtrI);
  bool lookup_checkNode(const Ptr<Request> requestPtr, 
                        const Ptr<TreeNode> treeNodePtr);
  void lookup_dumpNode(const Ptr<Request> requestPtr,
                       const Ptr<TreeNode> treeNodePtr);

  /**
   * CTE Lookup — looks up rows in a materialized CTE hash table
   */
  static const OpInfo g_CteLookupOpInfo;
  Uint32 cte_lookup_build(Build_context &, Ptr<Request>, const QueryNode *,
                          const QueryNodeParameters *);
  void cte_lookup_start(Signal *, Ptr<Request>, Ptr<TreeNode>);
  void cte_lookup_countSignal(Signal *, Ptr<Request>, Ptr<TreeNode>, Uint32 cnt);
  void cte_lookup_countReplies(Ptr<Request>, Ptr<TreeNode>, Uint32 nodeId,
                               Uint32 cnt);
  void cte_lookup_checkComplete(Ptr<Request>, Ptr<TreeNode>);
  void cte_lookup_abort(Signal *, Ptr<Request>, Ptr<TreeNode>);
  Uint32 cte_lookup_execNODE_FAILREP(Signal *, Ptr<Request>, Ptr<TreeNode>,
                                     NdbNodeBitmask);
  void cte_lookup_parent_row(Signal *, Ptr<Request>, Ptr<TreeNode>, const RowPtr &);
  /* The owner hash of a CTE_LOOKUP key, as DBLQH hashes the CTE's
   * groups; false when a column entry runs past the key or a value of a
   * column with a collation has its length prefix past it. */
  bool cte_lookup_hash_key(const JoinAggInterpreter *, const char *,
                           Uint32, Uint32, Uint64 *);
  void cte_lookup_send(Signal *, Ptr<Request>, Ptr<TreeNode>,
                       const RowPtr &);
  /* The target joinAggStateKey of an aggregation-leaf CTE lookup on
   * owner node 'targetNodeId', RNIL for a node that is not a leaf. */
  Uint32 cte_lookup_join_agg_key(Ptr<Request>, Ptr<TreeNode>,
                                 Uint32 targetNodeId);
  /* Expand the parent linked columns of a row into a copy of the
   * node's AttrInfo (T_ATTRINFO_CONSTRUCTED); releases it on error. */
  Uint32 cte_lookup_expand_attrinfo(Ptr<Request>, Ptr<TreeNode>,
                                    const RowPtr &, Uint32 &attrInfoPtrI);
  /* Batched CTE lookups (cte_lookup_batch_plan.md) */
  Uint32 cte_lookup_batch_flags(Ptr<TreeNode>) const;
  void cte_lookup_plan_batching(Ptr<Request>);
  bool cte_lookup_cte_grouped(Ptr<Request>, Uint32 cteIdx);
  Uint32 cte_lookup_append(Signal *, Ptr<Request>, Ptr<TreeNode>,
                           const RowPtr &, Uint32 keyInfoPtrI,
                           Uint32 ownerNode, bool &appended);
  Uint32 cte_lookup_flush(Signal *, Ptr<Request>, Ptr<TreeNode>,
                          Uint32 ownerNode);
  Uint32 cte_lookup_flush_all(Signal *, Ptr<Request>, Ptr<TreeNode>);
  void cte_lookup_release_batch(Ptr<TreeNode>, Uint32 ownerNode);
  void cte_lookup_parent_batch_complete(Signal *, Ptr<Request>,
                                        Ptr<TreeNode>);
  /* Batched CTE lookups in the middle of an aggregation chain
   * (cte_lookup_batch_intermediate_plan.md): run the rows of a batch
   * reply (its CONF's rows section) through handleReceivedRow; a
   * malformed section aborts the request. */
  bool cte_lookup_batch_rows(Signal *, Ptr<Request>, Ptr<TreeNode>,
                             SectionHandle &handle, Uint32 senderRef);
  /* RONDB-1124: the rows of a reply over several signals. */
  bool cte_lookup_batch_runRows(Signal *, Ptr<Request>, Ptr<TreeNode>,
                                Uint32 rowsPtrI, Uint32 rowsDone, Uint32 pos,
                                Uint32 senderRef, bool first);
  void cte_lookup_batch_rowsDone(Signal *, Ptr<Request>, Ptr<TreeNode>);
  static bool cte_lookup_row_well_formed(LinearSectionPtr row);
  void execCTE_LOOKUP_CONF(Signal *);
  void execCTE_LOOKUP_REF(Signal *);
  void cte_lookup_cleanup(Ptr<Request>, Ptr<TreeNode>);
  bool cte_lookup_checkNode(const Ptr<Request>, const Ptr<TreeNode>);
  void cte_lookup_dumpNode(const Ptr<Request>, const Ptr<TreeNode>);

  /**
   * CTE Subtree — container for CTE materialization scan sub-tree
   */
  static const OpInfo g_CteSubtreeOpInfo;
  Uint32 cte_subtree_build(Build_context &, Ptr<Request>, const QueryNode *,
                           const QueryNodeParameters *);
  void cte_subtree_start(Signal *, Ptr<Request>, Ptr<TreeNode>);
  void cte_subtree_cleanup(Ptr<Request>, Ptr<TreeNode>);
  bool cte_subtree_checkNode(const Ptr<Request>, const Ptr<TreeNode>);
  void cte_subtree_dumpNode(const Ptr<Request>, const Ptr<TreeNode>);

  /**
   * CTE Scan — scan all groups from a materialized CTE hash table
   */
  static const OpInfo g_CteScanOpInfo;
  Uint32 cte_scan_build(Build_context &, Ptr<Request>, const QueryNode *,
                        const QueryNodeParameters *);
  void cte_scan_start(Signal *, Ptr<Request>, Ptr<TreeNode>);
  void cte_scan_countSignal(Signal *, Ptr<Request>, Ptr<TreeNode>, Uint32 cnt);
  /* true when this ends a batch of the scan: its completed bit is then
   * set (RONDB-1124, a scan below a CTE scan). */
  bool cte_scan_finishBatch(Signal *, Ptr<Request>, Ptr<TreeNode>,
                            CteScanData::NodeSlot &);
  bool cte_scan_checkComplete(Ptr<Request>, Ptr<TreeNode>);
  Uint32 cte_scan_execNODE_FAILREP(Signal *, Ptr<Request>, Ptr<TreeNode>,
                                  NdbNodeBitmask);
  void cte_scan_execSCAN_NEXTREQ(Signal *, Ptr<Request>, Ptr<TreeNode>);
  void execCTE_SCAN_CONF(Signal *);
  void execCTE_SCAN_REF(Signal *);
  void cte_scan_cleanup(Ptr<Request>, Ptr<TreeNode>);
  bool cte_scan_checkNode(const Ptr<Request>, const Ptr<TreeNode>);
  void cte_scan_dumpNode(const Ptr<Request>, const Ptr<TreeNode>);

  /* Build and send a CTE_SCAN_REQ to the DBLQH on sourceNodeId.
   * scanIterI == RNIL produces a first REQ (SignalLength = 10); any
   * other value produces a continuation (SignalLengthContinue = 11)
   * that echoes the scanIterI from a prior CTE_SCAN_CONF.  Duplicates
   * the AttrInfo section so the caller's copy is preserved for the
   * next batch.  Increments data.m_outstanding on success. */
  void cte_scan_sendReq(Signal *signal, Ptr<Request> requestPtr,
                        Ptr<TreeNode> treeNodePtr,
                        Uint32 sourceNodeId, Uint32 aggStateKey,
                        Uint32 ownerInstance, Uint32 joinAggStateKey,
                        Uint32 scanIterI);

  /* Round-trip close REQ: tells DBLQH to free the CteScanIterState
   * pool record for scanIterI and reply with an EndOfData CONF.
   * Bumps data.m_outstanding and requestPtr.m_outstanding so the
   * close CONF drains them via the normal execCTE_SCAN_CONF path. */
  void cte_scan_sendCloseReq(Signal *signal, Ptr<Request> requestPtr,
                             Ptr<TreeNode> treeNodePtr,
                             Uint32 sourceNodeId, Uint32 ownerInstance,
                             Uint32 scanIterI);

  /* Abort handler: tears down any CteScanIterState pool records held
   * by DBLQH for open slots (scanIterI != RNIL, !m_endOfData). */
  void cte_scan_abort(Signal *, Ptr<Request>, Ptr<TreeNode>);

  /* Shared congestion-resume helper: if any tree node is suspended
   * and m_outstanding has dropped to MildlyCongestedLimit or below,
   * resume one suspended node's deferred operations.  Caller passes
   * its own TreeNode so the helper can try that node's scanAncestor
   * first for cache friendliness. */
  void maybeResumeCongestedNodes(Signal *signal, Ptr<Request> requestPtr,
                                 Ptr<TreeNode> treeNodePtr);
  /* The congestion limits in use: HighlyCongestedLimit and
   * MildlyCongestedLimit, or a few signals under error insert 17549. */
  Uint32 highlyCongestedLimit() const;
  Uint32 mildlyCongestedLimit() const;

  CteScanData::NodeSlot *cte_scan_findNodeSlot(
      CteScanData &data, Uint32 sourceNodeId);

  /* The parts of a CTE this request reads, how many at once, and the
   * requests of one batch (RONDB-1124, comments at the definitions). */
  bool cteScanHoldsPart(const Request *, Uint32 part) const;
  Uint32 cte_scan_joinAggStateKey(const Request *, const TreeNode *,
                                  Uint32 nodeId) const;
  Uint32 cte_scan_partsAtOnce(const Request *, const TreeNode *) const;
  Uint32 cte_scan_sendBatch(Signal *, Ptr<Request>, Ptr<TreeNode>,
                            Uint32 cteIdx);
  Uint32 cteBodyParallelScansShare(const Request *, Uint32 share) const;

  /* Return the NodeSlot for sourceNodeId, allocating a new one if
   * none exists.  Returns nullptr if all slots are in use (should
   * never happen: ABS_MAX_NDB_NODES slots are available). */
  CteScanData::NodeSlot *cte_scan_findOrAddNodeSlot(
      CteScanData &data, Uint32 sourceNodeId);

  /**
   * CTE orchestration signals
   */
  void execCTE_START_MAIN_REQ(Signal *);
  void execCTE_PHASE_START_REQ(Signal *);
  /* RONDB-1120 P2b: parse the key/owner transport section (format:
   * CteStartMainReq::KeysSectionNum) into the request's key maps.
   * Releases the handle's sections. */
  void parseJoinAggKeySection(SectionHandle &handle, Ptr<Request>);
  /* RONDB-1124: the result of a scalar CTE for the filter of a CTE scan */
  bool parseCteScalarValuesSection(SectionHandle &handle, Ptr<Request>);
  Uint32 cte_scan_appendLinkedCte(Ptr<Request>, Ptr<TreeNode>);
  void sendCteScanDoneRep(Signal *, Ptr<Request>, const CteContext &);

  /**
   * ScanFrag
   */
  static const OpInfo g_ScanFragOpInfo;
  Uint32 scanFrag_build(Build_context &, Ptr<Request>, const QueryNode *,
                        const QueryNodeParameters *);
  Uint32 parseScanFrag(Build_context &, Ptr<Request>, Ptr<TreeNode>,
                       DABuffer tree, Uint32 treeBits, DABuffer param,
                       Uint32 paramBits);
  void scanFrag_start(Signal *, Ptr<Request>, Ptr<TreeNode>);
  void scanFrag_prepare(Signal *, Ptr<Request>, Ptr<TreeNode>);
  void scanFrag_countSignal(Signal *, Ptr<Request>, Ptr<TreeNode>, Uint32 cnt);
  void scanFrag_execSCAN_FRAGREF(Signal *, Ptr<Request>, Ptr<TreeNode>,
                                 Ptr<ScanFragHandle>);
  void scanFrag_execSCAN_FRAGCONF(Signal *, Ptr<Request>, Ptr<TreeNode>,
                                  Ptr<ScanFragHandle>);
  void scanFrag_parent_row(Signal *, Ptr<Request>, Ptr<TreeNode>,
                           const RowPtr &);
  Uint32 scanFrag_appendRange(Ptr<Request>, Ptr<TreeNode>,
                              Ptr<ScanFragHandle>, Uint32 keyPtrI,
                              const RowPtr &);
  Uint32 scanFrag_nullKeyParentRow(Signal *, Ptr<Request>, Ptr<TreeNode>,
                                   const RowPtr &);
  Uint32 cteRootShareInit(Ptr<Request>, const Signal *startSignal);
  bool cteRootShareHolds(const Request *, Uint32 fragId) const;
  void scanFrag_dropPruneKey(Ptr<Request>, Ptr<TreeNode>);
  void scanFrag_fixupBound(Uint32 ptrI, Uint32);
  void scanFrag_send(Signal *, Ptr<Request>, Ptr<TreeNode>);
  Uint32 scanFrag_send(Signal *signal, Ptr<Request> requestPtr,
                       Ptr<TreeNode> treeNodePtr, Uint32 noOfFrags,
                       Uint32 bs_bytes, Uint32 bs_rows, Uint32 &err);
  Uint32 scanFrag_send_NEXTREQ(Signal *signal, Ptr<Request> requestPtr,
                               Ptr<TreeNode> treeNodePtr, Uint32 noOfFrags,
                               Uint32 bs_bytes, Uint32 bs_rows);
  void scanFrag_batchComplete(Signal *signal);
  Uint32 scanFrag_findFrag(Local_ScanFragHandle_list &, Ptr<ScanFragHandle> &,
                           Uint32 fragId);
  void scanFrag_parent_batch_complete(Signal *, Ptr<Request>, Ptr<TreeNode>);
  void scanFrag_parent_batch_repeat(Signal *, Ptr<Request>, Ptr<TreeNode>);
  void scanFrag_execSCAN_NEXTREQ(Signal *, Ptr<Request>, Ptr<TreeNode>);
  void scanFrag_complete(Signal *, Ptr<Request>, Ptr<TreeNode>);
  void scanFrag_abort(Signal *, Ptr<Request>, Ptr<TreeNode>);
  Uint32 scanFrag_execNODE_FAILREP(Signal *signal, Ptr<Request>, Ptr<TreeNode>,
                                   NdbNodeBitmask);
  void scanFrag_parent_batch_cleanup(Ptr<Request>, Ptr<TreeNode>, bool);
  void scanFrag_cleanup(Ptr<Request>, Ptr<TreeNode>);

  void scanFrag_release_rangekeys(Ptr<Request>, Ptr<TreeNode>);

  Uint32 scanFrag_sendDihGetNodesReq(Signal *signal, Ptr<Request> requestPtr,
                                     Ptr<TreeNode> treeNodePtr);

  bool scanFrag_checkNode(const Ptr<Request> requestPtr,
                          const Ptr<TreeNode> treeNodePtr);

  void scanFrag_dumpNode(const Ptr<Request> requestPtr,
                         const Ptr<TreeNode> treeNodePtr);

  Uint32 scanFrag_getBatchSize(Ptr<TreeNode> treeNodePtr,
                               Uint32 &availableBatchBytes,
                               Uint32 &availableBatchRows);
  /* The correlation ids a scan's rows may take in one batch, 0 for no
   * limit (MaxCorrelationId, MaxLeafCorrelationId). */
  Uint32 scanFrag_corrIdLimit(Ptr<TreeNode> treeNodePtr) const;
  void scanFrag_printBatchStats(Ptr<Request> requestPtr,
                                Ptr<TreeNode> treeNodePtr);

  Uint32 scanFrag_parallelism(Ptr<Request> requestPtr,
                              Ptr<TreeNode> treeNodePtr, Uint32 batchRows);

  double estmMaxKeys(Ptr<Request> requestPtr, Ptr<TreeNode> treeNodePtr,
                     double fanout = 1.0);

  Uint32 check_own_location_domain(const Uint32 *nodes, Uint32 node_count);
  void send_close_scan(Signal *, Ptr<ScanFragHandle>, Ptr<Request>);
  /**
   * Page manager
   */
  bool allocPage(Ptr<RowPage> &);
  void releasePages(RowBuffer &rowBuffer);
  void releaseGlobal(Signal *);
  RowPage_list::Head m_free_page_list;
  RowPage_pool m_page_pool;

  Uint32 m_allocedPages;
  Uint32 m_maxUsedPages;
  Uint32 getUsedPages() const {
    ndbassert(m_allocedPages >= m_free_page_list.getCount());
    return m_allocedPages - m_free_page_list.getCount();
  }
  NdbStatistics m_usedPagesStat;

#ifdef ERROR_INSERT
  /* Random fault injection */
  bool appendToSection(Uint32 &firstSegmentIVal, const Uint32 *src, Uint32 len);
#endif

  Dbtc *c_tc;

  /**
   * RONDB-1124, set by DUMP (execDUMP_STATE_ORD):
   * c_batchStatsPrint: print the batch statistics of each scan when its
   *   request ends (DUMP 2651).
   * c_localBatchSize: choose the batch of a scan whose rows stay in the
   *   data node here, and not from what the NDB API sent (DUMP 2652).
   */
  bool c_batchStatsPrint;
  bool c_localBatchSize;

  /* Initialisation on first use */
  Uint32 m_round_robin_instance;

  Uint32 m_location_domain_id[ABS_MAX_NODES];
  Uint32 m_load_balancer_location;
  /**
   * Scratch buffers...
   */
  Uint32 m_buffer0[32*1024]; // 128k
  Uint32 m_buffer1[32*1024]; // 128k
public:
  static size_t getTableRecordSize()
  {
    return sizeof(struct TableRecord);
  }
};

#undef JAM_FILE_ID

#endif
