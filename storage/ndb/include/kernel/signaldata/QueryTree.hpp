/*
   Copyright (c) 2004, 2026, Oracle and/or its affiliates.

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

#ifndef NDB_QUERY_TREE_HPP
#define NDB_QUERY_TREE_HPP

#include <ndb_global.h>
#include <ndb_types.h>

#define JAM_FILE_ID 129

struct QueryNode  // Effectively used as a base class for QN_xxxNode
{
  Uint32 len;
  Uint32 requestInfo;
  Uint32 tableId;  // 16-bit
  Uint32 tableVersion;

  enum OpType {
    QN_LOOKUP = 0x1,
    QN_SCAN_FRAG_v1 = 0x2,   // deprecated
    QN_SCAN_INDEX_v1 = 0x3,  // deprecated
    QN_SCAN_FRAG = 0x4,      // Replaces both SCAN_*_v1's above
    QN_CTE_SUBTREE = 0x6,    // Container for CTE materialization sub-tree
    QN_CTE_LOOKUP = 0x7,     // Lookup into materialized CTE hash table
    QN_CTE_SCAN = 0x8,       // Scan all groups from materialized CTE hash table
    QN_END = 0
  };

  static Uint32 getOpType(Uint32 op_len) { return op_len & 0xFFFF; }
  static Uint32 getLength(Uint32 op_len) { return op_len >> 16; }

  static const QueryNode *nextQueryNode(const QueryNode *node) {
    const Uint32 len = QueryNode::getLength(node->len);
    return (const QueryNode *)((const Uint32 *)node + len);
  }

  static void setOpLen(Uint32 &d, Uint32 o, Uint32 l) { d = (l << 16) | o; }

  // If possible we should change the above static methods to non-static:
  // Uint32 getOpType() const { return len & 0xFFFF;}
  // Uint32 getLength() const { return len >> 16;}
  // void setOpLen(Uint32 o, Uint32 l) { len = (l << 16) | o;}
};

struct QueryNodeParameters  // Effectively used as a base class for
                            // QN_xxxParameters
{
  Uint32 len;
  Uint32 requestInfo;
  Uint32 resultData;  // Api connect ptr

  enum OpType {
    QN_LOOKUP = 0x1,
    QN_SCAN_FRAG_v1 = 0x2,   // deprecated
    QN_SCAN_INDEX_v1 = 0x3,  // deprecated
    QN_SCAN_FRAG = 0x4,      // Replaces both SCAN_*_v1's above
    QN_CTE_SUBTREE = 0x6,    // Container for CTE materialization sub-tree
    QN_CTE_LOOKUP = 0x7,     // Lookup into materialized CTE hash table
    QN_CTE_SCAN = 0x8,       // Scan all groups from materialized CTE hash table
    QN_END = 0
  };

  static Uint32 getOpType(Uint32 op_len) { return op_len & 0xFFFF; }
  static Uint32 getLength(Uint32 op_len) { return op_len >> 16; }

  static void setOpLen(Uint32 &d, Uint32 o, Uint32 l) { d = (l << 16) | o; }

  // If possible we should change the above static methods to non-static:
  // Uint32 getOpType() const { return len & 0xFFFF;}
  // Uint32 getLength() const { return len >> 16;}
  // void setOpLen(Uint32 o, Uint32 l) { len = (l << 16) | o;}
};

struct DABits {
  /**
   * List of requestInfo bits shared for QN_LookupNode,
   * QN_ScanFragNode & QN_ScanIndexNode
   */
  enum NodeInfoBits {
    NI_HAS_PARENT = 0x01,

    NI_KEY_LINKED = 0x02,  // Does keyinfo contain linked values
    NI_KEY_PARAMS = 0x04,  // Does keyinfo contain parameters
    NI_KEY_CONSTS = 0x08,  // Does keyinfo contain const values

    NI_LINKED_ATTR = 0x10,  // List of attributes to be used by children

    NI_ATTR_INTERPRET = 0x20,  // Is attr-info a interpreted program
    // NI_ATTR_PARAMS    = 0x40,  // Does attrinfo contain parameters
    NI_ATTR_LINKED = 0x80,  // Does attrinfo contain linked values

    /**
     * Iff this flag is set, then this operation has a child operation with a
     * linked value that refes to a disk column of this operation. For example
     * SELECT * FROM t1, t2 WHERE t1.disk_att = t2.primary_key;
     */
    NI_LINKED_DISK = 0x100,

    /**
     * If REPEAT_SCAN_RESULT is set, multiple star-joined (or bushy, or X)
     * scan results are handled by repeating the other scans result
     * when we advance to the next batch chunk for the current 'active'
     * result set.
     * This removes the requirement for the API client to being able
     * buffer an (possible huge) amount of scan result relating to
     * the same parent scan.
     */
    NI_REPEAT_SCAN_RESULT = 0x200,

    /**
     * If INNER_JOIN is set, we need only to return rows if there
     * is a (equality-) match on both tables.
     * For non-matches the parent tuple will eventually be removed from the
     * result set. This implies that other join-siblings of this parent
     * tuple also will effectively be eliminated. Thus, producing further
     * results having this tuple as a parent could be skipped.
     *
     * In Sql terms this is an INNER JOIN. Not setting an INNER_JOIN
     * is similar to 'LEFT OUTER JOIN' result being produced.
     */
    NI_INNER_JOIN = 0x400,

    /**
     * A FIRST_MATCH may return only a single matching row for each
     * key / range specified.
     */
    NI_FIRST_MATCH = 0x800,

    /**
     * A ANTI_JOIN return only the rows not having a match on the right side.
     * .. it is the inverse of NI_INNER_JOIN.
     * It also implies FIRST_MATCH like behaviour as we can conclude that
     * the row should not be returned as soon as a FIRST_MATCH has been found.
     */
    NI_ANTI_JOIN = 0x1000,

    /**
     * This request contains an aggregation operation.
     * When set, only the aggregate leaf node sends results to API.
     * Intermediate nodes pass data via linked attributes only.
     */
    NI_AGGREGATE = 0x2000,

    /**
     * This node is an aggregation leaf - it executes the aggregation
     * program (in DBLQH) and sends aggregated results to the API.
     * Must be set together with NI_AGGREGATE on one or more leaf nodes.
     * For multi-leaf star schema queries, multiple leaves share a single
     * aggregation state with combined accumulators.
     */
    NI_AGGREGATE_LEAF = 0x4000,

    NI_END = 0
  };

  /**
   * List of requestInfo bits shared for QN_LookupParameters,
   * QN_ScanFragParameters & QN_ScanIndexParameters
   */
  enum ParamInfoBits {
    PI_ATTR_LIST = 0x1,  // "user" projection list

    /**
     * These 2 must match their resp. QueryNode-definitions
     */
    // PI_ATTR_PARAMS = 0x2, // attr-info parameters (NI_ATTR_PARAMS)
    PI_KEY_PARAMS = 0x4,  // key-info parameters  (NI_KEY_PARAMS)

    /**
     * The parameter object contains a program that will be interpreted
     * before reading the attributes (i.e. a scan filter).
     * NOTE: Can/should not be used if QueryNode contains interpreted program
     */
    PI_ATTR_INTERPRET = 0x8,

    /**
     * Iff this flag is set, then the user projection for this operation
     * contains at least one disk column.
     */
    PI_DISK_ATTR = 0x10,

    /**
     * The parameter object contains an aggregation program.
     * This program is passed to DBLQH which executes the aggregation.
     * Only valid when NI_AGGREGATE_LEAF is set on the node.
     */
    PI_ATTR_AGGREGATE = 0x20,

    PI_END = 0
  };
};

/**
 * This node describes a pk-lookup
 */
struct QN_LookupNode  // Is a QueryNode subclass
{
  Uint32 len;
  Uint32 requestInfo;
  Uint32 tableId;  // 16-bit
  Uint32 tableVersion;
  static constexpr Uint32 NodeSize = 4;

  /**
   * See DABits::NodeInfoBits
   */
  Uint32 optional[1];

  enum LookupBits {
    /**
     * This is lookup on index table,
     */
    L_UNIQUE_INDEX = 0x10000,

    L_END = 0
  };

  // Uint32 getLength() const { return len >> 16;}
  // void setOpLen(Uint32 o, Uint32 l) { len = (l << 16) | o;}
};

/**
 * This struct describes parameters that are associated with
 *  a QN_LookupNode
 */
struct QN_LookupParameters  // Is a QueryNodeParameters subclass
{
  Uint32 len;
  Uint32 requestInfo;
  Uint32 resultData;  // Api connect ptr
  static constexpr Uint32 NodeSize = 3;

  /**
   * See DABits::ParamInfoBits
   */
  Uint32 optional[1];
};

/**
 * This node describes a table/index-fragment scan, Deprecated
 */
struct QN_ScanFragNode_v1  // Is a QueryNode subclass
{
  Uint32 len;
  Uint32 requestInfo;
  Uint32 tableId;  // 16-bit
  Uint32 tableVersion;
  static constexpr Uint32 NodeSize = 4;

  /**
   * See DABits::NodeInfoBits
   */
  Uint32 optional[1];
};

/**
 * This struct describes parameters that are associated with
 *  a QN_ScanFragNode. Deprecated, was used for QN_SCAN_FRAG_v1
 */
struct QN_ScanFragParameters_v1  // Is a QueryNodeParameters subclass
{
  Uint32 len;
  Uint32 requestInfo;
  Uint32 resultData;  // Api connect ptr
  static constexpr Uint32 NodeSize = 3;

  /**
   * See DABits::ParamInfoBits
   */
  Uint32 optional[1];
};

/**
 * This node describes a IndexScan, Deprecated
 */
struct QN_ScanIndexNode_v1 {
  Uint32 len;
  Uint32 requestInfo;
  Uint32 tableId;  // 16-bit
  Uint32 tableVersion;
  static constexpr Uint32 NodeSize = 4;

  enum ScanIndexBits {
    /**
     * If doing equality search that can be pruned
     *   a pattern that creates the key to hash with is stored before
     *   the DA optional part
     */
    SI_PRUNE_PATTERN = 0x10000,

    // Do pattern contain parameters
    SI_PRUNE_PARAMS = 0x20000,

    // Is prune pattern dependent on parent key (or only on parameters /
    // constants)
    SI_PRUNE_LINKED = 0x40000,

    // Should it be parallel scan (can also be set as in parameters)
    SI_PARALLEL = 0x80000,

    SI_END = 0
  };

  /**
   * See DABits::NodeInfoBits
   */
  Uint32 optional[1];
};

/**
 * This struct describes parameters that are associated with
 *  a QN_ScanIndexNode. Deprecated, was used with QN_SCAN_INDEX_v1
 */
struct QN_ScanIndexParameters_v1 {
  Uint32 len;
  Uint32 requestInfo;
  Uint32 batchSize;   // (bytes << 11) | (rows)
  Uint32 resultData;  // Api connect ptr
  static constexpr Uint32 NodeSize = 4;
  // Number of bits for representing row count in 'batchSize'.
  static constexpr Uint32 BatchRowBits = 11;

  enum ScanIndexParamBits {
    /**
     * Do arguments contain parameters for prune-pattern
     */
    SIP_PRUNE_PARAMS = 0x10000,

    /**
     * Should it scan index in parallel
     *   This is needed for "multi-cursor" semantics
     *   with (partial) ordering
     */
    SIP_PARALLEL = 0x20000,

    SIP_END = 0
  };

  /**
   * See DABits::ParamInfoBits
   */
  Uint32 optional[1];
};

/**
 * This node describes a Fragment scan (QN_SCAN_FRAG)
 */
struct QN_ScanFragNode  // Note: Same layout as old QN_ScanIndexNode_v1
{
  Uint32 len;
  Uint32 requestInfo;
  Uint32 tableId;  // 16-bit
  Uint32 tableVersion;
  static constexpr Uint32 NodeSize = 4;

  enum ScanFragBits  // Note: Same enum as old ScanIndexBits_v1
  {
    /**
     * If doing equality search that can be pruned
     *   a pattern that creates the key to hash with is stored before
     *   the DA optional part
     */
    SF_PRUNE_PATTERN = 0x10000,

    // Do pattern contain parameters
    SF_PRUNE_PARAMS = 0x20000,

    // Is prune pattern dependent on parent key (or only on parameters /
    // constants)
    SF_PRUNE_LINKED = 0x40000,

    // Should it be parallel scan (can also be set as in parameters)
    SF_PARALLEL = 0x80000,

    /**
     * Only with SF_PRUNE_PATTERN, on a table with partition hash fanout
     * (RONDB-1074): the prune pattern holds the base-key columns of the
     * primary key, and the scan covers the fanout fragments of the grouped
     * base hash instead of one fragment. Sent only to data nodes that
     * support it (ndbd_support_spj_fanout_prune()).
     */
    SF_PRUNE_INTERVAL = 0x100000,

    SF_END = 0
  };

  /**
   * See DABits::NodeInfoBits
   */
  Uint32 optional[1];
};

/**
 * This struct describes parameters that are associated with
 *  the new QN_ScanFragNode. (QN_SCAN_FRAG)
 */
struct QN_ScanFragParameters {
  Uint32 len;
  Uint32 requestInfo;
  Uint32 resultData;  // Api connect ptr
  Uint32 batch_size_rows;
  Uint32 batch_size_bytes;

  /**
   * The parallel fragment scans of this scan (was 'unused0').
   *
   * 0: not asked for. The scan starts all its fragments with SFP_PARALLEL
   * and is adaptive without it. This is what an API that does not know the
   * word sends, and a data node that does not know it scans that way.
   *
   * With ParallelScansAsked: the query may run a number of fragment scans
   * at once, counted over all its DBSPJ requests, and the request scans
   * its share of them at once on this scan, at least one. It holds for the
   * root scan too, SFP_PARALLEL or not: a request with more root fragments
   * than its share scans them a share at a time.
   *
   * The share of a request that DBTC started with a SCAN_FRAGREQ comes
   * from DBTC, which knows the requests of the query
   * (ScanFragReq::getParallelScansShare). A request that came as a key
   * lookup is the only one of its query, and its share is the whole
   * number: the low bits of this word, or with 0 there the data nodes' own
   * number (Dbtc::parallelScansBudget).
   */
  Uint32 parallelScans;
  Uint32 unused1;  // Future
  Uint32 maxRows;  // Per-fragment row limit (0 = unlimited)

  static constexpr Uint32 NodeSize = 8;

  static constexpr Uint32 ParallelScansAsked = 0x80000000;
  static constexpr Uint32 ParallelScansBudgetMask = 0xFFFF;

  static Uint32 makeParallelScans(Uint32 budget) {
    if (budget > ParallelScansBudgetMask) budget = ParallelScansBudgetMask;
    return ParallelScansAsked | budget;
  }
  static Uint32 getParallelScansBudget(Uint32 parallelScans) {
    return parallelScans & ParallelScansBudgetMask;
  }

  enum ScanFragParamBits {
    /**
     * Do arguments contain parameters for prune-pattern
     */
    SFP_PRUNE_PARAMS = 0x10000,

    /**
     * Should it scan fragments in parallel
     *   This is needed for "multi-cursor" semantics
     *   with (partial) ordering
     */
    SFP_PARALLEL = 0x20000,

    /**
     * Should it produce result rows strictly in
     *   the order defined by the ordered index being used.
     *   (Also require SFP_PARALLEL)
     */
    SFP_SORTED_ORDER = 0x40000,

    /**
     * Scan in descending index order.  Used for CTE materialization
     * scans where the descending flag cannot be passed via ScanTabReq
     * (which is root-only).  DBSPJ sets DescendingFlag on the
     * SCAN_FRAGREQ sent to DBLQH.
     */
    SFP_DESCENDING = 0x80000,

    /**
     * Dynamic first match (RONDB-1124, dynamic_first_match_plan.md): when
     * this scan is the leaf of an existence join (NOT EXISTS pushed with
     * an aggregation) whose keys go to every fragment, DBSPJ starts each
     * batch on one fragment and sends the other fragments only the keys
     * that fragment did not match. Ignored on any other scan. A data node
     * that does not know the bit ignores it and sends every key to every
     * fragment, so no version check is needed.
     * Set by NdbQueryOptions::setDynamicFirstMatch().
     */
    SFP_DYNAMIC_FIRST_MATCH = 0x100000,

    SFP_END = 0
  };

  /**
   * See DABits::ParamInfoBits
   */
  Uint32 optional[1];
};

/**
 * Container node wrapping an embedded CTE materialization sub-tree.
 * Contains standard QN_SCAN_FRAG / QN_LOOKUP nodes that form the CTE's
 * own scan+aggregate tree. Results are materialized into a hash table
 * keyed by GROUP BY columns. (Used by DBSPJ in Step 4+)
 */
struct QN_CteSubtreeNode  // Is a QueryNode subclass
{
  Uint32 len;           // (totalLength << 16) | QN_CTE_SUBTREE
  Uint32 requestInfo;   // RequestInfoBits flags
  Uint32 cteId;         // Unique CTE identifier (0-based index)
  Uint32 numNodes;      // Number of embedded standard nodes following
  static constexpr Uint32 NodeSize = 4;

  enum RequestInfoBits {
    CTE_SINGLE_ROW = 0x1, // Single-row CTE (cte_single_row_kernel_plan.md):
                          // the body materializes AT MOST one row, stored as
                          // a key-only group record (every projected column
                          // a GROUP BY column, zero aggregate slots).
                          // States on all nodes; redistribute owner is the
                          // constant DBTC node; CTE_LOOKUP probes compare a
                          // subset of the projected columns and MISS on an
                          // empty state.
    CTE_LIMIT = 0x2,      // ORDER BY / LIMIT CTE (cte_orderby_limit_plan.md):
                          // every group redistributes to the constant DBTC
                          // node, which selects the top-N under the ORDER BY
                          // spec (carried in the aggregation program trailer)
                          // and truncates before CTE_READY.  Probes route to
                          // the constant owner; dropped groups are misses.
    CTE_SINGLE_GROUP = 0x4, // Single-group CTE (cte_single_group_plan.md):
                          // every GROUP BY column is equality-bound to a
                          // constant in the body WHERE, so the body
                          // materializes AT MOST one group (with REAL
                          // aggregate slots, unlike CTE_SINGLE_ROW).
                          // Per-node partials ship to the constant DBTC-node
                          // owner (no group hashing); probes route to the
                          // constant owner; an empty state is a probe miss.
    CTE_EXPORT_SCALAR = 0x8 // RONDB-1124: a CTE without GROUP BY whose
                          // result the filter of a CTE scan reads as linked
                          // columns (QN_CteScanNode::LINKED_CTE_FLAG).  When
                          // the CTE is complete DBTC gets its result from
                          // the DBLQH owner on its own node and sends it to
                          // every DBSPJ worker with the READY signals
                          // (CteStartMainReq::ScalarValuesSectionNum).
  };

  Uint32 optional[1];   // Embedded QueryNode structures follow
};

/**
 * Parameters for QN_CteSubtreeNode (placeholder for future use).
 */
struct QN_CteSubtreeParameters  // Is a QueryNodeParameters subclass
{
  Uint32 len;
  Uint32 requestInfo;
  Uint32 resultData;  // Unused for CTE subtrees
  static constexpr Uint32 NodeSize = 3;

  Uint32 optional[1];
};

/**
 * Lookup node for querying a materialized CTE hash table.
 * Same layout as QN_LookupNode but uses cteId instead of tableId
 * and numResultCols instead of tableVersion.
 * The optional part follows the same format: parent list, key pattern.
 */
struct QN_CteLookupNode  // Is a QueryNode subclass
{
  Uint32 len;           // (length << 16) | QN_CTE_LOOKUP
  Uint32 requestInfo;   // DABits::NodeInfoBits flags
  Uint32 cteId;         // Which CTE to look up (matches CteSubtreeNode::cteId)
  Uint32 numResultCols; // Bits 0-15: number of result columns from the CTE.
                        // Bits 16-23: number of key column POSITIONS that
                        // follow the per-column virt-type block (single-row
                        // CTE subset keys, cte_single_row_kernel_plan.md):
                        // one word per key operand naming the projected
                        // column it binds, in key order.  0 = no positions
                        // present (grouped/scalar CTE lookups — unchanged
                        // wire image).
  static constexpr Uint32 NodeSize = 4;
  static constexpr Uint32 NUM_RESULT_COLS_MASK = 0xFFFF;
  static constexpr Uint32 KEY_POSITIONS_SHIFT = 16;
  static constexpr Uint32 KEY_POSITIONS_MASK = 0xFF;
  static constexpr Uint32 MaxKeyPositions = 16;

  Uint32 optional[1];   // [virt-type block][key positions]
                        // then parent list, key pattern (QN_LookupNode format)
};

/**
 * Parameters for QN_CteLookupNode.
 */
struct QN_CteLookupParameters  // Is a QueryNodeParameters subclass
{
  Uint32 len;
  Uint32 requestInfo;
  Uint32 resultData;  // Api connect ptr
  static constexpr Uint32 NodeSize = 3;

  Uint32 optional[1];
};

/**
 * Scan node for iterating all groups from a materialized CTE hash table.
 * Used when a CTE reads from an earlier CTE (CTE-to-CTE dependency).
 * Each group becomes a row with GROUP BY columns + aggregate results.
 * cteId references the source CTE whose hash table is scanned.
 */
struct QN_CteScanNode  // Is a QueryNode subclass
{
  Uint32 len;           // (length << 16) | QN_CTE_SCAN
  Uint32 requestInfo;   // DABits::NodeInfoBits flags
  Uint32 cteId;         // Which CTE's hash table to scan
  Uint32 numResultCols; // Bits 0-15: GROUP BY cols + aggregate result cols.
                        // Bit 31 (LINKED_CTE_FLAG, RONDB-1124): one word
                        // follows the per-column virt-type block, the id
                        // of a CTE without GROUP BY (defined with
                        // QN_CteSubtreeNode::CTE_EXPORT_SCALAR).  The
                        // scan's filter reads that CTE's P visible
                        // aggregates as linked columns 0 to P-1, and the
                        // scanned CTE's own columns follow at P.  Only the
                        // filter sees them: the rows the scan sends, and
                        // an aggregation it feeds, are as without the
                        // flag.  A node of a CTE body must have the CTE in
                        // that body's dependency mask.
  static constexpr Uint32 NodeSize = 4;
  static constexpr Uint32 NUM_RESULT_COLS_MASK = 0xFFFF;
  static constexpr Uint32 LINKED_CTE_FLAG = 0x80000000;

  Uint32 optional[1];   // [virt-type block][linked CTE id]
                        // then NI_LINKED_ATTR etc. (as for scan nodes)
};

/**
 * Parameters for QN_CteScanNode.
 */
struct QN_CteScanParameters  // Is a QueryNodeParameters subclass
{
  Uint32 len;
  Uint32 requestInfo;
  Uint32 resultData;      // Api connect ptr
  static constexpr Uint32 NodeSize = 3;

  Uint32 optional[1];
};

/**
 * This is the definition of a QueryTree
 */
struct QueryTree {
  Uint32 cnt_len;   // Length in words describing full tree + #nodes
  Uint32 nodes[1];  // The nodes

  static Uint32 getNodeCnt(Uint32 cnt_len) { return cnt_len & 0xFFFF; }
  static Uint32 getLength(Uint32 cnt_len) { return cnt_len >> 16; }
  static void setCntLen(Uint32 &d, Uint32 c, Uint32 l) { d = (l << 16) | c; }
};

/**
 * This is description of *one* entry in a QueryPattern
 *   (used by various QueryNodes)
 */
struct QueryPattern {
  Uint32 m_info;
  enum {
    P_DATA = 0x1,          // Raw data of len-words (constants)
    P_COL = 0x2,           // Get column value from RowRef
    P_UNQ_PK = 0x3,        // NDB$PK column from a unique index
    P_PARAM = 0x4,         // User specified parameter value
    P_PARENT = 0x5,        // Move up in tree
    P_PARAM_HEADER = 0x6,  // User specified param val including AttributeHeader
    P_ATTRINFO = 0x7,      // Get column including header from RowRef
    P_END = 0
  };

  static Uint32 getType(const Uint32 info) { return info >> 16; }

  /**
   * If type == DATA, get len here
   */
  static Uint32 getLength(Uint32 info) { return info & 0xFFFF; }
  static Uint32 data(Uint32 length) {
    assert(length <= 0xFFFF);
    return (P_DATA << 16) | length;
  }

  /**
   * If type == COL, get col-no here (index in row)
   */
  static Uint32 getColNo(Uint32 info) { return info & 0xFFFF; }
  static Uint32 col(Uint32 no) { return (P_COL << 16) | no; }

  /**
   * If type == P_UNQ_PK, get PK value from composite NDB$PK col.
   */
  static Uint32 colPk(Uint32 no) { return (P_UNQ_PK << 16) | no; }

  /**
   * If type == PARAM, get param-no here (index in param list)
   */
  static Uint32 getParamNo(Uint32 info) { return info & 0xFFFF; }
  static Uint32 param(Uint32 no) { return (P_PARAM << 16) | no; }

  static Uint32 paramHeader(Uint32 no) { return (P_PARAM_HEADER << 16) | no; }

  /**
   * get col including header
   */
  static Uint32 attrInfo(Uint32 no) { return (P_ATTRINFO << 16) | no; }

  /**
   * Move to grand-parent no
   * (0 == immediate parent)
   */
  static Uint32 parent(Uint32 no) { return (P_PARENT << 16) | no; }
};

#undef JAM_FILE_ID

#endif
