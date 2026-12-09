/*
   Copyright (c) 2011, 2026, Oracle and/or its affiliates.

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
   Foundation, Inc., 51 Franklin St, Fifth Floor, Boston, MA 02110-1301  USA */

#ifndef NdbQueryBuilder_H
#define NdbQueryBuilder_H

#include <ndb_types.h>
#include <stdlib.h>

#include "storage/ndb/include/ndbapi/NdbDictionary.hpp"

// this file is currently not located in include/ndbapi
// skip includes...and require them to be included first
// BUH!

class Ndb;
class NdbAggregator;
class NdbQueryDef;
class NdbQueryDefImpl;
class NdbQueryBuilderImpl;
class NdbQueryOptionsImpl;
class NdbQueryOperandImpl;
class NdbQueryOperationDefImpl;

/**
 * This is the API interface for building a (composite) query definition,
 * possibly existing of multiple operations linked together (aka 'joined')
 *
 * A query mainly consist of two types of objects:
 *  - NdbQueryOperationDef defines a lookup, or scan on a single table.
 *  - NdbQueryOperand defines a single value which may be used to
 *    define a key, filter or bound on a NdbQueryOperationDef.
 *
 * Construction of these objects are through the NdbQueryBuilder factory.
 * To enforce this restriction, c'tor, d'tor operator
 * for the NdbQuery objects has been declared 'private'.
 * NdbQuery objects should not be copied - Copy constructor and assignment
 * operand has been private declared to enforce this restriction.
 *
 */

/**
 * NdbQueryOperand, a construct for specifying values which are used
 * to specify lookup keys, bounds or filters in the query tree.
 */
class NdbQueryOperand  // A base class specifying a single value
{
 public:
  // Column which this operand relates to
  const NdbDictionary::Column *getColumn() const;
  NdbQueryOperandImpl &getImpl() const;

 protected:
  // Enforce object creation through NdbQueryBuilder factory
  explicit NdbQueryOperand(NdbQueryOperandImpl &impl);
  ~NdbQueryOperand();

 private:
  // Copying disallowed:
  NdbQueryOperand(const NdbQueryOperand &other);
  NdbQueryOperand &operator=(const NdbQueryOperand &other);

  NdbQueryOperandImpl &m_impl;
};

// A NdbQueryOperand is either of these:
class NdbConstOperand : public NdbQueryOperand {
 private:
  friend class NdbConstOperandImpl;
  explicit NdbConstOperand(NdbQueryOperandImpl &impl);
  ~NdbConstOperand();
};

class NdbLinkedOperand : public NdbQueryOperand {
 private:
  friend class NdbLinkedOperandImpl;
  explicit NdbLinkedOperand(NdbQueryOperandImpl &impl);
  ~NdbLinkedOperand();
};

class NdbParamOperand : public NdbQueryOperand {
 public:
  const char *getName() const;
  Uint32 getEnum() const;

 private:
  friend class NdbParamOperandImpl;
  explicit NdbParamOperand(NdbQueryOperandImpl &impl);
  ~NdbParamOperand();
};

/**
 *  NdbQueryOptions used to pass options when building a NdbQueryOperationDef.
 *
 *  It will normally be constructed on the stack, the required options specified
 *  with the set'ers methods, and then supplied as an argument when creating the
 *  NdbQueryOperationDef.
 */
class NdbQueryOptions {
 public:
  /**
   * Different match criteria may be specified for an operation.
   * These controls when rows are considered equal, and a result row
   * is produced (or accepted).
   *
   * These are hints only.
   * The implementation is allowed to take a conservative approach
   * and produce more rows than specified by the MatchType.
   * However, no more rows than specified by 'MatchAll' should be produced.
   * As additional rows should be expected, the receiver should be prepared to
   * filter away unwanted rows if another MatchType than 'MatchAll' was
   * specified.
   */
  enum MatchType {
    // DEFAULT: Output all matches, including duplicates.
    // Append a single NULL-extended row for non-matching children.
    MatchAll = 0x00,

    // Output all matches, including duplicates.
    // Parents without any matches are discarded.
    MatchNonNull = 0x01,

    // Output only parent rows without any child matches. (Antijoin)
    // Append only the single NULL-extended row for the non_matching child
    MatchNullOnly = 0x02,

    // Output a single row when >=1 child matches.
    // One of the matching child row is included in the output.
    MatchFirst = 0x04,

    Default = MatchAll
  };

  /** Ordering of scan results when scanning ordered indexes.*/
  enum ScanOrdering {
    /** Undefined (not yet set). */
    ScanOrdering_void,
    /** Results will not be ordered.*/
    ScanOrdering_unordered,
    ScanOrdering_ascending,
    ScanOrdering_descending
  };

  explicit NdbQueryOptions();
  ~NdbQueryOptions();

  /** Define result ordering. Alternatively, ordering may be set when the
   * query definition has been instantiated, using
   * NdbQueryOperation::setOrdering().
   * @param ordering The desired ordering of results.
   */
  int setOrdering(ScanOrdering ordering);

  /** Define how NULL values and duplicates should be handled when equal tuples
   * are matched.
   */
  int setMatchType(MatchType matchType);

  /**
   * Define an (additional) parent dependency on the specified parent operation.
   * If linkedValues are also defined for the operation which setParent()
   * applies to, all implicit parents specified as part of the 'linkedValues'
   * should be grandparents of 'parent'.
   */
  int setParent(const class NdbQueryOperationDef *parent);

  /**
   * Set the 'first_inner' operation of the join_nest this operation is a
   * member of. All tables in the same join nest has an implicit inner join
   * dependency between them, even if there are no such dependencies
   * specified by the linkedValues.
   *
   * Specifying a 'FirstInnerJoin' is only required when the firstInner
   * is not an ancestor Op. of this Op in the tree of QueryOperations.
   * That is if firstInner and this Op are in separate branches of the
   * QueryTree -> This Op has no linkedValue dependencies on other Ops
   * in the nest starting with firstInner.
   */
  int setFirstInnerJoin(const class NdbQueryOperationDef *firstInner);

  /**
   * Specifies the nesting of the join nest:
   * By default the parent of the 'firstInner' will be our upper nest.
   * However, there might be nest constructs like 't1 lj (t2 lj (t3))',
   * where t3 has a join dependency directly on t1 (Which becomes the parent).
   * Thus the query tree will have t3 as direct child of t1, which 'hides'
   * the nest dependency on t2. In such cases t3 will need to
   * t3.setUpperJoin(t1).
   */
  int setUpperJoin(const class NdbQueryOperationDef *firstUpper);

  /**
   * Set the NdbInterpretedCode needed for defining a conditional filter
   * (aka: predicate) for this operation. Might be used both on scan
   * and lookup operations.
   *
   * Typically, one would create NdbScanFilter and NdbInterpretedCode objects
   * on the stack, e.g.:
   *   NdbInterpretedCode code(table);
   *   NdbScanFilter filter(code);
   *   filter.begin();
   *   filter.ge(0, 5U); // Check if column 1 is greater of equal to 5.
   *   filter.end();
   *   queryOp->setInterpretedCode(code);
   *
   * @param code The interpreted code. This object is copied internally,
   * meaning that 'code' may be destroyed as soon as this method returns.
   * @return 0 if ok, -1 in case of error (call getNdbError() for details.)
   */
  int setInterpretedCode(const class NdbInterpretedCode &code);

  /**
   * Attach an aggregation program to this operation, making it the
   * "aggregate leaf" of a pushed join query. Only one operation in the
   * query may have aggregation, and it must not be the root.
   *
   * The NdbAggregator must be Finalize()'d before calling this method.
   * The program buffer is deep-copied internally, so the NdbAggregator
   * may be destroyed after this call returns.
   *
   * @param agg A finalized NdbAggregator defining the aggregation program.
   * @return 0 if ok, -1 in case of error.
   */
  int setAggregation(const NdbAggregator &agg);

  /**
   * Request that a linked column from a parent operation be included in
   * the SPJ projection. Required when the aggregation program references
   * parent columns (e.g., GROUP BY on a parent column).
   *
   * @param operand A linked operand from NdbQueryBuilder::linkedValue().
   * @return 0 if ok, -1 in case of error.
   */
  int addLinkedProjection(const NdbLinkedOperand *operand);

  /**
   * Set a per-fragment row limit for this scan operation.
   * When maxRows > 0 and the scan has delivered that many rows from a
   * fragment, DBSPJ closes the fragment scan early instead of requesting
   * more rows. This enables the MIN/MAX index optimization: an ordered
   * index scan (descending for MAX, ascending for MIN) only needs 1 row
   * per fragment.
   *
   * @param maxRows Maximum rows per fragment (0 = unlimited, the default).
   * @return 0 if ok, -1 in case of error.
   */
  int setMaxRows(Uint32 maxRows);

  /**
   * Hint: bundle this many root fragments into each SPJ worker
   * (SCAN_FRAGREQ) for an aggregate pushed query. Fewer workers means
   * fewer DBSPJ requests and API receivers, reducing the per-fragment
   * fixed cost of pushed aggregation; the fragments of a bundle are
   * still scanned by their owning LDM threads.
   *
   * Only meaningful on the root scan operation of an aggregate query;
   * silently ignored for non-aggregate queries, lookups, ordered or
   * pruned scans. The value is rounded down to a power of two, capped
   * at 8, and clamped at execute time to a divisor of the number of
   * fragments per data node. Forced to 1 when any data node runs a
   * version without ndbd_support_joinagg_frags_per_worker().
   *
   * A query that also asks for parallel scans (setParallelScans) may
   * have more: up to all the root's fragments in one worker, clamped to
   * a divisor of their number. A worker with more fragments than one
   * data node holds makes one DBSPJ request for fragments of several
   * nodes, so the DBSPJ work of the query runs on fewer data nodes, on
   * one with all fragments in one worker: the node of the transaction
   * coordinator when it holds one of the fragments. The fragments are
   * still scanned on the nodes that hold them. The number is a lower
   * bound: with fewer parallel scans allowed than workers, the workers
   * get more fragments each.
   *
   * @param frags Fragments per worker (0 = unset, meaning 1).
   * @return 0 if ok, -1 in case of error.
   */
  int setFragsPerWorker(Uint32 frags);

  /**
   * Give the query a number of fragment scans it may run at once, counted
   * over all its DBSPJ requests.  Give every scan operation of a query
   * the same number: it is the query's.
   *
   * DBTC decides how many DBSPJ requests the query gets: no more than the
   * number, and no more than the API prepared (for an aggregate query one
   * per root fragment, or fewer with setFragsPerWorker()).  Root
   * fragments are put together in fewer requests until that holds.  Each
   * request then scans number / requests fragments at once, at least
   * one, on the root operation and on every scan operation after it.
   * Only one scan operation of a request runs at a time, so each of them
   * takes the same share.  A root that needs few requests (one fragment
   * after pruning, or a key lookup) leaves the whole number to the scan
   * operations after it.
   *
   * On a scan operation with a parent (a joined table that is scanned)
   * this replaces the 'adaptive' scan: each request starting with as many
   * fragments as it has root fragments and then following its estimate
   * of the rows a batch can take, which keeps a scan whose rows go on to
   * another operation at one fragment at a time.  On the root operation
   * a request scans its root fragments a share at a time instead of all
   * at once.
   *
   * The number is a limit: a scan pruned to a partition hash fanout
   * interval reads the interval a share at a time when the share is
   * smaller than the fanout.  Key lookups are not counted.  The requests
   * are not reduced for a sorted root scan, for a query that scans a CTE,
   * and for a query that does not aggregate (it has one request per data
   * node); a request holds root fragments of one data node, so a query
   * runs at least one fragment scan per data node.
   *
   * Data nodes that do not know the option ignore it: they start all
   * root fragments of a request and scan the others adaptively.
   *
   * @param scans Fragment scans the query may run at once, at most 65535.
   *              0 leaves the number to the data nodes: two per CPU of a
   *              data node times the data nodes.
   * @return 0 if ok, -1 in case of error.
   */
  int setParallelScans(Uint32 scans);

  /**
   * Dynamic first match (RONDB-1124, dynamic_first_match_plan.md) on a
   * scan operation that is the leaf of an existence join: the anti-join
   * (setMatchType(MatchNullOnly)) of an aggregation, NOT EXISTS.  When
   * the inner table is not partitioned by the join key, every key goes to
   * every fragment.  With this option DBSPJ sends each batch of keys to
   * one fragment first and to the other fragments only the keys that
   * fragment did not match: fewer index probes, one more round per batch.
   *
   * It has no effect on any other operation, and data nodes that do not
   * know it ignore it.  Off by default.
   *
   * @param enable true to ask for it.
   * @return 0 if ok, -1 in case of error.
   */
  int setDynamicFirstMatch(bool enable);

  /**
   * Declare which projected columns of a SINGLE-ROW CTE the key
   * operands of a lookupCte() bind (cte_single_row_kernel_plan.md).
   * positions[i] is the 0-based projected-column position bound by
   * keys[i]; any subset of the columns may be bound, including NONE
   * (count == 0, keys = {nullptr}) for a pure existence probe (the
   * comma-cross-join consumer).  With this option set, lookupCte()
   * validates exactly `count` key operands and binds them to the
   * named columns instead of the virtual table's primary-key columns.
   *
   * Only meaningful against a CTE defined with
   * QN_CteSubtreeNode::CTE_SINGLE_ROW; the kernel compares each bound
   * column against the materialized row (NULL on either side is a
   * mismatch) and treats an empty CTE as a lookup MISS.
   *
   * @param positions Projected-column position per key operand.
   * @param count     Number of key operands
   *                  (0..QN_CteLookupNode::MaxKeyPositions).
   * @return 0 if ok, -1 in case of error.
   */
  int setCteKeyColumns(const Uint32 positions[], Uint32 count);

  /**
   * Let the filter of a scanCte() read the result of another CTE, one
   * without GROUP BY (RONDB-1124): "WHERE v > (SELECT SUM(v) FROM cte)"
   * with the subquery as a CTE of its own.
   *
   * The interpreted program of the scanCte (setInterpretedCode) then sees
   * the P visible aggregates of CTE `cteId` as linked columns 0 to P-1,
   * in the order of its aggregation program, and the columns of the
   * scanned CTE after them, from linked column P.  An aggregate over no
   * rows is NULL (a COUNT is 0).  Only the filter changes: the rows that
   * the scan returns, its linked values and an aggregation that it feeds
   * are those of the scanned CTE alone.
   *
   * CTE `cteId` must be defined (defineCte) with no GROUP BY columns and
   * with QN_CteSubtreeNode::CTE_EXPORT_SCALAR in its flags: checked when
   * the query is prepared for execution (error 4579), as is the version
   * of the data nodes (error 4578).  It must not be the scanned CTE (the
   * data nodes refuse the query, error 20004).  A scanCte in the body of
   * a CTE must have `cteId` in that CTE's dependency mask; this is not
   * checked, and a scan that starts before CTE `cteId` is complete fails
   * the query (error 20024).
   *
   * @param cteId The CTE without GROUP BY whose result the filter reads.
   * @return 0 if ok, else an error code.
   */
  int setCteScanLinkedCte(Uint32 cteId);

  int setParameters(const NdbQueryOperand *const parameters[]);

  const NdbQueryOptionsImpl &getImpl() const;

 private:
  // Copying disallowed:
  NdbQueryOptions(const NdbQueryOptions &other);
  NdbQueryOptions &operator=(const NdbQueryOptions &other);

  NdbQueryOptionsImpl *m_pimpl;

};  // class NdbQueryOptions

/**
 * NdbQueryOperationDef defines an operation on a single NDB table
 */
class NdbQueryOperationDef  // Base class for all operation definitions
{
 public:
  /**
   * Different access / query operation types
   */
  enum Type {
    PrimaryKeyAccess,   ///< Read using pk
    UniqueIndexAccess,  ///< Read using unique index
    TableScan,          ///< Full table scan
    OrderedIndexScan,   ///< Ordered index scan, optionally w/ bounds
    CteLookup,          ///< Lookup into materialized CTE hash table
    CteScan,            ///< Scan all groups from materialized CTE hash table
    CteSubtree          ///< Container for CTE materialization sub-tree
  };

  static const char *getTypeName(Type type);

  /**
   * Get the ordinal position of this operation within the QueryDef.
   */
  Uint32 getOpNo() const;

  Uint32 getNoOfParentOperations() const;
  const NdbQueryOperationDef *getParentOperation(Uint32 i) const;

  Uint32 getNoOfChildOperations() const;
  const NdbQueryOperationDef *getChildOperation(Uint32 i) const;

  Type getType() const;

  /**
   * Get table object for this operation
   */
  const NdbDictionary::Table *getTable() const;

  /**
   * Get index object for this operation if relevant,
   * return NULL else.
   */
  const NdbDictionary::Index *getIndex() const;

  NdbQueryOperationDefImpl &getImpl() const;

 protected:
  // Enforce object creation through NdbQueryBuilder factory
  friend class NdbQueryCteSubtreeOperationDefImpl;  // CTE subtree container
  explicit NdbQueryOperationDef(NdbQueryOperationDefImpl &impl);
  ~NdbQueryOperationDef();

 private:
  // Copying disallowed:
  NdbQueryOperationDef(const NdbQueryOperationDef &other);
  NdbQueryOperationDef &operator=(const NdbQueryOperationDef &other);

  NdbQueryOperationDefImpl &m_impl;
};  // class NdbQueryOperationDef

class NdbQueryLookupOperationDef : public NdbQueryOperationDef {
 public:
 protected:
  // Protected to allow subclassing (e.g., NdbQueryCteLookupOperationDef)
  explicit NdbQueryLookupOperationDef(NdbQueryOperationDefImpl &impl);
  ~NdbQueryLookupOperationDef();
 private:
  friend class NdbQueryLookupOperationDefImpl;
};  // class NdbQueryLookupOperationDef

class NdbQueryScanOperationDef
    : public NdbQueryOperationDef  // Base class for scans
{
 protected:
  // Enforce object creation through NdbQueryBuilder factory.
  // Protected (not private) so NdbQueryCteScanOperationDef can subclass.
  explicit NdbQueryScanOperationDef(NdbQueryOperationDefImpl &impl);
  ~NdbQueryScanOperationDef();
};  // class NdbQueryScanOperationDef

class NdbQueryTableScanOperationDef : public NdbQueryScanOperationDef {
 private:
  // Enforce object creation through NdbQueryBuilder factory
  friend class NdbQueryTableScanOperationDefImpl;
  explicit NdbQueryTableScanOperationDef(NdbQueryOperationDefImpl &impl);
  ~NdbQueryTableScanOperationDef();
};  // class NdbQueryTableScanOperationDef

class NdbQueryIndexScanOperationDef : public NdbQueryScanOperationDef {
 public:
 private:
  // Enforce object creation through NdbQueryBuilder factory
  friend class NdbQueryIndexScanOperationDefImpl;
  explicit NdbQueryIndexScanOperationDef(NdbQueryOperationDefImpl &impl);
  ~NdbQueryIndexScanOperationDef();
};  // class NdbQueryIndexScanOperationDef

class NdbQueryCteLookupOperationDef : public NdbQueryLookupOperationDef {
 private:
  // Enforce object creation through NdbQueryBuilder factory
  friend class NdbQueryCteLookupOperationDefImpl;
  explicit NdbQueryCteLookupOperationDef(NdbQueryOperationDefImpl &impl)
      : NdbQueryLookupOperationDef(impl) {}
  ~NdbQueryCteLookupOperationDef() {}
};  // class NdbQueryCteLookupOperationDef

class NdbQueryCteScanOperationDef : public NdbQueryScanOperationDef {
 private:
  // Enforce object creation through NdbQueryBuilder factory
  friend class NdbQueryCteScanOperationDefImpl;
  explicit NdbQueryCteScanOperationDef(NdbQueryOperationDefImpl &impl)
      : NdbQueryScanOperationDef(impl) {}
  ~NdbQueryCteScanOperationDef() {}
};  // class NdbQueryCteScanOperationDef

/**
 * class NdbQueryIndexBound is an argument container for defining
 * a NdbQueryIndexScanOperationDef.
 * The contents of this object is copied into the
 * NdbQueryIndexScanOperationDef and does not have to be
 * persistent after the NdbQueryBuilder::scanIndex() call
 */
class NdbQueryIndexBound {
 public:
  // C'tor for an equal bound:
  NdbQueryIndexBound(const NdbQueryOperand *const *eqKey)
      : m_low(eqKey),
        m_lowInclusive(true),
        m_high(eqKey),
        m_highInclusive(true) {}

  // C'tor for a normal range including low & high limit:
  NdbQueryIndexBound(const NdbQueryOperand *const *low,
                     const NdbQueryOperand *const *high)
      : m_low(low), m_lowInclusive(true), m_high(high), m_highInclusive(true) {}

  // Complete C'tor where limits might be excluded:
  NdbQueryIndexBound(const NdbQueryOperand *const *low, bool lowIncl,
                     const NdbQueryOperand *const *high, bool highIncl)
      : m_low(low),
        m_lowInclusive(lowIncl),
        m_high(high),
        m_highInclusive(highIncl) {}

 private:
  friend class NdbQueryBuilder;
  friend class NdbQueryIndexScanOperationDefImpl;
  const NdbQueryOperand *const
      *m_low;  // 'Pointer to array of pointers', NULL terminated
  const bool m_lowInclusive;
  const NdbQueryOperand *const
      *m_high;  // 'Pointer to array of pointers', NULL terminated
  const bool m_highInclusive;
};

/**
 *
 * The Query builder constructs a NdbQueryDef which is a collection of
 * (possibly linked) NdbQueryOperationDefs
 * Each NdbQueryOperationDef may use NdbQueryOperands to specify keys and
 bounds.
 *
 * LIFETIME:
 * - All NdbQueryOperand and NdbQueryOperationDef objects created in the
 *   context of a NdbQueryBuilder has a lifetime restricted by:
 *    1. The NdbQueryDef created by the ::prepare() method.
 *    2. The NdbQueryBuilder *if* the builder is destructed before the
 *       query was prepared.

 *   A single NdbQueryOperand or NdbQueryOperationDef object may be
 *   used/referrer multiple times during the build process whenever
 *   we need a reference to the same value/node during the
 *   build phase.
 *
 * - The NdbQueryDef produced by the ::prepare() method has a lifetime
 *   until it is explicit released by NdbQueryDef::release()
 *
 */
class NdbQueryBuilder {
  friend class NdbQueryBuilderImpl;

 private:
  // Constructor is private, since application should use 'create()'.
  explicit NdbQueryBuilder(NdbQueryBuilderImpl &impl);
  // Destructor is private, since application should use 'destroy()'
  ~NdbQueryBuilder();

  // No copying of NdbQueryBuilder objects.
  NdbQueryBuilder(const NdbQueryBuilder &);
  NdbQueryBuilder &operator=(const NdbQueryBuilder &);

 public:
  /**
   * Allocate an instance.
   * @return New instance, or NULL if allocation failed.
   */
  static NdbQueryBuilder *create();

  /**
   * Release this object and any resources held by it.
   */
  void destroy();

  static bool outerJoinedScanSupported(const Ndb *ndb);

  /**
   * Complete building a queryTree from 'this' NdbQueryBuilder
   */
  const NdbQueryDef *prepare(const Ndb *ndb);

  /**
   * Compatible older version of prepare(); not recommended
   */
  const NdbQueryDef *prepare();

  // NdbQueryOperand builders:
  //
  // ::constValue constructors variants, consider to added/removed variants
  // Typechecking is provided  and will reject constValues/() which is
  // incompatible with the type of the column it is used against.
  // Some very basic typeconversion is available to match destination column
  // with different numeric precision and spacepad character strings to defined
  // length.
  NdbConstOperand *constValue(Int32 value);
  NdbConstOperand *constValue(Uint32 value);
  NdbConstOperand *constValue(Int64 value);
  NdbConstOperand *constValue(Uint64 value);
  NdbConstOperand *constValue(double value);
  NdbConstOperand *constValue(
      const char *value);  // Null terminated char/varchar C-type string

  // Raw constValue data with specified length - No typeconversion performed to
  // match destination format. Fixed sized datatypes requires 'len' to exactly
  // match the destination column. Fixed sized character values should be
  // spacepadded to required length. Variable sized datatypes requires 'len <=
  // max(len)'.
  NdbConstOperand *constValue(const void *value, Uint32 len);

  // ::paramValue() is a placeholder for a parameter value to be specified when
  // a query instance is created for execution.
  NdbParamOperand *paramValue(const char *name = nullptr);  // Parameterized

  // ::linkedValue() defines a value available from execution of a previously
  // defined NdbQueryOperationDef. This NdbQueryOperationDef will become the
  // 'parent' of the NdbQueryOperationDef which uses this linkedValue() in any
  // expression.
  NdbLinkedOperand *linkedValue(const NdbQueryOperationDef *,
                                const char *attr);  // Linked value

  // NdbQueryOperationDef builders:
  //
  // Common (optional) arguments:
  //
  //    - 'ident' may be used to identify each NdbQueryOperationDef with a name.
  //       This may later be used to find the corresponding NdbQueryOperation
  //       instance when the NdbQueryDef is executed. Each NdbQueryOperationDef
  //       will also be assigned an numeric ident (starting from 0) as an
  //       alternative way of locating the NdbQueryOperation.

  const NdbQueryLookupOperationDef *readTuple(
      const NdbDictionary::Table *,         // Primary key lookup
      const NdbQueryOperand *const keys[],  // Terminated by NULL element
      const NdbQueryOptions *options = nullptr, const char *ident = nullptr);

  const NdbQueryLookupOperationDef *readTuple(
      const NdbDictionary::Index *,  // Unique key lookup w/ index
      const NdbDictionary::Table *,
      const NdbQueryOperand *const keys[],  // Terminated by NULL element
      const NdbQueryOptions *options = nullptr, const char *ident = nullptr);

  const NdbQueryTableScanOperationDef *scanTable(
      const NdbDictionary::Table *, const NdbQueryOptions *options = nullptr,
      const char *ident = nullptr);

  const NdbQueryIndexScanOperationDef *scanIndex(
      const NdbDictionary::Index *, const NdbDictionary::Table *,
      const NdbQueryIndexBound *bound = nullptr,
      const NdbQueryOptions *options = nullptr, const char *ident = nullptr);

  /**
   * Multi-range index scan: 'noOfBounds' ranges, range i carrying range
   * number i (1 <= noOfBounds <= NdbIndexScanOperation::MaxRangeNo + 1).
   * With more than one range every bound operand must be a constant,
   * the scan must not be sorted and the operation must not have a
   * parent: the query root, a CTE body root, or the main-query root
   * after the CTE subtrees (error QRY_MULTI_RANGE_BOUND otherwise).
   * The ranges are scanned in order on each fragment; duplicate ranges
   * return their rows once per range.  One bound is the same as the
   * single-bound scanIndex().
   */
  const NdbQueryIndexScanOperationDef *scanIndex(
      const NdbDictionary::Index *, const NdbDictionary::Table *,
      const NdbQueryIndexBound *const bounds[], Uint32 noOfBounds,
      const NdbQueryOptions *options = nullptr, const char *ident = nullptr);

  /**
   * Create a CTE lookup operation that looks up a key in a materialized
   * CTE hash table. The virtualTable parameter is a dummy NDB table whose
   * PK columns match the CTE's GROUP BY key column types.
   * @param cteId         CTE identifier (0-based index into CTE list)
   * @param numResultCols Number of result columns from the CTE aggregation
   * @param virtualTable  Dummy table whose PK matches CTE GROUP BY key types
   * @param keys          Linked key values from parent operation
   * @param options       Optional query options (match type, etc.)
   * @param ident         Optional name for this operation
   */
  const NdbQueryCteLookupOperationDef *lookupCte(
      Uint32 cteId, Uint32 numResultCols,
      const NdbDictionary::Table *virtualTable,
      const NdbQueryOperand *const keys[],
      const NdbQueryOptions *options = nullptr, const char *ident = nullptr);

  /**
   * Create a CTE scan operation that scans all groups from a
   * materialized CTE hash table. The virtualTable parameter is a
   * dummy NDB table whose columns match the CTE's result columns
   * (GROUP BY columns + aggregate result columns).
   *
   * A scanCte may appear as the root of a main query ("SELECT * FROM
   * cte0") or as the root of a dependent CTE subtree (CTE-to-CTE
   * full scan, complementing lookupCte which is the point-lookup
   * variant). Children may be attached via linkedValue from this
   * scan — each scanned CTE row then drives the children as a
   * pushdown join outer.
   *
   * @param cteId         CTE identifier (0-based index into CTE list)
   * @param numResultCols Number of result columns from the CTE aggregation
   * @param virtualTable  Dummy table whose columns match CTE result types
   * @param options       Optional query options (aggregation, etc.)
   * @param ident         Optional name for this operation
   */
  const NdbQueryCteScanOperationDef *scanCte(
      Uint32 cteId, Uint32 numResultCols,
      const NdbDictionary::Table *virtualTable,
      const NdbQueryOptions *options = nullptr, const char *ident = nullptr);

  /**
   * @name CTE Subtree Definition
   * @{
   */

  /**
   * Begin a CTE materialization subtree. All operations added after
   * this call until endCteSubtree() belong to this CTE's
   * materialization (typically a scan + lookup self-join).
   *
   * @param cteId  CTE identifier (0-based, sequential)
   * @return Operation definition for the subtree container, or nullptr on error
   */
  const NdbQueryOperationDef *beginCteSubtree(Uint32 cteId);

  /**
   * End the current CTE subtree. Sets numNodes on the subtree container.
   */
  void endCteSubtree();

  /**
   * Register a CTE definition with its aggregation program.
   * The CTE definition is appended to the KeyInfo section as
   * CTE_DEFS_MARKER + CTE metadata during query execution.
   *
   * @param cteId        CTE identifier (must match a beginCteSubtree cteId)
   * @param sourceTable  Table scanned during CTE materialization
   * @param aggProgram   Aggregation program (GROUP BY + aggregations)
   * @param depMask      Dependency bitmask (bit N = depends on CTE N)
   * @param flags        CTE flags (e.g. CTE_SINGLE_ROW)
   * @return 0 on success, error code on failure
   */
  int defineCte(Uint32 cteId,
                const NdbDictionary::Table *sourceTable,
                const NdbAggregator &aggProgram,
                Uint64 depMask = 0, Uint32 flags = 0);

  /**
   * @name Error Handling
   * @{
   */

  /**
   * Get error object with information about the latest error.
   *
   * @return An error object with information about the latest error.
   */
  const NdbError &getNdbError() const;

  NdbQueryBuilderImpl &getImpl() const;

 private:
  NdbQueryBuilderImpl &m_impl;

};  // class NdbQueryBuilder

/**
 * NdbQueryDef represents a ::prepare()'d object from NdbQueryBuilder.
 *
 * The NdbQueryDef is reusable in the sense that it may be executed multiple
 * times. It is valid until it is explicitly released().
 *
 * The NdbQueryDef *must* be kept alive until the last thread
 * which executing a query based on this NdbQueryDef has called
 * NdbQuery::close().
 *
 * A NdbQueryDef is scheduled for execution by appending it to an open
 * transaction - optionally together with a set of parameters specifying
 * the actual values required by ::execute() (ie. Look up and bind keys).
 *
 */
class NdbQueryDef {
  friend class NdbQueryDefImpl;

 public:
  /**
   * The different types of query types supported
   */
  enum QueryType {
    LookupQuery,      ///< All operations are PrimaryKey- or UniqueIndexAccess
    SingleScanQuery,  ///< Root is Table- or OrderedIndexScan, children are
                      ///< 'lookup'
    MultiScanQuery    ///< Root, and some children are scans
  };

  Uint32 getNoOfOperations() const;

  // Get a specific NdbQueryOperationDef by ident specified
  // when the NdbQueryOperationDef was created.
  const NdbQueryOperationDef *getQueryOperation(const char *ident) const;
  const NdbQueryOperationDef *getQueryOperation(Uint32 index) const;

  // A scan query may return multiple rows, and may be ::close'ed when
  // the client has completed access to it.
  bool isScanQuery() const;

  // Return the 'enum QueryType' as defined above.
  QueryType getQueryType() const;

  // Remove this NdbQueryDef including operation and operands it contains
  void destroy() const;

  NdbQueryDefImpl &getImpl() const;

  /**
   * Print the query in a semi human readable form
   */
  void print() const;

 private:
  NdbQueryDefImpl &m_impl;

  explicit NdbQueryDef(NdbQueryDefImpl &impl);
  ~NdbQueryDef();

  /** Private and undefined. */
  NdbQueryDef(const NdbQueryDef &other);
  /** Private and undefined.*/
  NdbQueryDef &operator=(const NdbQueryDef &other);
};

#endif
