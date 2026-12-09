/*
   Copyright (c) 2011, 2026, Oracle and/or its affiliates.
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

#include "NdbQueryBuilder.hpp"
#include <ndb_global.h>
#include <NdbDictionary.hpp>
#include <Vector.hpp>
#include "NdbIndexScanOperation.hpp"
#include "NdbQueryBuilderImpl.hpp"
#include "signaldata/QueryTree.hpp"
#include "kernel/CteLinkedAttr.hpp"
#include <ndb_constants.h>
#include "mysql/strings/m_ctype.h"

#include <NdbInterpretedCode.hpp>
#include <NdbRecord.hpp>
#include <NdbAggregator.hpp>
#include "AttributeHeader.hpp"
#include "NdbDictionaryImpl.hpp"
#include "NdbOut.hpp"

/**
 * Implementation of all QueryBuilder objects are hidden from
 * both the API interface and other internals in the NDBAPI using the
 * pimpl idiom.
 *
 * The object hierarch visible through the interface has its 'Impl'
 * counterparts inside this module. Some classes are
 * even subclassed further as part of the implementation.
 * (Particular the ConstOperant in order to implement multiple datatypes)
 *
 * In order to avoid allocating both an interface object and its particular
 * Impl object, all 'final' Impl objects 'has a' interface object
 * which is accessible through the virtual method ::getInterface.
 *
 * ::getImpl() methods has been defined for convenient access
 * to all available Impl classes.
 *
 */

// For debugging purposes. Enable to print query tree graph to ndbout.
static const bool doPrintQueryTree = false;

#ifdef VM_TRACE
//#define DEBUG_CTE_API 1
#endif

#ifdef DEBUG_CTE_API
#define DEB_CTE_API(...) fprintf(stderr, "[CTE_API] " __VA_ARGS__)
#else
#define DEB_CTE_API(...) do {} while(0)
#endif

/* Various error codes that are not specific to NdbQuery. */
static const int Err_MemoryAlloc = 4000;
static const int Err_UnknownColumn = 4004;
static const int Err_FinaliseNotCalled = 4519;
static const int Err_FunctionNotImplemented = 4003;

/**
 * Dummy table used as placeholder for CTE subtree container nodes.
 * These nodes have no real table — the dummy has tableId=0 and no
 * columns, so any accidental real use will fail immediately.
 */
static NdbTableImpl s_cteDummyTable;

static void setErrorCode(NdbQueryBuilderImpl *qb, int aErrorCode) {
  qb->setErrorCode(aErrorCode);
}

static void setErrorCode(NdbQueryBuilder *qb, int aErrorCode) {
  qb->getImpl().setErrorCode(aErrorCode);
}

//////////////////////////////////////////////////////////////////
// Convenient macro for returning specific errorcodes if
// 'cond' does not evaluate to true.
//////////////////////////////////////////////////////////////////
#define returnErrIf(cond, err) \
  if (unlikely((cond))) {      \
    ::setErrorCode(this, err); \
    return NULL;               \
  }

//////////////////////////////////////////////
// Implementation of NdbQueryOperand interface
//
// The common baseclass 'class NdbQueryOperandImpl',
// and its 'const', 'linked' and 'param' subclasses are
// defined in "NdbQueryBuilderImpl.hpp"
// The 'const' operand subclass is a pure virtual baseclass
// which has different type specific subclasses defined below:
//////////////////////////////////////////////////////////////

//////////////////////////////////////////////////
// Implements different const datatypes by further
// subclassing of the baseclass NdbConstOperandImpl.
//////////////////////////////////////////////////
class NdbInt64ConstOperandImpl : public NdbConstOperandImpl {
 public:
  explicit NdbInt64ConstOperandImpl(Int64 value)
      : NdbConstOperandImpl(), m_value(value) {}

 private:
  int convertInt8() override;
  int convertUint8() override;
  int convertInt16() override;
  int convertUint16() override;
  int convertInt24() override;
  int convertUint24() override;
  int convertInt32() override;
  int convertUint32() override;
  int convertInt64() override;
  int convertUint64() override;

  const Int64 m_value;
};

class NdbDoubleConstOperandImpl : public NdbConstOperandImpl {
 public:
  explicit NdbDoubleConstOperandImpl(double value)
      : NdbConstOperandImpl(), m_value(value) {}

 private:
  int convertDouble() override;
  int convertFloat() override;

 private:
  const double m_value;
};

class NdbCharConstOperandImpl : public NdbConstOperandImpl {
 public:
  explicit NdbCharConstOperandImpl(const char *value)
      : NdbConstOperandImpl(), m_value(value) {}

 private:
  int convertChar() override;
  int convertVChar() override;
  // int convertLVChar();
 private:
  const char *const m_value;
};

class NdbGenericConstOperandImpl : public NdbConstOperandImpl {
 public:
  explicit NdbGenericConstOperandImpl(const void *value, Uint32 len)
      : NdbConstOperandImpl(), m_value(value), m_len(len) {}

 private:
  int convert2ColumnType() override;

  const void *const m_value;
  const Uint32 m_len;
};

////////////////////////////////////////////////
// Implementation of NdbQueryOperation interface
////////////////////////////////////////////////

// Common Baseclass 'class NdbQueryOperationDefImpl' is
// defined in "NdbQueryBuilderImpl.hpp"

class NdbQueryLookupOperationDefImpl : public NdbQueryOperationDefImpl {
  friend class NdbQueryBuilder;  // Allow privat access from builder interface

 public:
  const NdbQueryOperandImpl *const *getKeyOperands() const override {
    return m_keys;
  }

 protected:
  explicit NdbQueryLookupOperationDefImpl(const NdbTableImpl &table,
                                          const NdbQueryOperand *const keys[],
                                          const NdbQueryOptionsImpl &options,
                                          const char *ident, Uint32 opNo,
                                          Uint32 internalOpNo, int &error);

  const NdbQueryLookupOperationDef &getInterface() const override {
    return m_interface;
  }

  // Append pattern for creating lookup key to serialized code
  virtual Uint32 appendKeyPattern(Uint32Buffer &serializedDef) const;

  bool isScanOperation() const override { return false; }

 protected:
  NdbQueryLookupOperationDef m_interface;
  NdbQueryOperandImpl *m_keys[MAX_ATTRIBUTES_IN_INDEX + 1];

};  // class NdbQueryLookupOperationDefImpl

class NdbQueryPKLookupOperationDefImpl : public NdbQueryLookupOperationDefImpl {
  friend class NdbQueryBuilder;  // Allow privat access from builder interface

 public:
  int serializeOperation(const Ndb *ndb, Uint32Buffer &serializedDef) override;

 private:
  explicit NdbQueryPKLookupOperationDefImpl(const NdbTableImpl &table,
                                            const NdbQueryOperand *const keys[],
                                            const NdbQueryOptionsImpl &options,
                                            const char *ident, Uint32 opNo,
                                            Uint32 internalOpNo, int &error)
      : NdbQueryLookupOperationDefImpl(table, keys, options, ident, opNo,
                                       internalOpNo, error) {}

  NdbQueryOperationDef::Type getType() const override {
    return NdbQueryOperationDef::PrimaryKeyAccess;
  }

};  // class NdbQueryPKLookupOperationDefImpl

class NdbQueryCteLookupOperationDefImpl : public NdbQueryLookupOperationDefImpl {
  friend class NdbQueryBuilder;  // Allow privat access from builder interface

 public:
  int serializeOperation(const Ndb *ndb, Uint32Buffer &serializedDef) override;

  Uint32 getNumResultCols() const { return m_numResultCols; }

  /**
   * Override key pattern to use P_ATTRINFO instead of P_COL.
   * CTE hash table keys include AttributeHeaders, so the expanded
   * key must also include headers for byte-exact matching.
   */
  Uint32 appendKeyPattern(Uint32Buffer &serializedDef) const override;

  NdbQueryOperationDef::Type getType() const override {
    return NdbQueryOperationDef::CteLookup;
  }

  const NdbQueryLookupOperationDef &getInterface() const override {
    return m_cteInterface;
  }

 private:
  explicit NdbQueryCteLookupOperationDefImpl(
      const NdbTableImpl &virtualTable,
      const NdbQueryOperand *const keys[],
      Uint32 cteId, Uint32 numResultCols,
      const NdbQueryOptionsImpl &options,
      const char *ident, Uint32 opNo,
      Uint32 internalOpNo, int &error)
      : NdbQueryLookupOperationDefImpl(virtualTable, keys, options, ident,
                                       opNo, internalOpNo, error),
        m_cteId(cteId),
        m_numResultCols(numResultCols),
        m_cteInterface(*this) {}

  const Uint32 m_cteId;
  const Uint32 m_numResultCols;
  NdbQueryCteLookupOperationDef m_cteInterface;

};  // class NdbQueryCteLookupOperationDefImpl

/**
 * CTE scan operation — serializes as QN_CTE_SCAN.
 * Scans all groups from a materialized CTE hash table. The
 * virtualTable parameter is a dummy NDB table whose columns match
 * the CTE's result columns (used only for type information during
 * result projection). No actual table access happens on this
 * virtual table.
 *
 * Analogous to NdbQueryCteLookupOperationDefImpl but for the
 * full-scan case: used as the root of a main query ("SELECT * FROM
 * cte0") or the root of a dependent CTE subtree (CTE-to-CTE full
 * scan).
 */
class NdbQueryCteScanOperationDefImpl : public NdbQueryScanOperationDefImpl {
  friend class NdbQueryBuilder;

 public:
  int serializeOperation(const Ndb *ndb, Uint32Buffer &serializedDef) override;

  Uint32 getCteId() const { return m_cteId; }
  Uint32 getNumResultCols() const { return m_numResultCols; }

  NdbQueryOperationDef::Type getType() const override {
    return NdbQueryOperationDef::CteScan;
  }

  const NdbQueryScanOperationDef &getInterface() const override {
    return m_cteInterface;
  }

 private:
  explicit NdbQueryCteScanOperationDefImpl(
      const NdbTableImpl &virtualTable,
      Uint32 cteId, Uint32 numResultCols,
      const NdbQueryOptionsImpl &options,
      const char *ident, Uint32 opNo,
      Uint32 internalOpNo, int &error)
      : NdbQueryScanOperationDefImpl(virtualTable, options, ident,
                                     opNo, internalOpNo, error),
        m_cteId(cteId),
        m_numResultCols(numResultCols),
        m_cteInterface(*this) {}

  const Uint32 m_cteId;
  const Uint32 m_numResultCols;
  NdbQueryCteScanOperationDef m_cteInterface;

};  // class NdbQueryCteScanOperationDefImpl

/**
 * CTE subtree container — serializes as QN_CTE_SUBTREE.
 * Not a real scan or lookup; just a 4-word header that tells DBSPJ
 * the next numNodes operations belong to this CTE.
 */
class NdbQueryCteSubtreeOperationDefImpl : public NdbQueryOperationDefImpl {
  friend class NdbQueryBuilder;
  friend class NdbQueryBuilderImpl;

 public:
  int serializeOperation(const Ndb *ndb, Uint32Buffer &serializedDef) override;

  NdbQueryOperationDef::Type getType() const override {
    return NdbQueryOperationDef::CteSubtree;
  }

  bool isScanOperation() const override { return false; }

  const NdbQueryOperationDef &getInterface() const override {
    return m_interface;
  }

  void setNumNodes(Uint32 n) { m_numNodes = n; }
  Uint32 getCteId() const { return m_cteId; }
  Uint32 getNumNodes() const { return m_numNodes; }

 private:
  explicit NdbQueryCteSubtreeOperationDefImpl(
      Uint32 cteId, const NdbQueryOptionsImpl &options,
      const char *ident, Uint32 opNo, Uint32 internalOpNo, int &error)
      : NdbQueryOperationDefImpl(s_cteDummyTable, options, ident,
                                 opNo, internalOpNo, error),
        m_cteId(cteId),
        m_numNodes(0),
        m_interface(*this) {}

  ~NdbQueryCteSubtreeOperationDefImpl() override {}

  const Uint32 m_cteId;
  Uint32 m_numNodes;
  NdbQueryOperationDef m_interface;

};  // class NdbQueryCteSubtreeOperationDefImpl

class NdbQueryIndexOperationDefImpl : public NdbQueryLookupOperationDefImpl {
  friend class NdbQueryBuilder;  // Allow privat access from builder interface

 public:
  const NdbIndexImpl *getIndex() const override { return &m_index; }

  int serializeOperation(const Ndb *ndb, Uint32Buffer &serializedDef) override;

 private:
  explicit NdbQueryIndexOperationDefImpl(const NdbIndexImpl &index,
                                         const NdbTableImpl &table,
                                         const NdbQueryOperand *const keys[],
                                         const NdbQueryOptionsImpl &options,
                                         const char *ident, Uint32 opNo,
                                         Uint32 internalOpNo, int &error)
      // Add 1 to 'id' since index lookup is serialized as two operations.
      : NdbQueryLookupOperationDefImpl(table, keys, options, ident, opNo,
                                       internalOpNo + 1, error),
        m_index(index) {}

  NdbQueryOperationDef::Type getType() const override {
    return NdbQueryOperationDef::UniqueIndexAccess;
  }

 private:
  const NdbIndexImpl &m_index;

};  // class NdbQueryIndexOperationDefImpl

class NdbQueryTableScanOperationDefImpl : public NdbQueryScanOperationDefImpl {
  friend class NdbQueryBuilder;  // Allow privat access from builder interface

 public:
  int serializeOperation(const Ndb *ndb, Uint32Buffer &serializedDef) override;

  const NdbQueryTableScanOperationDef &getInterface() const override {
    return m_interface;
  }

  NdbQueryOperationDef::Type getType() const override {
    return NdbQueryOperationDef::TableScan;
  }

 private:
  explicit NdbQueryTableScanOperationDefImpl(const NdbTableImpl &table,
                                             const NdbQueryOptionsImpl &options,
                                             const char *ident, Uint32 opNo,
                                             Uint32 internalOpNo, int &error)
      : NdbQueryScanOperationDefImpl(table, options, ident, opNo, internalOpNo,
                                     error),
        m_interface(*this) {}

  NdbQueryTableScanOperationDef m_interface;

};  // class NdbQueryTableScanOperationDefImpl

///////////////////////////////////////////////////
/////// End 'Impl' class declarations /////////////
///////////////////////////////////////////////////

NdbQueryDef::NdbQueryDef(NdbQueryDefImpl &impl) : m_impl(impl) {}
NdbQueryDef::~NdbQueryDef() {}

Uint32 NdbQueryDef::getNoOfOperations() const {
  return m_impl.getNoOfOperations();
}

const NdbQueryOperationDef *NdbQueryDef::getQueryOperation(Uint32 index) const {
  return &m_impl.getQueryOperation(index).getInterface();
}

const NdbQueryOperationDef *NdbQueryDef::getQueryOperation(
    const char *ident) const {
  const NdbQueryOperationDefImpl *opDef = m_impl.getQueryOperation(ident);
  return (opDef != nullptr) ? &opDef->getInterface() : nullptr;
}

bool NdbQueryDef::isScanQuery() const { return m_impl.isScanQuery(); }

NdbQueryDef::QueryType NdbQueryDef::getQueryType() const {
  return m_impl.getQueryType();
}

NdbQueryDefImpl &NdbQueryDef::getImpl() const { return m_impl; }

void NdbQueryDef::destroy() const { delete &getImpl(); }

void NdbQueryDef::print() const {
  m_impl.getQueryOperation(0U).printTree(
      0, NdbQueryOperationDefImpl::SiblingMask());
}

/*************************************************************************
 * Glue layer between NdbQueryOperand interface and its Impl'ementation.
 ************************************************************************/

NdbQueryOperand::NdbQueryOperand(NdbQueryOperandImpl &impl) : m_impl(impl) {}
NdbConstOperand::NdbConstOperand(NdbQueryOperandImpl &impl)
    : NdbQueryOperand(impl) {}
NdbParamOperand::NdbParamOperand(NdbQueryOperandImpl &impl)
    : NdbQueryOperand(impl) {}
NdbLinkedOperand::NdbLinkedOperand(NdbQueryOperandImpl &impl)
    : NdbQueryOperand(impl) {}

// D'tors
NdbQueryOperand::~NdbQueryOperand() {}
NdbConstOperand::~NdbConstOperand() {}
NdbParamOperand::~NdbParamOperand() {}
NdbLinkedOperand::~NdbLinkedOperand() {}

/**
 * Get'ers for NdbQueryOperand...Impl object.
 * Functions overridden to supply 'impl' casted to the correct '...OperandImpl'
 * type for each available interface class.
 */
inline NdbQueryOperandImpl &NdbQueryOperand::getImpl() const { return m_impl; }
inline static NdbQueryOperandImpl &getImpl(const NdbQueryOperand &op) {
  return op.getImpl();
}
inline static NdbParamOperandImpl &getImpl(const NdbParamOperand &op) {
  return static_cast<NdbParamOperandImpl &>(op.getImpl());
}

/**
 * BEWARE: Return 'NULL' Until the operand has been bound to an operation.
 */
const NdbDictionary::Column *NdbQueryOperand::getColumn() const {
  return ::getImpl(*this).getColumn();
}

const char *NdbParamOperand::getName() const {
  return ::getImpl(*this).getName();
}

Uint32 NdbParamOperand::getEnum() const {
  return ::getImpl(*this).getParamIx();
}

/****************************************************************************
 * Implementation of NdbQueryOptions.
 * Because of the simplicity of this class, the implementation has *not*
 * been split into methods in the Impl class with a glue layer to the
 * outside interface.
 ****************************************************************************/
static NdbQueryOptionsImpl defaultOptions;

NdbQueryOptions::NdbQueryOptions() : m_pimpl(&defaultOptions) {}

NdbQueryOptions::~NdbQueryOptions() {
  if (m_pimpl != &defaultOptions) delete m_pimpl;
}

const NdbQueryOptionsImpl &NdbQueryOptions::getImpl() const { return *m_pimpl; }

int NdbQueryOptions::setOrdering(ScanOrdering ordering) {
  if (m_pimpl == &defaultOptions) {
    m_pimpl = new NdbQueryOptionsImpl;
    if (unlikely(m_pimpl == nullptr)) {
      return Err_MemoryAlloc;
    }
  }
  m_pimpl->m_scanOrder = ordering;
  return 0;
}

int NdbQueryOptions::setMatchType(MatchType matchType) {
  if (m_pimpl == &defaultOptions) {
    m_pimpl = new NdbQueryOptionsImpl;
    if (unlikely(m_pimpl == nullptr)) {
      return Err_MemoryAlloc;
    }
  }
  m_pimpl->m_matchType =
      static_cast<MatchType>(m_pimpl->m_matchType | matchType);
  return 0;
}

int NdbQueryOptions::setParent(const NdbQueryOperationDef *parent) {
  if (m_pimpl == &defaultOptions) {
    m_pimpl = new NdbQueryOptionsImpl;
    if (unlikely(m_pimpl == nullptr)) {
      return Err_MemoryAlloc;
    }
  }
  m_pimpl->m_parent = &parent->getImpl();
  return 0;
}

int NdbQueryOptions::setFirstInnerJoin(const NdbQueryOperationDef *firstInner) {
  if (m_pimpl == &defaultOptions) {
    m_pimpl = new NdbQueryOptionsImpl;
    if (unlikely(m_pimpl == nullptr)) {
      return Err_MemoryAlloc;
    }
  }
  m_pimpl->m_firstInner = &firstInner->getImpl();
  return 0;
}

int NdbQueryOptions::setUpperJoin(const NdbQueryOperationDef *firstUpper) {
  if (m_pimpl == &defaultOptions) {
    m_pimpl = new NdbQueryOptionsImpl;
    if (unlikely(m_pimpl == nullptr)) {
      return Err_MemoryAlloc;
    }
  }
  m_pimpl->m_firstUpper = &firstUpper->getImpl();
  return 0;
}

int NdbQueryOptions::setInterpretedCode(const NdbInterpretedCode &code) {
  if (m_pimpl == &defaultOptions) {
    m_pimpl = new NdbQueryOptionsImpl;
    if (unlikely(m_pimpl == nullptr)) {
      return Err_MemoryAlloc;
    }
  }
  return m_pimpl->copyInterpretedCode(code);
}

int NdbQueryOptions::setAggregation(const NdbAggregator &agg) {
  if (m_pimpl == &defaultOptions) {
    m_pimpl = new NdbQueryOptionsImpl;
    if (unlikely(m_pimpl == nullptr)) {
      return Err_MemoryAlloc;
    }
  }
  return m_pimpl->copyAggregation(agg);
}

int NdbQueryOptions::addLinkedProjection(const NdbLinkedOperand *operand) {
  if (unlikely(operand == nullptr)) {
    return QRY_REQ_ARG_IS_NULL;
  }
  if (m_pimpl == &defaultOptions) {
    m_pimpl = new NdbQueryOptionsImpl;
    if (unlikely(m_pimpl == nullptr)) {
      return Err_MemoryAlloc;
    }
  }
  const NdbLinkedOperandImpl *impl =
      static_cast<const NdbLinkedOperandImpl *>(&operand->getImpl());
  if (unlikely(m_pimpl->m_linkedProjection.push_back(impl) != 0)) {
    assert(errno == ENOMEM);
    return Err_MemoryAlloc;
  }
  return 0;
}

int NdbQueryOptions::setMaxRows(Uint32 maxRows) {
  if (m_pimpl == &defaultOptions) {
    m_pimpl = new NdbQueryOptionsImpl;
    if (unlikely(m_pimpl == nullptr)) {
      return Err_MemoryAlloc;
    }
  }
  m_pimpl->m_maxRows = maxRows;
  return 0;
}

int NdbQueryOptions::setFragsPerWorker(Uint32 frags) {
  if (m_pimpl == &defaultOptions) {
    m_pimpl = new NdbQueryOptionsImpl;
    if (unlikely(m_pimpl == nullptr)) {
      return Err_MemoryAlloc;
    }
  }
  // Normalize: round down to a power of two. NdbQueryImpl::prepareSend
  // clamps it: to 8 and to the fragments of one data node, or for a
  // query that asks for parallel scans (setParallelScans) to the root's
  // fragments.
  Uint32 pow2 = 0;
  if (frags > 0) {
    pow2 = 1;
    while (pow2 * 2 <= frags && pow2 < 32768) pow2 *= 2;
  }
  m_pimpl->m_fragsPerWorker = pow2;
  return 0;
}

int NdbQueryOptions::setParallelScans(Uint32 scans) {
  if (m_pimpl == &defaultOptions) {
    m_pimpl = new NdbQueryOptionsImpl;
    if (unlikely(m_pimpl == nullptr)) {
      return Err_MemoryAlloc;
    }
  }
  m_pimpl->m_hasParallelScans = true;
  m_pimpl->m_parallelScans = scans;
  return 0;
}

int NdbQueryOptions::setDynamicFirstMatch(bool enable) {
  if (m_pimpl == &defaultOptions) {
    m_pimpl = new NdbQueryOptionsImpl;
    if (unlikely(m_pimpl == nullptr)) {
      return Err_MemoryAlloc;
    }
  }
  m_pimpl->m_dynamicFirstMatch = enable;
  return 0;
}

int NdbQueryOptions::setCteKeyColumns(const Uint32 positions[],
                                      Uint32 count) {
  static_assert(sizeof(NdbQueryOptionsImpl::m_cteKeyPositions) /
                    sizeof(Uint32) ==
                QN_CteLookupNode::MaxKeyPositions,
                "options array must match the wire limit");
  if (unlikely(count > QN_CteLookupNode::MaxKeyPositions)) {
    return QRY_DEFINITION_TOO_LARGE;
  }
  if (unlikely(count > 0 && positions == nullptr)) {
    return QRY_REQ_ARG_IS_NULL;
  }
  if (m_pimpl == &defaultOptions) {
    m_pimpl = new NdbQueryOptionsImpl;
    if (unlikely(m_pimpl == nullptr)) {
      return Err_MemoryAlloc;
    }
  }
  m_pimpl->m_hasCteKeyPositions = true;
  m_pimpl->m_numCteKeyPositions = count;
  for (Uint32 i = 0; i < count; i++) {
    m_pimpl->m_cteKeyPositions[i] = positions[i];
  }
  return 0;
}

int NdbQueryOptions::setCteScanLinkedCte(Uint32 cteId) {
  // As NdbQueryBuilder::defineCte: a query has at most 64 CTEs.
  if (unlikely(cteId >= 64)) {
    return QRY_DEFINITION_TOO_LARGE;
  }
  if (m_pimpl == &defaultOptions) {
    m_pimpl = new NdbQueryOptionsImpl;
    if (unlikely(m_pimpl == nullptr)) {
      return Err_MemoryAlloc;
    }
  }
  m_pimpl->m_hasCteScanLinkedCte = true;
  m_pimpl->m_cteScanLinkedCteId = cteId;
  return 0;
}

int NdbQueryOptions::setParameters(const NdbQueryOperand *const parameters[]) {
  if (m_pimpl == &defaultOptions) {
    m_pimpl = new NdbQueryOptionsImpl;
    if (unlikely(m_pimpl == nullptr)) {
      return Err_MemoryAlloc;
    }
  }

  // Unset any params we might have set
  m_pimpl->m_parameters.clear();
  if (unlikely(parameters == nullptr)) {
    return 0;
  }

  // Copy the parameter[] references
  uint cnt = 0;
  while (parameters[cnt] != nullptr) {
    const NdbQueryOperandImpl *param = &parameters[cnt++]->getImpl();
    if (unlikely(m_pimpl->m_parameters.push_back(param) != 0)) {
      assert(errno == ENOMEM);
      return Err_MemoryAlloc;
    }
  }
  return 0;
}

NdbQueryOptionsImpl::~NdbQueryOptionsImpl() {
  delete m_interpretedCode;
  delete[] m_aggProgramBuffer;
  delete[] m_aggGbColumns;
  delete[] m_aggColumns;
}

NdbQueryOptionsImpl::NdbQueryOptionsImpl(const NdbQueryOptionsImpl &src)
    : m_matchType(src.m_matchType),
      m_scanOrder(src.m_scanOrder),
      m_parent(src.m_parent),
      m_firstUpper(src.m_firstUpper),
      m_firstInner(src.m_firstInner),
      m_interpretedCode(nullptr),
      m_parameters(src.m_parameters),
      m_aggProgramBuffer(nullptr),
      m_aggProgramLen(src.m_aggProgramLen),
      m_aggNGroupByCols(src.m_aggNGroupByCols),
      m_aggDiskColumns(src.m_aggDiskColumns),
      m_aggTable(src.m_aggTable),
      m_aggGbColumns(nullptr),
      m_aggColumns(nullptr),
      m_linkedProjection(src.m_linkedProjection),
      m_maxRows(src.m_maxRows),
      m_fragsPerWorker(src.m_fragsPerWorker),
      m_hasParallelScans(src.m_hasParallelScans),
      m_parallelScans(src.m_parallelScans),
      m_dynamicFirstMatch(src.m_dynamicFirstMatch),
      m_hasCteKeyPositions(src.m_hasCteKeyPositions),
      m_numCteKeyPositions(src.m_numCteKeyPositions),
      m_hasCteScanLinkedCte(src.m_hasCteScanLinkedCte),
      m_cteScanLinkedCteId(src.m_cteScanLinkedCteId) {
  memcpy(m_cteKeyPositions, src.m_cteKeyPositions,
         sizeof(m_cteKeyPositions));
  if (src.m_interpretedCode != nullptr) {
    copyInterpretedCode(*src.m_interpretedCode);
  }
  if (src.m_aggProgramBuffer != nullptr && src.m_aggProgramLen > 0) {
    m_aggProgramBuffer = new Uint32[src.m_aggProgramLen];
    if (likely(m_aggProgramBuffer != nullptr)) {
      memcpy(m_aggProgramBuffer, src.m_aggProgramBuffer,
             src.m_aggProgramLen * sizeof(Uint32));
    } else {
      m_aggProgramLen = 0;
    }
  }
  if (src.m_aggGbColumns != nullptr && src.m_aggNGroupByCols > 0) {
    m_aggGbColumns =
        new const NdbDictionary::Column *[src.m_aggNGroupByCols];
    if (likely(m_aggGbColumns != nullptr)) {
      memcpy(m_aggGbColumns, src.m_aggGbColumns,
             src.m_aggNGroupByCols * sizeof(const NdbDictionary::Column *));
    }
  }
  if (src.m_aggColumns != nullptr) {
    const Uint32 nAggResults =
        src.m_aggProgramBuffer != nullptr ? (src.m_aggProgramBuffer[1] & 0xFFFF) : 0;
    if (nAggResults > 0) {
      m_aggColumns = new const NdbDictionary::Column *[nAggResults];
      if (likely(m_aggColumns != nullptr)) {
        memcpy(m_aggColumns, src.m_aggColumns,
               nAggResults * sizeof(const NdbDictionary::Column *));
      }
    }
  }
}

/*
 * Make a deep copy, such that 'src' can be destroyed when this method
 * returns.
 */
int NdbQueryOptionsImpl::copyInterpretedCode(const NdbInterpretedCode &src) {
  /* Check the program's finalised */
  if (unlikely(!(src.m_flags & NdbInterpretedCode::Finalised))) {
    return Err_FinaliseNotCalled;  // NdbInterpretedCode::finalise() not called.
  }
  if (src.m_instructions_length == 0) {
    return 0;
  }

  NdbInterpretedCode *interpretedCode = new NdbInterpretedCode();
  if (unlikely(interpretedCode == nullptr)) {
    return Err_MemoryAlloc;
  }

  const int error = interpretedCode->copy(src);
  if (unlikely(error)) {
    delete interpretedCode;
    return error;
  }

  /* Replace existing NdbInterpretedCode */
  if (m_interpretedCode) delete m_interpretedCode;

  m_interpretedCode = interpretedCode;
  return 0;
}

/*
 * Deep-copy the aggregation program buffer from a finalized NdbAggregator.
 */
int NdbQueryOptionsImpl::copyAggregation(const NdbAggregator &src) {
  if (unlikely(!src.finalized())) {
    return Err_FinaliseNotCalled;
  }
  const Uint32 len = src.instructions_length();
  if (len == 0) {
    return 0;
  }

  Uint32 *buffer = new Uint32[len];
  if (unlikely(buffer == nullptr)) {
    return Err_MemoryAlloc;
  }
  memcpy(buffer, src.buffer(), len * sizeof(Uint32));

  /* Replace existing aggregation program */
  delete[] m_aggProgramBuffer;

  m_aggProgramBuffer = buffer;
  m_aggProgramLen = len;
  m_aggNGroupByCols = src.n_gb_cols();
  m_aggDiskColumns = src.disk_columns();
  m_aggTable = src.table_impl();

  /* Copy GROUP BY column definitions (shallow copy of dictionary pointers) */
  delete[] m_aggGbColumns;
  m_aggGbColumns = nullptr;
  if (m_aggNGroupByCols > 0) {
    m_aggGbColumns =
        new const NdbDictionary::Column *[m_aggNGroupByCols];
    if (unlikely(m_aggGbColumns == nullptr)) {
      return Err_MemoryAlloc;
    }
    memcpy(m_aggGbColumns, src.gb_columns(),
           m_aggNGroupByCols * sizeof(const NdbDictionary::Column *));
  }
  const Uint32 nAggResults = src.buffer()[1] & 0xFFFF;
  delete[] m_aggColumns;
  m_aggColumns = nullptr;
  if (nAggResults > 0) {
    m_aggColumns = new const NdbDictionary::Column *[nAggResults];
    if (unlikely(m_aggColumns == nullptr)) {
      return Err_MemoryAlloc;
    }
    memcpy(m_aggColumns, src.agg_columns(),
           nAggResults * sizeof(const NdbDictionary::Column *));
  }
  return 0;
}

/****************************************************************************
 * Glue layer between NdbQueryOperationDef interface and its Impl'ementation.
 ****************************************************************************/
NdbQueryOperationDef::NdbQueryOperationDef(NdbQueryOperationDefImpl &impl)
    : m_impl(impl) {}
NdbQueryLookupOperationDef::NdbQueryLookupOperationDef(
    NdbQueryOperationDefImpl &impl)
    : NdbQueryOperationDef(impl) {}
NdbQueryScanOperationDef::NdbQueryScanOperationDef(
    NdbQueryOperationDefImpl &impl)
    : NdbQueryOperationDef(impl) {}
NdbQueryTableScanOperationDef::NdbQueryTableScanOperationDef(
    NdbQueryOperationDefImpl &impl)
    : NdbQueryScanOperationDef(impl) {}
NdbQueryIndexScanOperationDef::NdbQueryIndexScanOperationDef(
    NdbQueryOperationDefImpl &impl)
    : NdbQueryScanOperationDef(impl) {}

// D'tors
NdbQueryOperationDef::~NdbQueryOperationDef() {}
NdbQueryLookupOperationDef::~NdbQueryLookupOperationDef() {}
NdbQueryScanOperationDef::~NdbQueryScanOperationDef() {}
NdbQueryTableScanOperationDef::~NdbQueryTableScanOperationDef() {}
NdbQueryIndexScanOperationDef::~NdbQueryIndexScanOperationDef() {}

NdbQueryOperationDefImpl::~NdbQueryOperationDefImpl() {
  // Unlink any parent and child referring this object
  if (m_parent != nullptr) {
    m_parent->removeChild(this);
  }
  for (Uint32 i = 0; i < m_children.size(); i++) {
    assert(m_children[i]->m_parent == this);
    m_children[i]->m_parent = nullptr;
  }
}

/**
 * Get'ers for QueryOperation...DefImpl object.
 * Functions overridden to supply 'impl' casted to the correct '...DefImpl' type
 * for each available interface class.
 */
NdbQueryOperationDefImpl &NdbQueryOperationDef::getImpl() const {
  return m_impl;
}
inline static NdbQueryOperationDefImpl &getImpl(
    const NdbQueryOperationDef &op) {
  return op.getImpl();
}

Uint32 NdbQueryOperationDef::getOpNo() const {
  return ::getImpl(*this).getOpNo();
}

Uint32 NdbQueryOperationDef::getNoOfParentOperations() const {
  return ::getImpl(*this).getNoOfParentOperations();
}

const NdbQueryOperationDef *NdbQueryOperationDef::getParentOperation(
    Uint32 i) const {
  return &::getImpl(*this).getParentOperation(i).getInterface();
}

Uint32 NdbQueryOperationDef::getNoOfChildOperations() const {
  return ::getImpl(*this).getNoOfChildOperations();
}

const NdbQueryOperationDef *NdbQueryOperationDef::getChildOperation(
    Uint32 i) const {
  return &::getImpl(*this).getChildOperation(i).getInterface();
}

const char *NdbQueryOperationDef::getTypeName(Type type) {
  switch (type) {
    case PrimaryKeyAccess:
      return "PrimaryKeyAccess";
    case UniqueIndexAccess:
      return "UniqueIndexAccess";
    case TableScan:
      return "TableScan";
    case OrderedIndexScan:
      return "OrderedIndexScan";
    case CteLookup:
      return "CteLookup";
    case CteScan:
      return "CteScan";
    case CteSubtree:
      return "CteSubtree";
    default:
      return "<Invalid NdbQueryOperationDef::Type value>";
  }
}

NdbQueryOperationDef::Type NdbQueryOperationDef::getType() const {
  return ::getImpl(*this).getType();
}

const NdbDictionary::Table *NdbQueryOperationDef::getTable() const {
  return &::getImpl(*this).getTable();
}

const NdbDictionary::Index *NdbQueryOperationDef::getIndex() const {
  return ::getImpl(*this).getIndex();
}

/*******************************************
 * Implementation of NdbQueryBuilder factory
 ******************************************/
// Static method.
NdbQueryBuilder *NdbQueryBuilder::create() {
  NdbQueryBuilderImpl *const impl = new NdbQueryBuilderImpl();
  if (likely(impl != nullptr)) {
    return &impl->m_interface;
  } else {
    return nullptr;
  }
}

void NdbQueryBuilder::destroy() { delete &m_impl; }

// Static method.
bool NdbQueryBuilder::outerJoinedScanSupported(const Ndb *ndb) {
  /**
   * Online upgrade:
   *
   * Need the 'ndbd_send_active_bitmask()' signal extensions in order
   * to support outer joined scans. Else we reject pushing.
   */
  return ndbd_send_active_bitmask(ndb->getMinDbNodeVersion());
}

NdbQueryBuilder::NdbQueryBuilder(NdbQueryBuilderImpl &impl) : m_impl(impl) {}

NdbQueryBuilder::~NdbQueryBuilder() {}

inline NdbQueryBuilderImpl &NdbQueryBuilder::getImpl() const { return m_impl; }

const NdbError &NdbQueryBuilder::getNdbError() const {
  return m_impl.getNdbError();
}

//////////////////////////////////////////////////
// Implements different const datatypes by further
// subclassing of NdbConstOperand.
/////////////////////////////////////////////////
NdbConstOperand *NdbQueryBuilder::constValue(const char *value) {
  returnErrIf(value == nullptr, QRY_REQ_ARG_IS_NULL);
  return static_cast<NdbConstOperand *>(
      m_impl.addOperand(new NdbCharConstOperandImpl(value)));
}

NdbConstOperand *NdbQueryBuilder::constValue(const void *value, Uint32 len) {
  returnErrIf(value == nullptr, QRY_REQ_ARG_IS_NULL);
  return static_cast<NdbConstOperand *>(
      m_impl.addOperand(new NdbGenericConstOperandImpl(value, len)));
}

NdbConstOperand *NdbQueryBuilder::constValue(Int32 value) {
  return static_cast<NdbConstOperand *>(
      m_impl.addOperand(new NdbInt64ConstOperandImpl(value)));
}

NdbConstOperand *NdbQueryBuilder::constValue(Uint32 value) {
  return static_cast<NdbConstOperand *>(
      m_impl.addOperand(new NdbInt64ConstOperandImpl(value)));
}

NdbConstOperand *NdbQueryBuilder::constValue(Int64 value) {
  return static_cast<NdbConstOperand *>(
      m_impl.addOperand(new NdbInt64ConstOperandImpl(value)));
}

NdbConstOperand *NdbQueryBuilder::constValue(Uint64 value) {
  return static_cast<NdbConstOperand *>(
      m_impl.addOperand(new NdbInt64ConstOperandImpl(value)));
}

NdbConstOperand *NdbQueryBuilder::constValue(double value) {
  return static_cast<NdbConstOperand *>(
      m_impl.addOperand(new NdbDoubleConstOperandImpl(value)));
}

NdbParamOperand *NdbQueryBuilder::paramValue(const char *name) {
  return static_cast<NdbParamOperand *>(
      m_impl.addOperand(new NdbParamOperandImpl(name, getImpl().m_paramCnt++)));
}

NdbLinkedOperand *NdbQueryBuilder::linkedValue(
    const NdbQueryOperationDef *parent, const char *attr) {
  // Required non-NULL arguments
  returnErrIf(parent == nullptr || attr == nullptr, QRY_REQ_ARG_IS_NULL);
  NdbQueryOperationDefImpl &parentImpl = parent->getImpl();

  // Parent should be a OperationDef contained in this query builder context
  returnErrIf(!m_impl.contains(&parentImpl), QRY_UNKNOWN_PARENT);

  // 'attr' should refer a column from the underlying table in parent:
  const NdbColumnImpl *column = parentImpl.getTable().getColumn(attr);
  returnErrIf(column == nullptr, Err_UnknownColumn);  // Unknown column

  // Locate referred parent column in parent operations SPJ projection list;
  // Add if not already present
  int error = 0;
  Uint32 colIx = parentImpl.addColumnRef(column, error);
  if (unlikely(error != 0)) {
    m_impl.setErrorCode(error);
    return nullptr;
  }

  return static_cast<NdbLinkedOperand *>(
      m_impl.addOperand(new NdbLinkedOperandImpl(parentImpl, colIx)));
}

// Check if there is at least one linked operand.
static bool hasLinkedOperand(const NdbQueryOperand *const keys[]) {
  int i = 0;
  while (keys[i] != nullptr) {
    if (keys[i]->getImpl().getKind() == NdbQueryOperandImpl::Linked) {
      return true;
    }
    i++;
  }
  return false;
}

const NdbQueryLookupOperationDef *NdbQueryBuilder::readTuple(
    const NdbDictionary::Table *table,    // Primary key lookup
    const NdbQueryOperand *const keys[],  // Terminated by NULL element
    const NdbQueryOptions *options, const char *ident) {
  int i;
  if (m_impl.hasError()) return nullptr;

  returnErrIf(table == nullptr || keys == nullptr, QRY_REQ_ARG_IS_NULL);
  // All operations but the first one must depend on some other operation.
  // Exception: a readTuple with constant keys is allowed as the main query
  // root in a CTE compound query (not inside a CTE subtree, but after
  // completed CTE subtrees). The root uses LQHKEYREQ via SCAN_TABREQ.
  {
    const bool isMainQueryRoot =
        !m_impl.m_inCteSubtree && m_impl.m_completedCteSubtrees > 0;
    returnErrIf(m_impl.m_operations.size() > 0 && !hasLinkedOperand(keys) &&
                    !isMainQueryRoot,
                QRY_UNKNOWN_PARENT);
  }

  const NdbTableImpl &tableImpl = NdbTableImpl::getImpl(*table);

  // All column values being part of primary key should be specified:
  int keyfields = table->getNoOfPrimaryKeys();
  int colcount = table->getNoOfColumns();

  // Check: keys[] are specified for all fields in PK
  for (i = 0; i < keyfields; ++i) {
    // A 'Key' value is undefined
    returnErrIf(keys[i] == nullptr, QRY_TOO_FEW_KEY_VALUES);
  }
  // Check for proper NULL termination of keys[] spec
  returnErrIf(keys[keyfields] != nullptr, QRY_TOO_MANY_KEY_VALUES);

  int error = 0;
  NdbQueryPKLookupOperationDefImpl *op = new NdbQueryPKLookupOperationDefImpl(
      tableImpl, keys, options ? options->getImpl() : defaultOptions, ident,
      m_impl.m_operations.size(), m_impl.getNextInternalOpNo(), error);

  returnErrIf(m_impl.takeOwnership(op) != 0, Err_MemoryAlloc);
  returnErrIf(error != 0, error);  // C'tor returned error, bailout

  Uint32 keyindex = 0;
  for (i = 0; i < colcount; ++i) {
    const NdbColumnImpl *col = tableImpl.getColumn(i);
    if (col->getPrimaryKey()) {
      assert(keyindex == col->m_keyInfoPos);
      int error = op->m_keys[col->m_keyInfoPos]->bindOperand(*col, *op);
      returnErrIf(error != 0, error);

      keyindex++;
      if (keyindex >= static_cast<Uint32>(keyfields))
        break;  // Seen all PK fields
    }
  }

  return &op->m_interface;
}

const NdbQueryLookupOperationDef *NdbQueryBuilder::readTuple(
    const NdbDictionary::Index *index,    // Unique key lookup w/ index
    const NdbDictionary::Table *table,    // Primary key lookup
    const NdbQueryOperand *const keys[],  // Terminated by NULL element
    const NdbQueryOptions *options, const char *ident) {
  int i;

  if (m_impl.hasError()) return nullptr;

  returnErrIf(table == nullptr || index == nullptr || keys == nullptr,
              QRY_REQ_ARG_IS_NULL);
  // All operations but the first one must depend on some other operation.
  returnErrIf(m_impl.m_operations.size() > 0 && !hasLinkedOperand(keys),
              QRY_UNKNOWN_PARENT);

  const NdbIndexImpl &indexImpl = NdbIndexImpl::getImpl(*index);
  const NdbTableImpl &tableImpl = NdbTableImpl::getImpl(*table);

  // TODO: Restrict to only table_version_major() mismatch?
  returnErrIf(
      indexImpl.m_table_id != static_cast<Uint32>(table->getObjectId()) ||
          indexImpl.m_table_version !=
              static_cast<Uint32>(table->getObjectVersion()),
      QRY_UNRELATED_INDEX);

  // Only 'UNIQUE' indexes may be used for lookup operations:
  returnErrIf(index->getType() != NdbDictionary::Index::UniqueHashIndex,
              QRY_WRONG_INDEX_TYPE);

  // Check: keys[] are specified for all fields in 'index'
  int inxfields = index->getNoOfColumns();
  for (i = 0; i < inxfields; ++i) {
    // A 'Key' value is undefined
    returnErrIf(keys[i] == nullptr, QRY_TOO_FEW_KEY_VALUES);
  }
  // Check for proper NULL termination of keys[] spec
  returnErrIf(keys[inxfields] != nullptr, QRY_TOO_MANY_KEY_VALUES);

  int error = 0;
  NdbQueryIndexOperationDefImpl *op = new NdbQueryIndexOperationDefImpl(
      indexImpl, tableImpl, keys, options ? options->getImpl() : defaultOptions,
      ident, m_impl.m_operations.size(), m_impl.getNextInternalOpNo(), error);

  returnErrIf(m_impl.takeOwnership(op) != 0, Err_MemoryAlloc);
  returnErrIf(error != 0, error);  // C'tor returned error, bailout

  // Bind to Column and check type compatibility
  for (i = 0; i < inxfields; ++i) {
    const NdbColumnImpl &col = NdbColumnImpl::getImpl(*indexImpl.getColumn(i));
    assert(col.getColumnNo() == i);

    error = keys[i]->getImpl().bindOperand(col, *op);
    returnErrIf(error != 0, error);
  }

  return &op->m_interface;
}

const NdbQueryCteLookupOperationDef *NdbQueryBuilder::lookupCte(
    Uint32 cteId, Uint32 numResultCols,
    const NdbDictionary::Table *virtualTable,
    const NdbQueryOperand *const keys[],
    const NdbQueryOptions *options, const char *ident) {
  if (m_impl.hasError()) return nullptr;

  returnErrIf(virtualTable == nullptr || keys == nullptr, QRY_REQ_ARG_IS_NULL);
  // CTE lookup must reference a previously-defined CTE, so at least one
  // operation (the CTE subtree) must exist.
  returnErrIf(m_impl.m_operations.size() == 0, QRY_UNKNOWN_PARENT);
  /* A lookupCte may be a subtree/main root with a constant key (walk-up
   * in DbspjMain::build + cte_lookup_start handles that), or a non-root driven
   * by a parent row via linkedValue.  Both are valid; don't require
   * hasLinkedOperand here.
   *
   * Must depend on some other operation via linked operands — unless this is
   * the root of a CTE subtree or the main query root (after CTE subtrees),
   * where const keys are allowed. */
  const bool isCteSubtreeRoot =
      m_impl.m_inCteSubtree &&
      m_impl.m_operations.size() == m_impl.m_cteSubtreeStartOpIdx + 1;
  const bool isMainQueryRoot =
      !m_impl.m_inCteSubtree && m_impl.m_completedCteSubtrees > 0;
  returnErrIf(!isCteSubtreeRoot && !isMainQueryRoot &&
              !hasLinkedOperand(keys), QRY_UNKNOWN_PARENT);

  const NdbTableImpl &tableImpl = NdbTableImpl::getImpl(*virtualTable);

  /* Single-row CTE subset keys (cte_single_row_kernel_plan.md): when
   * setCteKeyColumns() declared explicit bound-column positions, the
   * key operands bind those projected columns — any subset, including
   * NONE (a pure existence probe) — instead of the virtual table's
   * primary-key columns. */
  const NdbQueryOptionsImpl &optionsImpl =
      options ? options->getImpl() : defaultOptions;
  const bool hasKeyPositions = optionsImpl.hasCteKeyPositions();
  const int colcount = virtualTable->getNoOfColumns();
  int keyfields;
  if (hasKeyPositions) {
    keyfields = (int)optionsImpl.getNumCteKeyPositions();
    for (int i = 0; i < keyfields; ++i) {
      returnErrIf(keys[i] == nullptr, QRY_TOO_FEW_KEY_VALUES);
      returnErrIf(optionsImpl.getCteKeyPositions()[i] >=
                      (Uint32)colcount,
                  QRY_NUM_OPERAND_RANGE /* position out of range */);
    }
    returnErrIf(keys[keyfields] != nullptr, QRY_TOO_MANY_KEY_VALUES);
  } else {
    // Check: keys[] are specified for all PK fields of the virtual table
    keyfields = virtualTable->getNoOfPrimaryKeys();
    for (int i = 0; i < keyfields; ++i) {
      returnErrIf(keys[i] == nullptr, QRY_TOO_FEW_KEY_VALUES);
    }
    returnErrIf(keys[keyfields] != nullptr, QRY_TOO_MANY_KEY_VALUES);
  }

  int error = 0;
  NdbQueryCteLookupOperationDefImpl *op =
      new NdbQueryCteLookupOperationDefImpl(
          tableImpl, keys, cteId, numResultCols,
          optionsImpl,
          ident, m_impl.m_operations.size(),
          m_impl.getNextInternalOpNo(), error);

  returnErrIf(m_impl.takeOwnership(op) != 0, Err_MemoryAlloc);
  returnErrIf(error != 0, error);

  DEB_CTE_API("lookupCte: cteId=%u opIdx=%u internalOpNo=%u isCteRoot=%d\n",
              cteId, (unsigned)(m_impl.m_operations.size() - 1),
              op->getInternalOpNo(), (int)isCteSubtreeRoot);

  if (hasKeyPositions) {
    // Bind key operand i to the projected column at positions[i]
    for (int i = 0; i < keyfields; ++i) {
      const NdbColumnImpl *col =
          tableImpl.getColumn(optionsImpl.getCteKeyPositions()[i]);
      returnErrIf(col == nullptr, QRY_REQ_ARG_IS_NULL);
      error = op->m_keys[i]->bindOperand(*col, *op);
      returnErrIf(error != 0, error);
    }
  } else {
    // Bind key operands to the virtual table's PK columns
    Uint32 keyindex = 0;
    for (int i = 0; i < colcount; ++i) {
      const NdbColumnImpl *col = tableImpl.getColumn(i);
      if (col->getPrimaryKey()) {
        assert(keyindex == col->m_keyInfoPos);
        error = op->m_keys[col->m_keyInfoPos]->bindOperand(*col, *op);
        returnErrIf(error != 0, error);
        keyindex++;
        if (keyindex >= static_cast<Uint32>(keyfields)) break;
      }
    }
  }

  return &op->m_cteInterface;
}

const NdbQueryCteScanOperationDef *NdbQueryBuilder::scanCte(
    Uint32 cteId, Uint32 numResultCols,
    const NdbDictionary::Table *virtualTable,
    const NdbQueryOptions *options, const char *ident) {
  if (m_impl.hasError()) return nullptr;

  returnErrIf(virtualTable == nullptr, QRY_REQ_ARG_IS_NULL);
  /* The column count shares its word of QN_CteScanNode with a flag. */
  returnErrIf(numResultCols > QN_CteScanNode::NUM_RESULT_COLS_MASK,
              QRY_DEFINITION_TOO_LARGE);

  /* A scanCte can appear as the root of a main query, as the root
   * of a CTE subtree, or (with linked-from children) anywhere an
   * ordinary scan would. It may reference any previously-defined
   * CTE, including a CTE that hasn't been defineCte()'d yet if
   * we're still inside a CTE subtree builder — validation of cteId
   * and existence happens in DBSPJ's cte_scan_build. */

  const NdbTableImpl &tableImpl = NdbTableImpl::getImpl(*virtualTable);

  int error = 0;
  NdbQueryCteScanOperationDefImpl *op =
      new NdbQueryCteScanOperationDefImpl(
          tableImpl, cteId, numResultCols,
          options ? options->getImpl() : defaultOptions,
          ident, m_impl.m_operations.size(),
          m_impl.getNextInternalOpNo(), error);

  returnErrIf(m_impl.takeOwnership(op) != 0, Err_MemoryAlloc);
  returnErrIf(error != 0, error);

  DEB_CTE_API("scanCte: cteId=%u opIdx=%u internalOpNo=%u inCte=%d\n",
              cteId,
              (Uint32)(m_impl.m_operations.size() - 1),
              op->getInternalOpNo(),
              (int)m_impl.m_inCteSubtree);

  return &op->m_cteInterface;
}

const NdbQueryOperationDef *NdbQueryBuilder::beginCteSubtree(Uint32 cteId) {
  if (m_impl.hasError()) return nullptr;
  returnErrIf(m_impl.m_inCteSubtree, QRY_ILLEGAL_STATE);
  returnErrIf(cteId >= 64, QRY_DEFINITION_TOO_LARGE);

  int error = 0;
  NdbQueryCteSubtreeOperationDefImpl *op =
      new NdbQueryCteSubtreeOperationDefImpl(
          cteId, defaultOptions, nullptr,
          m_impl.m_operations.size(), m_impl.getNextInternalOpNo(), error);

  returnErrIf(m_impl.takeOwnership(op) != 0, Err_MemoryAlloc);
  returnErrIf(error != 0, error);

  m_impl.m_inCteSubtree = true;
  m_impl.m_cteSubtreeStartOpIdx = m_impl.m_operations.size() - 1;
  m_impl.m_currentCteId = cteId;

  DEB_CTE_API("beginCteSubtree: cteId=%u opIdx=%u internalOpNo=%u\n",
              cteId, m_impl.m_cteSubtreeStartOpIdx,
              op->getInternalOpNo());

  return &op->getInterface();
}

void NdbQueryBuilder::endCteSubtree() {
  if (m_impl.hasError()) return;
  if (!m_impl.m_inCteSubtree) {
    ::setErrorCode(&m_impl, QRY_ILLEGAL_STATE);
    return;
  }

  // Count embedded ops (everything after the subtree container)
  Uint32 numNodes = m_impl.m_operations.size() - m_impl.m_cteSubtreeStartOpIdx - 1;

  // Patch numNodes on the subtree container
  NdbQueryCteSubtreeOperationDefImpl *subtreeOp =
      static_cast<NdbQueryCteSubtreeOperationDefImpl *>(
          m_impl.m_operations[m_impl.m_cteSubtreeStartOpIdx]);
  subtreeOp->setNumNodes(numNodes);

  // Mark embedded operations as CTE-embedded
  for (Uint32 i = m_impl.m_cteSubtreeStartOpIdx + 1;
       i < m_impl.m_operations.size(); i++) {
    m_impl.m_operations[i]->m_isCteEmbedded = true;
  }

  DEB_CTE_API("endCteSubtree: cteId=%u numNodes=%u\n",
              m_impl.m_currentCteId, numNodes);

  m_impl.m_inCteSubtree = false;
  m_impl.m_completedCteSubtrees++;
}

int NdbQueryBuilder::defineCte(Uint32 cteId,
                               const NdbDictionary::Table *sourceTable,
                               const NdbAggregator &aggProgram,
                               Uint64 depMask, Uint32 flags) {
  if (m_impl.hasError()) return m_impl.getNdbError().code;

  if (sourceTable == nullptr) {
    ::setErrorCode(&m_impl, QRY_REQ_ARG_IS_NULL);
    return QRY_REQ_ARG_IS_NULL;
  }
  if (cteId >= 64) {
    ::setErrorCode(&m_impl, QRY_DEFINITION_TOO_LARGE);
    return QRY_DEFINITION_TOO_LARGE;
  }

  NdbQueryDefImpl::CteDefInfo cteInfo;
  cteInfo.cteId = cteId;
  cteInfo.tableId = sourceTable->getObjectId();
  cteInfo.schemaVersion = sourceTable->getObjectVersion();
  cteInfo.sourceTable = sourceTable;
  cteInfo.aggTable = nullptr;
  cteInfo.depMask = depMask;
  cteInfo.flags = flags;

  if (!aggProgram.finalized()) {
    ::setErrorCode(&m_impl, Err_FinaliseNotCalled);
    return Err_FinaliseNotCalled;
  }
  /* NdbAggregator::GroupBySubstr, GroupByExtract: the GROUP BY keys of
   * a CTE are its columns, typed from the columns they group by, and a
   * SUBSTRING key or the year of a date has another type than its
   * column. */
  if (aggProgram.uses_group_key_substr() ||
      aggProgram.uses_group_key_extract()) {
    ::setErrorCode(&m_impl, Err_FunctionNotImplemented);
    return Err_FunctionNotImplemented;
  }

  // Deep-copy aggregation program
  const Uint32 *progBuf = aggProgram.buffer();
  Uint32 progLen = aggProgram.instructions_length();
  for (Uint32 i = 0; i < progLen; i++) {
    cteInfo.aggProgram.push_back(progBuf[i]);
  }
  for (Uint32 i = 0; i < aggProgram.n_gb_cols(); i++) {
    if (cteInfo.gbColumns.push_back(aggProgram.gb_columns()[i]) != 0) {
      ::setErrorCode(&m_impl, Err_MemoryAlloc);
      return Err_MemoryAlloc;
    }
  }
  const Uint32 nAggResults = progBuf[1] & 0xFFFF;
  for (Uint32 i = 0; i < nAggResults; i++) {
    if (cteInfo.aggColumns.push_back(aggProgram.agg_columns()[i]) != 0) {
      ::setErrorCode(&m_impl, Err_MemoryAlloc);
      return Err_MemoryAlloc;
    }
  }
  const Vector<const NdbLinkedOperandImpl *> *linkedProjection = nullptr;
  for (Uint32 i = 0; i < m_impl.m_operations.size(); i++) {
    NdbQueryOperationDefImpl *op = m_impl.m_operations[i];
    if (op->getType() != NdbQueryOperationDef::CteSubtree) {
      continue;
    }
    const NdbQueryCteSubtreeOperationDefImpl *subtree =
        static_cast<const NdbQueryCteSubtreeOperationDefImpl *>(op);
    if (subtree->getCteId() != cteId) {
      continue;
    }

    const Uint32 first = i + 1;
    const Uint32 end = first + subtree->getNumNodes();
    if (end > m_impl.m_operations.size()) {
      break;
    }
    for (Uint32 j = first; j < end; j++) {
      const NdbQueryOperationDefImpl *cteOp = m_impl.m_operations[j];
      if (cteOp->isAggregateLeaf()) {
        const NdbQueryOptionsImpl &aggOpts = cteOp->getOptions();
        linkedProjection = &aggOpts.getLinkedProjection();
        cteInfo.aggTable = aggOpts.getAggTable();
        break;
      }
    }
    break;
  }
  if (linkedProjection != nullptr) {
    for (Uint32 i = 0; i < linkedProjection->size(); i++) {
      if (cteInfo.linkedProjection.push_back((*linkedProjection)[i]) != 0) {
        ::setErrorCode(&m_impl, Err_MemoryAlloc);
        return Err_MemoryAlloc;
      }
    }
  }

  if (m_impl.m_cteDefs.push_back(cteInfo) != 0) {
    ::setErrorCode(&m_impl, Err_MemoryAlloc);
    return Err_MemoryAlloc;
  }

  DEB_CTE_API("defineCte: cteId=%u tableId=%u schemaVer=%u "
              "depMask=0x%llx flags=%u progLen=%u\n",
              cteId, cteInfo.tableId, cteInfo.schemaVersion,
              (unsigned long long)depMask, flags, progLen);
  return 0;
}

const NdbQueryTableScanOperationDef *NdbQueryBuilder::scanTable(
    const NdbDictionary::Table *table, const NdbQueryOptions *options,
    const char *ident) {
  if (m_impl.hasError()) return nullptr;
  returnErrIf(table == nullptr,
              QRY_REQ_ARG_IS_NULL);  // Required non-NULL arguments
  /**
   * A table scan does not depend on other operations, since there cannot
   * be linked operands in a scan filter. Therefore, it must be the first
   * operation — unless we are inside a CTE subtree (embedded CTE scan)
   * or CTE subtrees were previously defined (main query root after CTEs).
   */
  if (m_impl.m_operations.size() > 0) {
    DEB_CTE_API("scanTable: non-root scan, inCte=%d completedCtes=%u\n",
                m_impl.m_inCteSubtree, m_impl.m_completedCteSubtrees);
  }
  returnErrIf(m_impl.m_operations.size() > 0 &&
              !m_impl.m_inCteSubtree &&
              m_impl.m_completedCteSubtrees == 0,
              QRY_UNKNOWN_PARENT);

  int error = 0;
  NdbQueryTableScanOperationDefImpl *op = new NdbQueryTableScanOperationDefImpl(
      NdbTableImpl::getImpl(*table),
      options ? options->getImpl() : defaultOptions, ident,
      m_impl.m_operations.size(), m_impl.getNextInternalOpNo(), error);

  returnErrIf(m_impl.takeOwnership(op) != 0, Err_MemoryAlloc);
  returnErrIf(error != 0, error);  // C'tor returned error, bailout

  return &op->m_interface;
}

static bool allConstOperands(const NdbQueryOperand *const keys[]) {
  if (keys == nullptr) return true;
  for (int i = 0; keys[i] != nullptr; i++) {
    if (keys[i]->getImpl().getKind() != NdbQueryOperandImpl::Const) {
      return false;
    }
  }
  return true;
}

const NdbQueryIndexScanOperationDef *NdbQueryBuilder::scanIndex(
    const NdbDictionary::Index *index, const NdbDictionary::Table *table,
    const NdbQueryIndexBound *bound, const NdbQueryOptions *options,
    const char *ident) {
  const NdbQueryIndexBound *const bounds[1] = {bound};
  return scanIndex(index, table, bounds, (bound != nullptr) ? 1 : 0, options,
                   ident);
}

const NdbQueryIndexScanOperationDef *NdbQueryBuilder::scanIndex(
    const NdbDictionary::Index *index, const NdbDictionary::Table *table,
    const NdbQueryIndexBound *const bounds[], Uint32 noOfBounds,
    const NdbQueryOptions *options, const char *ident) {
  if (m_impl.hasError()) return nullptr;
  // Required non-NULL arguments
  returnErrIf(table == nullptr || index == nullptr, QRY_REQ_ARG_IS_NULL);
  returnErrIf(noOfBounds > 0 && bounds == nullptr, QRY_REQ_ARG_IS_NULL);
  returnErrIf(noOfBounds > NdbIndexScanOperation::MaxRangeNo + 1,
              QRY_MULTI_RANGE_BOUND);
  if (noOfBounds > 1) {
    /**
     * RonDB: a multi-range bound is serialized as constant KEYINFO words
     * (one range per bound, stamped with its length and range number),
     * so every operand must be a constant; the ranges of a fragment are
     * scanned one after the other, so the scan cannot be sorted.
     */
    for (Uint32 r = 0; r < noOfBounds; r++) {
      returnErrIf(bounds[r] == nullptr, QRY_REQ_ARG_IS_NULL);
      returnErrIf(!allConstOperands(bounds[r]->m_low) ||
                      !allConstOperands(bounds[r]->m_high),
                  QRY_MULTI_RANGE_BOUND);
    }
    if (options != nullptr) {
      const NdbQueryOptions::ScanOrdering order =
          options->getImpl().getOrdering();
      returnErrIf(order == NdbQueryOptions::ScanOrdering_ascending ||
                      order == NdbQueryOptions::ScanOrdering_descending,
                  QRY_MULTI_RANGE_BOUND);
    }
  }
  const NdbQueryIndexBound *const bound =
      (noOfBounds > 0) ? bounds[0] : nullptr;

  if (m_impl.m_operations.size() > 0) {
    /**
     * Inside a CTE subtree the scanIndex is the CTE materialization scan
     * which needs no linked operands (it is a root-level scan within the
     * CTE subtree). Similarly, after all CTE subtrees have been defined
     * the scanIndex may appear as the main query root.
     * Outside these contexts every non-first scan must depend on a parent
     * operation via linked operands in bounds.
     */
    if (!m_impl.m_inCteSubtree && m_impl.m_completedCteSubtrees == 0) {
      // All operations but the first one must depend on some other operation.
      returnErrIf(bound == nullptr || (!hasLinkedOperand(bound->m_low) &&
                                       !hasLinkedOperand(bound->m_high)),
                  QRY_UNKNOWN_PARENT);
    }

    // Scan with root lookup operation has not been implemented.
    // Skip this check for CTE queries: m_operations[0] is the CteSubtree
    // container (isScanOperation()=false) but the overall query uses the
    // scan protocol (isScanQuery()=true when cteDefs exist).
    if (!m_impl.m_inCteSubtree && m_impl.m_completedCteSubtrees == 0) {
      returnErrIf(!m_impl.m_operations[0]->isScanOperation(),
                  QRY_WRONG_OPERATION_TYPE);
    }

    if (options != nullptr &&
        !m_impl.m_inCteSubtree && m_impl.m_completedCteSubtrees == 0) {
      // A child scan should not be sorted (but CTE materialization and
      // main-query-root scans after CTEs may use ordering).
      const NdbQueryOptions::ScanOrdering order =
          options->getImpl().getOrdering();
      returnErrIf(order == NdbQueryOptions::ScanOrdering_ascending ||
                      order == NdbQueryOptions::ScanOrdering_descending,
                  QRY_MULTIPLE_SCAN_SORTED);
    }
  }

  const NdbIndexImpl &indexImpl = NdbIndexImpl::getImpl(*index);
  const NdbTableImpl &tableImpl = NdbTableImpl::getImpl(*table);

  // TODO: Restrict to only table_version_major() mismatch?
  returnErrIf(
      indexImpl.m_table_id != static_cast<Uint32>(table->getObjectId()) ||
          indexImpl.m_table_version !=
              static_cast<Uint32>(table->getObjectVersion()),
      QRY_UNRELATED_INDEX);

  // Only ordered indexes may be used in scan operations:
  returnErrIf(index->getType() != NdbDictionary::Index::OrderedIndex,
              QRY_WRONG_INDEX_TYPE);

  int error = 0;
  NdbQueryIndexScanOperationDefImpl *op = new NdbQueryIndexScanOperationDefImpl(
      indexImpl, tableImpl, bounds, noOfBounds,
      options ? options->getImpl() : defaultOptions, ident,
      m_impl.m_operations.size(), m_impl.getNextInternalOpNo(), error);

  returnErrIf(m_impl.takeOwnership(op) != 0, Err_MemoryAlloc);
  returnErrIf(error != 0, error);  // C'tor returned error, bailout

  // Bind lowKeys, and if applicable, highKeys to the column being referred
  for (Uint32 r = 0; r < op->getNoOfRanges(); r++) {
    const NdbQueryIndexScanOperationDefImpl::RangeBound range =
        op->getRange(r);
    returnErrIf(range.lowKeys > indexImpl.getNoOfColumns() ||
                    range.highKeys > indexImpl.getNoOfColumns(),
                QRY_TOO_MANY_KEY_VALUES);
    returnErrIf(op->getNoOfRanges() > 1 && range.lowKeys == 0 &&
                    range.highKeys == 0,
                QRY_MULTI_RANGE_BOUND);
    error = op->bindRangeOperands(range);
    returnErrIf(error != 0, error);
  }

  const NdbQueryOperationDefImpl *parent = op->getParentOperation();
  // A multi-range bound serializes as a fixed key: no parent operation.
  returnErrIf(op->getNoOfRanges() > 1 && parent != nullptr,
              QRY_MULTI_RANGE_BOUND);
  if (parent != nullptr &&
      (op->getMatchType() & NdbQueryOptions::MatchNonNull) == 0) {
    /**
     * For an outer joined index-scan child we may either setFirstInner()
     * or setFirstUpper() to specify the 'first' QueryOperation of the
     * join-nest this QueryOperation is embedded within. (firstInEmbeddingNest)
     * It is only *required* in cases where the firstInEmbeddingNest is not also
     * an ancestor of this QueryOperation.
     * (It is still allowed to be set even if not required). If not set, the
     * query will be evalued as if the firstInEmbeddingNest is an ancestor. (Or
     * return incorrect result in cases where it should have been set). This is
     * required in order to correctly represent the query semantics of queries
     * like:  t1 oj (t2 ij t3 on t2.a = t3.x) on t2.a = t1.y. Due to equality
     * list propagation we know t3.x = [t2.a,t1.y]. Thus the query can be
     * represented by the query tree:
     *
     *                           t1
     *             t2.a = t1.y  /  \   t3.x = t1.y
     *                        (t2  t3) t3.firstInner = t2
     *
     * This is exactly the same topology we would have used for the different
     * query
     *
     *  t1 oj (t2) on t2.a = t1.y oj (t3) on t3.x = t1.y
     *
     * Except for 't3.firstInner = t2' being specified (and required) for the
     * first query. For the later query we could have set 't2.firstUpper=t1' and
     * 't3.firstUpper=t1', but this is also implicitly assumed if not specified
     * as t1 is an ancestor of both t2 and t3.
     */
    const NdbQueryOperationDefImpl *firstInEmbeddingNest =
        op->getFirstInEmbeddingNest();

    /**
     * It is a limitation (in prepareResultSet()) that the specified 'first' in
     * the embedded nest is either an ancestor of this QueryOperation, (the
     * assumed default if not specified) or a sibling of it (which must be
     * specified)
     */
    if (firstInEmbeddingNest != nullptr) {
      returnErrIf(
          firstInEmbeddingNest->getInternalOpNo() > parent->getInternalOpNo() &&
              firstInEmbeddingNest->getParentOperation() != parent,
          QRY_NEST_NOT_SUPPORTED);
    }
  }

  return &op->m_interface;
}

const NdbQueryDef *NdbQueryBuilder::prepare(const Ndb *ndb) {
  const NdbQueryDefImpl *def = m_impl.prepare(ndb);
  return (def) ? &def->getInterface() : nullptr;
}

const NdbQueryDef *NdbQueryBuilder::prepare() { return prepare(nullptr); }

////////////////////////////////////////
// The (hidden) Impl of NdbQueryBuilder
////////////////////////////////////////

NdbQueryBuilderImpl::NdbQueryBuilderImpl()
    : m_interface(*this),
      m_error(),
      m_operations(0),
      m_operands(0),
      m_paramCnt(0),
      m_hasError(false),
      m_cteDefs(0),
      m_inCteSubtree(false),
      m_cteSubtreeStartOpIdx(0),
      m_currentCteId(0),
      m_completedCteSubtrees(0) {}

NdbQueryBuilderImpl::~NdbQueryBuilderImpl() {
  // Delete all operand and operator in Vector's
  for (Uint32 i = 0; i < m_operations.size(); ++i) {
    delete m_operations[i];
  }
  for (Uint32 i = 0; i < m_operands.size(); ++i) {
    delete m_operands[i];
  }
}

void NdbQueryBuilderImpl::setErrorCode(int aErrorCode) {
  assert(aErrorCode != 0);
  m_error.code = aErrorCode;
  m_hasError = true;
}

bool NdbQueryBuilderImpl::contains(const NdbQueryOperationDefImpl *opDef) {
  for (Uint32 i = 0; i < m_operations.size(); ++i) {
    if (m_operations[i] == opDef) return true;
  }
  return false;
}

const NdbQueryDefImpl *NdbQueryBuilderImpl::prepare(const Ndb *ndb) {
  if (hasError()) {
    return nullptr;
  }
  if (m_operations.size() == 0) {
    setErrorCode(QRY_HAS_ZERO_OPERATIONS);
    return nullptr;
  }

  int error;
  NdbQueryDefImpl *def =
      new NdbQueryDefImpl(ndb, m_operations, m_operands, m_cteDefs, error);
  m_operations.clear();
  m_operands.clear();
  m_cteDefs.clear();
  m_paramCnt = 0;

  returnErrIf(def == nullptr, Err_MemoryAlloc);
  if (unlikely(error != 0)) {
    delete def;
    setErrorCode(error);
    return nullptr;
  }

  if (doPrintQueryTree) {
    ndbout << "Query tree:" << endl;
    def->getQueryOperation(0U).printTree(
        0, NdbQueryOperationDefImpl::SiblingMask());
  }

  return def;
}

inline int NdbQueryBuilderImpl::takeOwnership(NdbQueryOperandImpl *operand) {
  if (unlikely(operand == nullptr)) {
    return Err_MemoryAlloc;
  } else if (unlikely(m_operands.push_back(operand) != 0)) {
    assert(errno == ENOMEM);
    delete operand;
    return Err_MemoryAlloc;
  }
  return 0;
}

inline int NdbQueryBuilderImpl::takeOwnership(
    NdbQueryOperationDefImpl *operation) {
  if (unlikely(operation == nullptr)) {
    return Err_MemoryAlloc;
  } else if (unlikely(m_operations.push_back(operation) != 0)) {
    assert(errno == ENOMEM);
    delete operation;
    return Err_MemoryAlloc;
  }
  return 0;
}

NdbQueryOperand *NdbQueryBuilderImpl::addOperand(NdbQueryOperandImpl *operand) {
  returnErrIf(takeOwnership(operand) != 0, Err_MemoryAlloc);
  return &operand->getInterface();
}

///////////////////////////////////
// The (hidden) Impl of NdbQueryDef
///////////////////////////////////
NdbQueryDefImpl::NdbQueryDefImpl(
    const Ndb *ndb, const Vector<NdbQueryOperationDefImpl *> &operations,
    const Vector<NdbQueryOperandImpl *> &operands,
    const Vector<CteDefInfo> &cteDefs,
    int &error)
    : m_interface(*this),
      m_operations(0),
      m_operands(0),
      m_hasAggregation(false),
      m_aggregateLeafOpNos(0) {
  if (m_operations.assign(operations) || m_operands.assign(operands) ||
      m_cteDefs.assign(cteDefs)) {
    // Failed to allocate memory in Vector::assign().
    error = Err_MemoryAlloc;
    return;
  }

  // Scan operations to find MAIN query aggregate leaves.
  // Skip CTE-embedded operations — their aggregation is handled
  // via the CTE definitions in KeyInfo, not the main agg program.
  for (Uint32 i = 0; i < m_operations.size(); i++) {
    if (m_operations[i]->isCteEmbedded()) continue;
    if (m_operations[i]->getType() == NdbQueryOperationDef::CteSubtree)
      continue;
    if (m_operations[i]->isAggregateLeaf()) {
      if (i == 0) {
        // Aggregate leaf must not be the root operation
        error = QRY_WRONG_OPERATION_TYPE;
        return;
      }
      m_hasAggregation = true;
      m_aggregateLeafOpNos.push_back(i);
    }
  }

  /* An aggregate query must use the scan protocol: DBTC's
   * JOIN_AGG_SETUP only exists on the SCAN_TABREQ path, so a
   * lookup-rooted (TCKEYREQ) aggregate query would reach DBSPJ with an
   * empty m_aggNodes and fail an ndbrequire in lookup_send (node
   * failure).  CTE compound queries always use the scan protocol
   * (see isScanQuery()), so only the no-CTE lookup-rooted case is
   * illegal.
   */
  if (m_hasAggregation && cteDefs.size() == 0 && m_operations.size() > 0 &&
      !m_operations[0]->isScanOperation()) {
    error = QRY_WRONG_OPERATION_TYPE;
    return;
  }

  // Set query-level aggregation flag for serialization.
  // Also set m_hasAggregation when CTEs exist (even without main agg leaves)
  // so that the KeyInfo section includes CTE definitions and JoinAggFlag is set.
  if (!m_hasAggregation && m_cteDefs.size() > 0) {
    m_hasAggregation = true;
  }
  if (m_hasAggregation) {
    const bool hasMainAggLeaves = (m_aggregateLeafOpNos.size() > 0);
    for (Uint32 i = 0; i < m_operations.size(); i++) {
      /* NI_AGGREGATE flag: set on CTE-embedded ops always (they have
       * their own aggregation via the CTE mechanism). Set on main query
       * ops only if the main query has aggregate leaves. Without this
       * distinction, DBSPJ's validateAggregateFlags rejects the
       * all-or-nothing check when main ops lack aggregation. */
      if (m_operations[i]->isCteEmbedded() ||
          m_operations[i]->getType() == NdbQueryOperationDef::CteSubtree ||
          hasMainAggLeaves) {
        m_operations[i]->m_queryHasAggregation = true;
      }
    }
  }

  DEB_CTE_API("NdbQueryDefImpl: %u ops, hasAgg=%d, numCtes=%u\n",
              m_operations.size(), (int)m_hasAggregation,
              (Uint32)m_cteDefs.size());
  for (Uint32 i = 0; i < m_operations.size(); i++) {
    DEB_CTE_API("  op[%u]: type=%d internalOpNo=%u isScan=%d isAggLeaf=%d\n",
                i, (int)m_operations[i]->getType(),
                m_operations[i]->getInternalOpNo(),
                (int)m_operations[i]->isScanOperation(),
                (int)m_operations[i]->isAggregateLeaf());
  }

  /* Grab first word, such that serialization of operation 0 will start from
   * offset 1, leaving space for the length field to be updated later
   */
  m_serializedDef.append(0);
  for (Uint32 i = 0; i < m_operations.size(); i++) {
    NdbQueryOperationDefImpl *op = m_operations[i];
    error = op->serializeOperation(ndb, m_serializedDef);
    if (unlikely(error != 0)) {
      return;
    }
  }

  // The tree length is a 16-bit field of the QueryTree header.
  if (unlikely(m_serializedDef.isMemoryExhausted())) {
    error = Err_MemoryAlloc;
    return;
  }
  if (unlikely(m_serializedDef.getSize() > 0xFFFF)) {
    error = QRY_DEFINITION_TOO_LARGE;
    return;
  }

  // Set length and number of nodes in tree.
  Uint32 cntLen;
  QueryTree::setCntLen(
      cntLen, m_operations[m_operations.size() - 1]->getInternalOpNo() + 1,
      m_serializedDef.getSize());
  m_serializedDef.put(0, cntLen);

#ifdef __TRACE_SERIALIZATION
  ndbout << "Serialized tree : ";
  for (Uint32 i = 0; i < m_serializedDef.getSize(); i++) {
    char buf[12];
    sprintf(buf, "%.8x", m_serializedDef.get(i));
    ndbout << buf << " ";
  }
  ndbout << endl;
#endif
}

NdbQueryDefImpl::~NdbQueryDefImpl() {
  // Release all NdbQueryOperations
  for (Uint32 i = 0; i < m_operations.size(); ++i) {
    delete m_operations[i];
  }
  for (Uint32 i = 0; i < m_operands.size(); ++i) {
    delete m_operands[i];
  }
}

const NdbQueryOperationDefImpl *NdbQueryDefImpl::getQueryOperation(
    const char *ident) const {
  if (ident == nullptr) return nullptr;

  Uint32 sz = m_operations.size();
  const NdbQueryOperationDefImpl *const *opDefs = m_operations.getBase();
  for (Uint32 i = 0; i < sz; i++, opDefs++) {
    const char *opName = (*opDefs)->getName();
    if (opName != nullptr && strcmp(opName, ident) == 0) return *opDefs;
  }
  return nullptr;
}

NdbQueryDef::QueryType NdbQueryDefImpl::getQueryType() const {
  if (!m_operations[0]->isScanOperation()) return NdbQueryDef::LookupQuery;

  for (Uint32 i = 1; i < m_operations.size(); ++i) {
    if (m_operations[i]->isScanOperation()) return NdbQueryDef::MultiScanQuery;
  }
  return NdbQueryDef::SingleScanQuery;
}

////////////////////////////////////////////////////////////////
// The (hidden) Impl of NdbQueryOperand (w/ various subclasses)
////////////////////////////////////////////////////////////////

/* Implicit typeconversion between related datatypes: */
int NdbInt64ConstOperandImpl::convertUint8() {
  if (unlikely(m_value < 0 || m_value > 0xFF)) return QRY_NUM_OPERAND_RANGE;
  m_converted.val.uint8 = (Uint8)m_value;
  m_converted.len = static_cast<Uint32>(sizeof(m_converted.val.uint8));
  return 0;
}
int NdbInt64ConstOperandImpl::convertInt8() {
  if (unlikely(m_value < -0x80L || m_value > 0x7F))
    return QRY_NUM_OPERAND_RANGE;
  m_converted.val.int8 = (Int8)m_value;
  m_converted.len = static_cast<Uint32>(sizeof(m_converted.val.int8));
  return 0;
}
int NdbInt64ConstOperandImpl::convertUint16() {
  if (unlikely(m_value < 0 || m_value > 0xFFFF)) return QRY_NUM_OPERAND_RANGE;
  m_converted.val.uint16 = (Uint16)m_value;
  m_converted.len = static_cast<Uint32>(sizeof(m_converted.val.uint16));
  return 0;
}
int NdbInt64ConstOperandImpl::convertInt16() {
  if (unlikely(m_value < -0x8000L || m_value > 0x7FFF))
    return QRY_NUM_OPERAND_RANGE;
  m_converted.val.int16 = (Int16)m_value;
  m_converted.len = static_cast<Uint32>(sizeof(m_converted.val.int16));
  return 0;
}
int NdbInt64ConstOperandImpl::convertUint24() {
  if (unlikely(m_value < 0 || m_value > 0xFFFFFF)) return QRY_NUM_OPERAND_RANGE;
  m_converted.val.uint32 = (Uint32)m_value;
  m_converted.len = static_cast<Uint32>(sizeof(m_converted.val.uint32));
  return 0;
}
int NdbInt64ConstOperandImpl::convertInt24() {
  if (unlikely(m_value < -0x800000L || m_value > 0x7FFFFF))
    return QRY_NUM_OPERAND_RANGE;
  m_converted.val.int32 = (Int32)m_value;
  m_converted.len = static_cast<Uint32>(sizeof(m_converted.val.int32));
  return 0;
}
int NdbInt64ConstOperandImpl::convertUint32() {
  if (unlikely(m_value < 0 || m_value > 0xFFFFFFFF))
    return QRY_NUM_OPERAND_RANGE;
  m_converted.val.uint32 = (Uint32)m_value;
  m_converted.len = static_cast<Uint32>(sizeof(m_converted.val.uint32));
  return 0;
}
int NdbInt64ConstOperandImpl::convertInt32() {
  if (unlikely(m_value < -((Int64)0x80000000L) || m_value > 0x7FFFFFFF))
    return QRY_NUM_OPERAND_RANGE;
  m_converted.val.int32 = (Int32)m_value;
  m_converted.len = static_cast<Uint32>(sizeof(m_converted.val.int32));
  return 0;
}
int NdbInt64ConstOperandImpl::convertInt64() {
  m_converted.val.int64 = m_value;
  m_converted.len = static_cast<Uint32>(sizeof(m_converted.val.int64));
  return 0;
}
int NdbInt64ConstOperandImpl::convertUint64() {
  m_converted.val.uint64 = (Uint64)m_value;
  m_converted.len = static_cast<Uint32>(sizeof(m_converted.val.uint64));
  return 0;
}

int NdbDoubleConstOperandImpl::convertFloat() {
  m_converted.val.flt = (float)m_value;
  m_converted.len = static_cast<Uint32>(sizeof(m_converted.val.flt));
  return 0;
}
int NdbDoubleConstOperandImpl::convertDouble() {
  m_converted.val.dbl = m_value;
  m_converted.len = static_cast<Uint32>(sizeof(m_converted.val.dbl));
  return 0;
}

int NdbCharConstOperandImpl::convertChar() {
  Uint32 len = m_column->getLength();
  Uint32 srclen = (m_value) ? static_cast<Uint32>(strlen(m_value)) : 0;
  if (unlikely(srclen > len)) {
    // TODO: Truncates: May silently remove trailing spaces:
    return QRY_CHAR_OPERAND_TRUNCATED;
    srclen = len;
  }

  char *dst = m_converted.getCharBuffer(len);
  if (unlikely(dst == nullptr)) return Err_MemoryAlloc;

  memcpy(dst, m_value, srclen);
  if (unlikely(srclen < len)) {
    memset(dst + srclen, ' ', len - srclen);
  }
  return 0;
}  // NdbCharConstOperandImpl::convertChar

int NdbCharConstOperandImpl::convertVChar() {
  Uint32 maxlen = m_column->getLength();
  Uint32 len = (m_value) ? static_cast<Uint32>(strlen(m_value)) : 0;
  if (unlikely(len > maxlen)) {
    // TODO: Truncates: May silently remove trailing spaces:
    return QRY_CHAR_OPERAND_TRUNCATED;
    len = maxlen;
  }

  // RonDB: the converted value is the column's wire format, length
  // prefix included, as NdbGenericConstOperandImpl produces it; bound and
  // key patterns and the root KEYINFO (serializeConstOp) all send it as
  // is.
  char *dst = m_converted.getCharBuffer(len + 1);
  if (unlikely(dst == nullptr)) return Err_MemoryAlloc;

  *(Uint8 *)dst++ = (Uint8)len;
  memcpy(dst, m_value, len);
  return 0;
}  // NdbCharConstOperandImpl::convertVChar

/**
 * GenericConst is 'raw data' with minimal type checking and conversion
 * capability.
 */
int NdbGenericConstOperandImpl::convert2ColumnType() {
  Uint32 len = m_len;
  Uint32 maxSize = m_column->getSizeInBytes();

  char *dst = nullptr;

  if (likely(m_column->m_arrayType == NDB_ARRAYTYPE_FIXED)) {
    if (unlikely(len != maxSize)) return QRY_OPERAND_HAS_WRONG_TYPE;

    dst = m_converted.getCharBuffer(len);
    if (unlikely(dst == nullptr)) return Err_MemoryAlloc;
  } else if (m_column->m_arrayType == NDB_ARRAYTYPE_SHORT_VAR) {
    if (unlikely(len + 1 > maxSize)) return QRY_CHAR_OPERAND_TRUNCATED;

    dst = m_converted.getCharBuffer(len + 1);
    if (unlikely(dst == nullptr)) return Err_MemoryAlloc;

    *(Uint8 *)dst++ = (Uint8)len;
  } else if (m_column->m_arrayType == NDB_ARRAYTYPE_MEDIUM_VAR) {
    if (unlikely(len + 2 > maxSize)) return QRY_CHAR_OPERAND_TRUNCATED;

    dst = m_converted.getCharBuffer(len + 2);
    if (unlikely(dst == nullptr)) return Err_MemoryAlloc;

    *(Uint8 *)dst++ = (Uint8)(len & 0xFF);
    *(Uint8 *)dst++ = (Uint8)(len >> 8);
  } else {
    assert(0);
  }

  memcpy(dst, m_value, len);
  return 0;
}  // NdbGenericConstOperandImpl::convert2ColumnType

int NdbConstOperandImpl::convert2ColumnType() {
  switch (m_column->getType()) {
    case NdbDictionary::Column::Tinyint:
      return convertInt8();
    case NdbDictionary::Column::Tinyunsigned:
      return convertUint8();
    case NdbDictionary::Column::Smallint:
      return convertInt16();
    case NdbDictionary::Column::Smallunsigned:
      return convertUint16();
    case NdbDictionary::Column::Mediumint:
      return convertInt24();
    case NdbDictionary::Column::Mediumunsigned:
      return convertUint24();
    case NdbDictionary::Column::Int:
      return convertInt32();
    case NdbDictionary::Column::Unsigned:
      return convertUint32();
    case NdbDictionary::Column::Bigint:
      return convertInt64();
    case NdbDictionary::Column::Bigunsigned:
      return convertUint64();
    case NdbDictionary::Column::Float:
      return convertFloat();
    case NdbDictionary::Column::Double:
      return convertDouble();

    case NdbDictionary::Column::Decimal:
      return convertDec();
    case NdbDictionary::Column::Decimalunsigned:
      return convertUDec();

    case NdbDictionary::Column::Char:
      return convertChar();
    case NdbDictionary::Column::Varchar:
      return convertVChar();
    case NdbDictionary::Column::Longvarchar:
      return convertLVChar();
    case NdbDictionary::Column::Binary:
      return convertBin();
    case NdbDictionary::Column::Varbinary:
      return convertVBin();
    case NdbDictionary::Column::Longvarbinary:
      return convertLVBin();
    case NdbDictionary::Column::Bit:
      return convertBit();

    case NdbDictionary::Column::Date:
      return convertDate();
    case NdbDictionary::Column::Time:
      return convertTime();
    case NdbDictionary::Column::Datetime:
      return convertDatetime();
    case NdbDictionary::Column::Timestamp:
      return convertTimestamp();
    case NdbDictionary::Column::Year:
      return convertYear();

    // Type conversion intentionally not supported (yet)
    case NdbDictionary::Column::Olddecimal:
    case NdbDictionary::Column::Olddecimalunsigned:
    case NdbDictionary::Column::Blob:
    case NdbDictionary::Column::Text:
      [[fallthrough]];

    default:
    case NdbDictionary::Column::Undefined:
      return QRY_OPERAND_HAS_WRONG_TYPE;
  }

  return 0;
}  // NdbConstOperandImpl::convert2ColumnType

int NdbConstOperandImpl::bindOperand(const NdbColumnImpl &column,
                                     NdbQueryOperationDefImpl &operation) {
  const int error = NdbQueryOperandImpl::bindOperand(column, operation);
  if (unlikely(error)) return error;

  return convert2ColumnType();
}

int NdbLinkedOperandImpl::bindOperand(const NdbColumnImpl &column,
                                      NdbQueryOperationDefImpl &operation) {
  const NdbColumnImpl &parentColumn = getParentColumn();

  if (unlikely(column.m_type != parentColumn.m_type ||
               column.m_precision != parentColumn.m_precision ||
               column.m_scale != parentColumn.m_scale ||
               column.m_length != parentColumn.m_length ||
               column.m_cs != parentColumn.m_cs))
    return QRY_OPERAND_HAS_WRONG_TYPE;  // Incompatible datatypes

  if (unlikely(column.m_type == NdbDictionary::Column::Blob ||
               column.m_type == NdbDictionary::Column::Text))
    return QRY_OPERAND_HAS_WRONG_TYPE;  // BLOB/CLOB datatypes intentionally not
                                        // supported

  // TODO: Allow and autoconvert compatible datatypes

  // Register parent/child operation relations
  const int error = operation.linkWithParent(&this->m_parentOperation);
  if (unlikely(error)) return error;

  return NdbQueryOperandImpl::bindOperand(column, operation);
}

int NdbParamOperandImpl::bindOperand(const NdbColumnImpl &column,
                                     NdbQueryOperationDefImpl &operation) {
  if (unlikely(column.m_type == NdbDictionary::Column::Blob ||
               column.m_type == NdbDictionary::Column::Text))
    return QRY_OPERAND_HAS_WRONG_TYPE;  // BLOB/CLOB datatypes intentionally not
                                        // supported

  const int res = operation.addParamRef(this);
  if (unlikely(res != 0)) {
    return res;
  }
  return NdbQueryOperandImpl::bindOperand(column, operation);
}

/////////////////////////////////////////////////////////////////
// The (hidden) Impl of NdbQueryOperation (w/ various subclasses)
///////////////////////>/////////////////////////////////////////

NdbQueryLookupOperationDefImpl::NdbQueryLookupOperationDefImpl(
    const NdbTableImpl &table, const NdbQueryOperand *const keys[],
    const NdbQueryOptionsImpl &options, const char *ident, Uint32 opNo,
    Uint32 internalOpNo, int &error)
    : NdbQueryOperationDefImpl(table, options, ident, opNo, internalOpNo,
                               error),
      m_interface(*this) {
  int i;
  for (i = 0; i < MAX_ATTRIBUTES_IN_INDEX; ++i) {
    if (keys[i] == nullptr) break;
    m_keys[i] = &keys[i]->getImpl();
  }
  /* i == 0 is legal for a single-row CTE lookupCte existence probe
   * (zero key operands, cte_single_row_kernel_plan.md); real-table
   * lookups are pre-validated to carry >= 1 key by their builders. */
  assert(keys[i] == nullptr);
  m_keys[i] = nullptr;
}

NdbQueryIndexScanOperationDefImpl::NdbQueryIndexScanOperationDefImpl(
    const NdbIndexImpl &index, const NdbTableImpl &table,
    const NdbQueryIndexBound *const bounds[], Uint32 noOfBounds,
    const NdbQueryOptionsImpl &options, const char *ident, Uint32 opNo,
    Uint32 internalOpNo, int &error)
    : NdbQueryScanOperationDefImpl(table, options, ident, opNo, internalOpNo,
                                   error),
      m_interface(*this),
      m_index(index),
      // Sized up front: no allocation unless multi-range.
      m_extraRanges(noOfBounds > 1 ? noOfBounds - 1 : 0),
      m_rangeOperands(noOfBounds > 1 ? 2 * (noOfBounds - 1) : 0,
                      noOfBounds > 1 ? 2 * (noOfBounds - 1) : 0),
      m_paramInPruneKey(false),
      m_prunedToOneFragment(false) {
  const NdbQueryIndexBound *const bound =
      (noOfBounds > 0) ? bounds[0] : nullptr;
  memset(&m_bound, 0, sizeof m_bound);
  if (bound != nullptr) {
    if (bound->m_low != nullptr) {
      int i;
      for (i = 0; bound->m_low[i] != nullptr; ++i) {
        assert(i < MAX_ATTRIBUTES_IN_INDEX);
        m_bound.low[i] = &bound->m_low[i]->getImpl();
      }
      m_bound.lowKeys = i;
    } else {
      m_bound.lowKeys = 0;
    }

    if (bound->m_high != nullptr) {
      int i;
      for (i = 0; bound->m_high[i] != nullptr; ++i) {
        assert(i < MAX_ATTRIBUTES_IN_INDEX);
        m_bound.high[i] = &bound->m_high[i]->getImpl();
      }
      m_bound.highKeys = i;
    } else {
      m_bound.highKeys = 0;
    }

    m_bound.lowIncl = bound->m_lowInclusive;
    m_bound.highIncl = bound->m_highInclusive;
  } else {
    m_bound.lowKeys = m_bound.highKeys = 0;
    m_bound.lowIncl = m_bound.highIncl = true;
  }

  // RonDB: ranges 1..n-1 of a multi-range bound, operands kept flat.
  for (Uint32 r = 1; r < noOfBounds; r++) {
    const NdbQueryIndexBound *const b = bounds[r];
    ExtraRange range;
    range.lowPos = m_rangeOperands.size();
    range.lowKeys = 0;
    for (; b->m_low != nullptr && b->m_low[range.lowKeys] != nullptr;
         range.lowKeys++) {
      assert(range.lowKeys < MAX_ATTRIBUTES_IN_INDEX);
      if (unlikely(m_rangeOperands.push_back(
                       &b->m_low[range.lowKeys]->getImpl()) != 0)) {
        error = Err_MemoryAlloc;
        return;
      }
    }
    range.highPos = m_rangeOperands.size();
    range.highKeys = 0;
    for (; b->m_high != nullptr && b->m_high[range.highKeys] != nullptr;
         range.highKeys++) {
      assert(range.highKeys < MAX_ATTRIBUTES_IN_INDEX);
      if (unlikely(m_rangeOperands.push_back(
                       &b->m_high[range.highKeys]->getImpl()) != 0)) {
        error = Err_MemoryAlloc;
        return;
      }
    }
    range.lowIncl = b->m_lowInclusive;
    range.highIncl = b->m_highInclusive;
    if (unlikely(m_extraRanges.push_back(range) != 0)) {
      error = Err_MemoryAlloc;
      return;
    }
  }
}

NdbQueryIndexScanOperationDefImpl::RangeBound
NdbQueryIndexScanOperationDefImpl::getRange(Uint32 r) const {
  RangeBound range;
  if (r == 0) {
    range.low = m_bound.low;
    range.high = m_bound.high;
    range.lowKeys = m_bound.lowKeys;
    range.highKeys = m_bound.highKeys;
    range.lowIncl = m_bound.lowIncl;
    range.highIncl = m_bound.highIncl;
  } else {
    // m_rangeOperands no longer grows once the c'tor is done.
    const ExtraRange &extra = m_extraRanges[r - 1];
    NdbQueryOperandImpl *const *const base =
        (m_rangeOperands.size() > 0) ? &m_rangeOperands[0] : nullptr;
    range.low = base + extra.lowPos;
    range.high = base + extra.highPos;
    range.lowKeys = extra.lowKeys;
    range.highKeys = extra.highKeys;
    range.lowIncl = extra.lowIncl;
    range.highIncl = extra.highIncl;
  }
  return range;
}

int NdbQueryIndexScanOperationDefImpl::bindRangeOperands(
    const RangeBound &range) {
  const Uint32 keyCount =
      (range.lowKeys > range.highKeys) ? range.lowKeys : range.highKeys;
  for (Uint32 i = 0; i < keyCount; i++) {
    const NdbColumnImpl &col = NdbColumnImpl::getImpl(*m_index.getColumn(i));
    NdbQueryOperandImpl *const low =
        (i < range.lowKeys) ? range.low[i] : nullptr;
    // An operand serving as both low and high value is bound once.
    NdbQueryOperandImpl *const high =
        (i < range.highKeys && range.high[i] != low) ? range.high[i]
                                                     : nullptr;
    NdbQueryOperandImpl *const operands[2] = {low, high};
    for (NdbQueryOperandImpl *operand : operands) {
      if (operand == nullptr) continue;
      // A constant shared by several ranges (an equality on a leading
      // column) is converted once: rebinding would convert it again.
      if (operand->getKind() == NdbQueryOperandImpl::Const &&
          operand->getColumn() == &col)
        continue;
      const int error = operand->bindOperand(col, *this);
      if (unlikely(error != 0)) return error;
    }
  }
  return 0;
}

int NdbQueryIndexScanOperationDefImpl::appendConstRange(
    Uint32Buffer &buffer, const RangeBound &range, Uint32 rangeNo) const {
  assert(rangeNo <= NdbIndexScanOperation::MaxRangeNo);
  const Uint32 startPos = buffer.getSize();
  const Uint32 keyCount =
      (range.lowKeys > range.highKeys) ? range.lowKeys : range.highKeys;
  for (Uint32 keyNo = 0; keyNo < keyCount; keyNo++) {
    // Same bound types as appendBoundPattern() / prepareIndexKeyInfo().
    const NdbQueryOperandImpl *values[2];
    Uint32 types[2];
    Uint32 cnt = 0;
    if (keyNo < range.lowKeys && keyNo < range.highKeys &&
        range.low[keyNo] == range.high[keyNo]) {
      values[cnt] = range.low[keyNo];
      types[cnt++] = NdbIndexScanOperation::BoundEQ;
    } else {
      if (keyNo < range.lowKeys) {
        values[cnt] = range.low[keyNo];
        types[cnt++] = range.lowIncl || keyNo + 1 < range.lowKeys
                           ? NdbIndexScanOperation::BoundLE
                           : NdbIndexScanOperation::BoundLT;
      }
      if (keyNo < range.highKeys) {
        values[cnt] = range.high[keyNo];
        types[cnt++] = range.highIncl || keyNo + 1 < range.highKeys
                           ? NdbIndexScanOperation::BoundGE
                           : NdbIndexScanOperation::BoundGT;
      }
    }
    for (Uint32 v = 0; v < cnt; v++) {
      assert(values[v]->getKind() == NdbQueryOperandImpl::Const);
      const NdbConstOperandImpl &constOp =
          *static_cast<const NdbConstOperandImpl *>(values[v]);
      // As appendBoundValue(): the index column number as attribute id,
      // the converted value (length-prefixed for variable-size columns).
      const AttributeHeader ah(keyNo, constOp.getSizeInBytes());
      buffer.append(types[v]);
      buffer.append(ah.m_value);
      buffer.appendBytes(constOp.getAddr(), constOp.getSizeInBytes());
    }
  }
  const Uint32 length = buffer.getSize() - startPos;
  if (unlikely(buffer.isMemoryExhausted())) return Err_MemoryAlloc;
  // scanIndex() refuses an empty range in a multi-range bound.
  assert(length > 0);
  if (unlikely(length == 0)) return QRY_MULTI_RANGE_BOUND;
  if (unlikely(length > 0xFFFF)) return QRY_DEFINITION_TOO_LARGE;
  buffer.put(startPos, buffer.get(startPos) | (length << 16) | (rangeNo << 4));
  return 0;
}

int NdbQueryIndexScanOperationDefImpl::checkPrunable(
    const Uint32Buffer &keyInfo, Uint32 shortestBound, bool intervalAllowed,
    bool &isPruned, bool &isInterval,
    Uint32 &hashValue) const  // 'hashValue' only defined if 'isPruned'
{
  /**
   * Determine if scan may be pruned to a single partition, or on a table
   * with partition hash fanout to the fanout interval of one base key:
   */
  isPruned = false;
  isInterval = false;
  const NdbRecord *const tableRecord = getTable().getDefaultRecord();
  const NdbRecord *const indexRecord = m_index.getDefaultRecord();
  const Uint32 fanout = getTable().m_base_partition_fanout;
  const bool fanoutTable = (fanout > 1);
  /**
   * This is the prefix (in number of fields) of the index key that will contain
   * all the distribution key fields, or on a fanout table the base key.
   */
  Uint32 prefixLength = indexRecord->m_min_distkey_prefix_length;

  if (fanoutTable) {
    /**
     * As NdbIndexScanOperation::setBound() does for a plain scan: the
     * rows of one base key are in the fanout fragments of its grouped
     * base hash, which DBTC scans with the interval flag. Only an index
     * whose first columns are the base-key columns, in key order.
     */
    prefixLength = getTable().m_base_partition_key_count;
    if (!intervalAllowed ||
        !index_has_base_partition_prefix(indexRecord, tableRecord,
                                         prefixLength)) {
      return 0;
    }
    if (shortestBound < prefixLength) {
      return 0;  // Bounds too short to contain the base key.
    }
  } else if (indexRecord->m_no_of_distribution_keys !=
             tableRecord->m_no_of_distribution_keys) {
    return 0;  // Index does not contain all fields in the distribution key.
  } else if (shortestBound < prefixLength) {
    // Bounds set on query instance are to short to contain full dist key.
    return 0;
  }
  // Bounds being part of query definitions should have been covered by
  // 'shortestBound' above
  assert((m_bound.lowKeys + m_bound.highKeys == 0) ||
         (m_bound.lowKeys >= prefixLength && m_bound.highKeys >= prefixLength));

  /**
   * The scan will be prunable if all upper and lower bound pairs are equal
   * for the prefix containing the distribution key, and if all bounds
   * give the same hash value for the distribution key.
   */
  Uint32 keyPos = 0;

  // Loop over all bounds.
  Uint32 boundNo = 0;
  while (keyPos < keyInfo.getSize()) {
    const Uint32 keyEnd = keyPos + (keyInfo.get(keyPos) >> 16);
    Ndb::Key_part_ptr distKey[NDB_MAX_NO_OF_ATTRIBUTES_IN_KEY + 1] = {
        {nullptr, 0}};

    // Loop over the fields in each bound.
    Uint32 keyPartNo = 0;
    Uint32 distKeyPartNo [[maybe_unused]] = 0;
    while (keyPos < keyEnd) {
      const NdbIndexScanOperation::BoundType type =
          static_cast<NdbIndexScanOperation::BoundType>(keyInfo.get(keyPos) &
                                                        0xF);
      const AttributeHeader attHead1(keyInfo.get(keyPos + 1));
      const Ndb::Key_part_ptr keyPart1 = {keyInfo.addr(keyPos + 2),
                                          attHead1.getByteSize()};

      keyPos += 1 + 1 + attHead1.getDataSize();  // Skip data read above.

      const NdbColumnImpl &column =
          NdbColumnImpl::getImpl(*m_index.getColumn(keyPartNo));

      switch (type) {
        case NdbIndexScanOperation::BoundEQ:
          break;
        case NdbIndexScanOperation::BoundGE:
        case NdbIndexScanOperation::BoundGT:
          /**
           * We have a one-sided limit for this field, which is part of
           * the prefix containing the distribution key. We thus cannot prune.
           */
          return 0;
        case NdbIndexScanOperation::BoundLE:
        case NdbIndexScanOperation::BoundLT:
          /**
           * If keyPart1 is a lower limit for this column, there may be an upper
           * limit also.
           */
          if (keyPos == keyEnd ||
              ((keyInfo.get(keyPos) & 0xF) != NdbIndexScanOperation::BoundGE &&
               (keyInfo.get(keyPos) & 0xF) != NdbIndexScanOperation::BoundGT)) {
            /**
             * We have a one-sided limit for this field, which is part of
             * the prefix containing the distribution key. We thus cannot prune.
             */
            return 0;
          } else  // There is an upper limit.
          {
            const AttributeHeader attHeadHigh(keyInfo.get(keyPos + 1));
            const Ndb::Key_part_ptr highKeyPart = {keyInfo.addr(keyPos + 2),
                                                   attHeadHigh.getByteSize()};

            keyPos +=
                1 + 1 + attHeadHigh.getDataSize();  // Skip data read above.

            /**
             * We must compare key parts in the prefix that contains the
             * distribution key. Even if subsequent parts should be different,
             * all matching tuples must have the same (distribution) hash.
             *
             * For example, assume there is a ordered index on {a, dist_key, b}.
             * Then any tuple in the range {a=c1, <dist key=c2>, b=c3} to
             * {a=c1, dist_key=c2, b=c4} will have dist_key=c2.
             * Then consider a range where fields before the distribution key
             * are different, e.g. {a=c6, <dist key=c7>, b=c8} to {a=c9, <dist
             * key=c7>, b=c8} then matching tuples can have any value for the
             * distribution key as long as c6 <= a <= c9, so there can be no
             * pruning.
             */
            assert(column.m_keyInfoPos < tableRecord->noOfColumns);
            const NdbRecord::Attr &recAttr =
                tableRecord->columns[column.m_keyInfoPos];
            /**
             * Shrunk varchars should already have been converted in
             * NdbQueryImpl::setBound(), so no need to deal with them here.
             * (See also bug#56853 and http://lists.mysql.com/commits/121387 .)
             */
            assert((recAttr.flags & NdbRecord::IsMysqldShrinkVarchar) == 0);
            const int res = (*recAttr.compare_function)(
                recAttr.charset_info, keyPart1.ptr, keyPart1.len,
                highKeyPart.ptr, highKeyPart.len);
            if (res != 0) {  // Not equal
              return 0;
            }
          }  // if (keyPos == keyEnd ||
          break;
        default:
          assert(false);
      }  // switch (type)

      if (fanoutTable) {
        // The base key is the index prefix, in key order: keep the value
        // for compute_base_hash_from_key_parts().
        assert(keyPartNo < prefixLength);
        distKey[keyPartNo] = keyPart1;
        distKeyPartNo++;
      } else if (getTable().m_columns[column.m_keyInfoPos]->m_distributionKey) {
        // If this field is part of the distribution key:
        // Keep the key value for later use by Ndb::computeHash.
        /* Find the proper place for this field in the distribution key.*/
        Ndb::Key_part_ptr *distKeyPtr = distKey;
        for (Uint32 i = 0; i < column.m_keyInfoPos; i++) {
          if (getTable().m_columns[i]->m_distributionKey) {
            distKeyPtr++;
          }
        }

        assert(distKeyPtr->len == 0 && distKeyPtr->ptr == nullptr);
        *distKeyPtr = keyPart1;
        distKeyPartNo++;
      }

      keyPartNo++;
      if (keyPartNo == prefixLength) {
        /**
         * Skip key parts after the prefix containing the distribution key,
         * as these do not affect prunability.
         */
        keyPos = keyEnd;
      }
    }  // while (keyPos < keyEnd)

    // hi/low are equal and prunable bounds.
    Uint32 newHashValue = 0;
    if (fanoutTable) {
      assert(distKeyPartNo == prefixLength);
      Uint32 xfrmbuf[MAX_KEY_SIZE_IN_WORDS * MAX_XFRM_MULTIPLY];
      const int error = compute_base_hash_from_key_parts(
          &getTable(), distKey, prefixLength, xfrmbuf, sizeof(xfrmbuf),
          &newHashValue);
      if (unlikely(error)) return error;
      newHashValue = (newHashValue / fanout) * fanout;  // Grouped base hash
    } else {
      assert(distKeyPartNo == tableRecord->m_no_of_distribution_keys);
      const int error =
          Ndb::computeHash(&newHashValue, &getTable(), distKey, nullptr, 0);
      if (unlikely(error)) return error;
    }

    if (boundNo == 0) {
      hashValue = newHashValue;
    } else if (hashValue != newHashValue) {
      /* This bound does not have the same hash value as the previous one.
       * So we make the pessimistic assumption that it will not hash to the
       * same node. (See also comments in
       * NdbScanOperation::getPartValueFromInfo()).
       */
      return 0;
    }

    boundNo++;
  }  // while (keyPos < keyInfo.getSize())

  isPruned = true;
  isInterval = fanoutTable;
  return 0;
}  // NdbQueryIndexScanOperationDefImpl::checkPrunable

NdbQueryOperationDefImpl::NdbQueryOperationDefImpl(
    const NdbTableImpl &table, const NdbQueryOptionsImpl &options,
    const char *ident, Uint32 opNo, Uint32 internalOpNo, int &error)
    : m_isPrepared(false),
      m_diskInChildProjection(false),
      m_isAggregateLeaf(options.hasAggregation()),
      m_queryHasAggregation(false),
      m_isCteEmbedded(false),
      m_table(table),
      m_ident(ident),
      m_opNo(opNo),
      m_internalOpNo(internalOpNo),
      m_options(options),
      m_parent(nullptr),
      m_children(0),
      m_firstUpper(m_options.m_firstUpper),
      m_firstInner(m_options.m_firstInner),
      m_params(0),
      m_spjProjection(0) {
  if (unlikely(m_internalOpNo >= NDB_SPJ_MAX_TREE_NODES)) {
    error = QRY_DEFINITION_TOO_LARGE;
    return;
  }
  if (m_options.m_parent != nullptr) {
    m_parent = m_options.m_parent;
    const int res = m_parent->addChild(this);
    if (unlikely(res != 0)) {
      error = res;
      return;
    }
  }  // else, ::linkWithParent() will assign 'm_parent'
}

int NdbQueryOperationDefImpl::addChild(NdbQueryOperationDefImpl *childOp) {
  for (Uint32 i = 0; i < m_children.size(); ++i) {
    if (m_children[i] == childOp) return 0;
  }
  if (likely(m_children.push_back(childOp) == 0)) {
    return 0;
  } else {
    assert(errno == ENOMEM);
    return Err_MemoryAlloc;
  }
}

void NdbQueryOperationDefImpl::removeChild(
    const NdbQueryOperationDefImpl *childOp) {
  for (unsigned i = 0; i < m_children.size(); ++i) {
    if (m_children[i] == childOp) {
      m_children.erase(i);
      return;
    }
  }
}

bool NdbQueryOperationDefImpl::isChildOf(
    const NdbQueryOperationDefImpl *parentOp) const {
  if (m_parent != nullptr) {
    if (this->m_parent == parentOp) {
#ifndef NDEBUG
      // Assert that parentOp also refer 'this' as a child.
      for (Uint32 j = 0; j < parentOp->getNoOfChildOperations(); j++) {
        if (&parentOp->getChildOperation(j) == this) return true;
      }
      assert(false);
#endif
      return true;
    }
    return m_parent->isChildOf(parentOp);
  }
  return false;
}

int NdbQueryOperationDefImpl::linkWithParent(
    NdbQueryOperationDefImpl *parentOp) {
  if (this->isChildOf(parentOp)) {
    // There should only be a single parent/child relationship registered.
    return 0;
  }

  if (m_parent != nullptr) {
    /**
     * Multiple parental relationship not allowed.
     * It is likely that the conflict is due to one of the
     * parents actually being a grand parent.
     * This can be resolved if existing parent actually was a grandparent.
     * Then register new parentOp as the real parent.
     */
    if (parentOp->isChildOf(m_parent)) {  // Remove existing grandparent linkage
                                          // being replaced by parentOp.
      m_parent->removeChild(this);
      m_parent = nullptr;
    } else {  // This is a real multiparent error.
      return QRY_MULTIPLE_PARENTS;
    }
  }
  m_parent = parentOp;
  parentOp->addChild(this);
  return 0;
}

// Register a linked reference to a column available from this operation
Uint32 NdbQueryOperationDefImpl::addColumnRef(const NdbColumnImpl *column,
                                              int &error) {
  Uint32 spjRef;
  for (spjRef = 0; spjRef < m_spjProjection.size(); ++spjRef) {
    if (m_spjProjection[spjRef] == column) return spjRef;
  }

  // Add column if not already available
  if (unlikely(m_spjProjection.push_back(column) != 0)) {
    assert(errno == ENOMEM);
    error = Err_MemoryAlloc;
    return ~0;
  }
  if (column->getStorageType() == NDB_STORAGETYPE_DISK) {
    m_diskInChildProjection = true;
  }
  return spjRef;
}

int NdbQueryOperationDefImpl::addParamRef(const NdbParamOperandImpl *param) {
  if (unlikely(m_params.push_back(param) != 0)) {
    assert(errno == ENOMEM);
    return Err_MemoryAlloc;
  }
  return 0;
}

/** This class is used for serializing sequences of 16 bit integers,
 * where the first 16 bit integer specifies the length of the sequence.
 */
class Uint16Sequence {
 public:
  explicit Uint16Sequence(Uint32Buffer &buffer, Uint32 size)
      : m_seq(nullptr), m_size(size), m_pos(0), m_finished(false) {
    m_seq = buffer.alloc(1 + size / 2);
    assert(size <= 0xFFFF);
    m_seq[0] = size;
  }

  ~Uint16Sequence() { assert(m_finished); }

  /** Add an item to the sequence.*/
  void append(Uint16 value) {
    assert(m_pos < m_size);
    assert(m_seq);
    m_pos++;
    if ((m_pos & 1) == 1) {
      m_seq[m_pos / 2] |= (value << 16);
    } else {
      m_seq[m_pos / 2] = value;
    }
  }

  /** End the sequence and pad possibly unused Int16 word at end. */
  void finish() {
    assert(m_pos == m_size);
    assert(!m_finished);
    m_finished = true;
    if (m_pos > 0) {
      if ((m_pos & 1) == 0) {
        m_seq[m_pos / 2] |= (0xBABE << 16);
      }
    }
  }

 private:
  /** Should not be copied.*/
  Uint16Sequence(Uint16Sequence &);
  /** Should not be assigned.*/
  Uint16Sequence &operator=(Uint16Sequence &);

  Uint32 *m_seq;        // Preallocated buffer to append Uint16's into
  const Uint32 m_size;  // Uint16 words available in m_seq
  Uint32 m_pos;         // Current Uint16 word to fill in
  bool m_finished;      // Debug assert of correct call convention
};

Uint32 NdbQueryOperationDefImpl::appendParentList(
    Uint32Buffer &serializedDef) const {
  if (getParentOperation() != nullptr) {
    Uint16Sequence parentSeq(serializedDef, 1);
    assert(getParentOperation()->getInternalOpNo() < getInternalOpNo());
    parentSeq.append(getParentOperation()->getInternalOpNo());
    parentSeq.finish();
    return DABits::NI_HAS_PARENT;
  }
  return 0;
}  // NdbQueryOperationDefImpl::appendParentList

/* Add the projection that should be send to the SPJ block such that
 * child operations can be instantiated.
 */
Uint32 NdbQueryOperationDefImpl::appendChildProjection(
    Uint32Buffer &serializedDef) const {
  Uint32 requestInfo = 0;
  if (m_spjProjection.size() > 0 || getNoOfChildOperations() > 0) {
    requestInfo |= DABits::NI_LINKED_ATTR;
    Uint16Sequence spjProjSeq(serializedDef, m_spjProjection.size());
    for (Uint32 i = 0; i < m_spjProjection.size(); i++) {
      spjProjSeq.append(m_spjProjection[i]->getColumnNo());
    }
    spjProjSeq.finish();

    if (m_diskInChildProjection) {
      requestInfo |= DABits::NI_LINKED_DISK;
    }
  }
  return requestInfo;
}  // NdbQueryOperationDefImpl::appendChildProjection

/** Used by NdbQueryOperationDefImpl::printTree() to print the arrows
 * that connect the tree nodes.
 */
static void printMargin(
    Uint32 depth, NdbQueryOperationDefImpl::SiblingMask hasMoreSiblingsMask,
    bool header) {
  if (depth > 0) {
    // Print vertical lines to the siblings of the ancestor nodes.
    for (Uint32 i = 0; i < depth - 1; i++) {
      if (hasMoreSiblingsMask.get(i + 1)) {
        ndbout << "|  ";
      } else {
        ndbout << "   ";
      }
    }
    if (header) {
      ndbout << "+->";
    } else if (hasMoreSiblingsMask.get(depth)) {
      ndbout << "|  ";
    } else {
      ndbout << "   ";
    }
  }
}

void NdbQueryOperationDefImpl::printTree(
    Uint32 depth, SiblingMask hasMoreSiblingsMask) const {
  // Print vertical line leading down to this node.
  SiblingMask firstLineMask = hasMoreSiblingsMask;
  firstLineMask.set(depth);
  printMargin(depth, firstLineMask, false);
  ndbout << endl;
  // Print +-> leading to this node.
  printMargin(depth, hasMoreSiblingsMask, true);
  ndbout << NdbQueryOperationDef::getTypeName(getType()) << endl;
  printMargin(depth, hasMoreSiblingsMask, false);
  // Print attributes.
  ndbout << " opNo: " << getOpNo() << " (internal: " << getInternalOpNo() << ")"
         << endl;
  printMargin(depth, hasMoreSiblingsMask, false);
  ndbout << " table: " << getTable().getName() << endl;
  if (getIndex() != nullptr) {
    printMargin(depth, hasMoreSiblingsMask, false);
    ndbout << " index: " << getIndex()->getName() << endl;
  }

  for (int childNo = 0; childNo < static_cast<int>(getNoOfChildOperations());
       childNo++) {
    if (childNo == 0) {
      /* For each child but the last one, use a mask with an extra bit set to
       * indicate that there are more siblings.
       */
      hasMoreSiblingsMask.set(depth + 1);
    }
    if (childNo == static_cast<int>(getNoOfChildOperations()) - 1) {
      // The last child has no more siblings.
      hasMoreSiblingsMask.clear(depth + 1);
    }
    getChildOperation(childNo).printTree(depth + 1, hasMoreSiblingsMask);
  }
}  // NdbQueryOperationDefImpl::printTree()

Uint32 NdbQueryLookupOperationDefImpl::appendKeyPattern(
    Uint32Buffer &serializedDef) const {
  Uint32 appendedPattern = 0;

  /**
   * Key value for root operation is constructed when query is instantiated with
   * NdbQueryOperationImpl::prepareIndexKeyInfo()
   */
  if (getOpNo() == 0) return 0;

  if (m_keys[0] != nullptr) {
    Uint32 startPos = serializedDef.getSize();
    serializedDef.append(
        0);  // Grab first word for length field, updated at end
    int paramCnt = 0;
    int keyNo = 0;
    const NdbQueryOperandImpl *key = m_keys[0];
    do {
      switch (key->getKind()) {
        case NdbQueryOperandImpl::Linked: {
          appendedPattern |= DABits::NI_KEY_LINKED;
          const NdbLinkedOperandImpl &linkedOp =
              *static_cast<const NdbLinkedOperandImpl *>(key);
          const NdbQueryOperationDefImpl *parent = getParentOperation();
          uint32 levels = 0;
          while (parent != &linkedOp.getParentOperation()) {
            if (parent->getType() ==
                NdbQueryOperationDef::UniqueIndexAccess)  // Represented with
                                                          // two nodes in
                                                          // QueryTree
              levels += 2;
            else
              levels += 1;
            parent = parent->getParentOperation();
            assert(parent != nullptr);
          }
          if (levels > 0) {
            serializedDef.append(QueryPattern::parent(levels));
          }
          serializedDef.append(QueryPattern::col(linkedOp.getLinkedColumnIx()));
          break;
        }
        case NdbQueryOperandImpl::Const: {
          appendedPattern |= DABits::NI_KEY_CONSTS;
          const NdbConstOperandImpl &constOp =
              *static_cast<const NdbConstOperandImpl *>(key);

          // No of words needed for storing the constant data.
          const Uint32 wordCount =
              AttributeHeader::getDataSize(constOp.getSizeInBytes());
          // Set type and length in words of key pattern field.
          serializedDef.append(QueryPattern::data(wordCount));
          serializedDef.appendBytes(constOp.getAddr(),
                                    constOp.getSizeInBytes());
          break;
        }
        case NdbQueryOperandImpl::Param: {
          appendedPattern |= DABits::NI_KEY_PARAMS;
          serializedDef.append(QueryPattern::param(paramCnt++));
          break;
        }
        default:
          assert(false);
      }
      key = m_keys[++keyNo];
    } while (key != nullptr);

    // Set total length of key pattern.
    Uint32 len = serializedDef.getSize() - startPos - 1;
    serializedDef.put(startPos, (paramCnt << 16) | (len));
  }

  return appendedPattern;
}  // NdbQueryLookupOperationDefImpl::appendKeyPattern

/**
 * CTE lookup key pattern override: uses P_ATTRINFO instead of P_COL
 * so that the expanded key includes the AttributeHeader. CTE hash
 * table keys are stored with headers; lookupGroup() does byte comparison.
 */
Uint32 NdbQueryCteLookupOperationDefImpl::appendKeyPattern(
    Uint32Buffer &serializedDef) const {
  Uint32 appendedPattern = 0;

  if (getOpNo() == 0) return 0;

  if (m_keys[0] != nullptr) {
    Uint32 startPos = serializedDef.getSize();
    serializedDef.append(0);  // Length field, updated at end
    int paramCnt = 0;
    int keyNo = 0;
    const NdbQueryOperandImpl *key = m_keys[0];
    do {
      switch (key->getKind()) {
        case NdbQueryOperandImpl::Linked: {
          appendedPattern |= DABits::NI_KEY_LINKED;
          const NdbLinkedOperandImpl &linkedOp =
              *static_cast<const NdbLinkedOperandImpl *>(key);
          const NdbQueryOperationDefImpl *parent = getParentOperation();
          uint32 levels = 0;
          while (parent != &linkedOp.getParentOperation()) {
            if (parent->getType() ==
                NdbQueryOperationDef::UniqueIndexAccess)
              levels += 2;
            else
              levels += 1;
            parent = parent->getParentOperation();
            assert(parent != nullptr);
          }
          if (levels > 0) {
            serializedDef.append(QueryPattern::parent(levels));
          }
          // P_ATTRINFO: includes AttributeHeader for CTE hash table match
          serializedDef.append(
              QueryPattern::attrInfo(linkedOp.getLinkedColumnIx()));
          break;
        }
        case NdbQueryOperandImpl::Const: {
          appendedPattern |= DABits::NI_KEY_CONSTS;
          const NdbConstOperandImpl &constOp =
              *static_cast<const NdbConstOperandImpl *>(key);
          const Uint32 wordCount =
              AttributeHeader::getDataSize(constOp.getSizeInBytes());
          /* CTE hash table keys include AttributeHeaders (written by
           * readAttributes during aggregation). Prepend an AttrHeader
           * for the bound column so the constant key matches the hash
           * table format — same as P_ATTRINFO does for linked keys. */
          const NdbColumnImpl *col = constOp.getColumn();
          if (col != nullptr) {
            AttributeHeader ah(col->m_attrId, constOp.getSizeInBytes());
            serializedDef.append(QueryPattern::data(1 + wordCount));
            serializedDef.append(ah.m_value);
          } else {
            serializedDef.append(QueryPattern::data(wordCount));
          }
          serializedDef.appendBytes(constOp.getAddr(),
                                    constOp.getSizeInBytes());
          break;
        }
        case NdbQueryOperandImpl::Param: {
          appendedPattern |= DABits::NI_KEY_PARAMS;
          serializedDef.append(QueryPattern::param(paramCnt++));
          break;
        }
        default:
          assert(false);
      }
      key = m_keys[++keyNo];
    } while (key != nullptr);

    Uint32 len = serializedDef.getSize() - startPos - 1;
    serializedDef.put(startPos, (paramCnt << 16) | (len));
  }

  return appendedPattern;
}  // NdbQueryCteLookupOperationDefImpl::appendKeyPattern

/**
 * Serialize QN_CTE_SUBTREE: 4-word header (len, requestInfo, cteId, numNodes).
 */
int NdbQueryCteSubtreeOperationDefImpl::serializeOperation(
    const Ndb * /*ndb*/, Uint32Buffer &serializedDef) {
  assert(!m_isPrepared);
  m_isPrepared = true;

  Uint32 startPos = serializedDef.getSize();
  serializedDef.alloc(QN_CteSubtreeNode::NodeSize);

  QN_CteSubtreeNode *node =
      reinterpret_cast<QN_CteSubtreeNode *>(serializedDef.addr(startPos));
  if (unlikely(node == nullptr)) {
    return Err_MemoryAlloc;
  }
  node->requestInfo = 0;
  node->cteId = m_cteId;
  node->numNodes = m_numNodes;
  QueryNode::setOpLen(node->len, QueryNode::QN_CTE_SUBTREE,
                      QN_CteSubtreeNode::NodeSize);
  return 0;
}

/**
 * The prune pattern item of the key value 'key': a P_COL of the parent's
 * linked column (P_PARENT first if it is not the parent's), the constant
 * as P_DATA, or a P_PARAM.
 */
Uint32 NdbQueryIndexScanOperationDefImpl::appendPruneValue(
    Uint32Buffer &serializedDef, const NdbQueryOperandImpl *key,
    int &paramCnt) {
  Uint32 appendedPattern = 0;
  switch (key->getKind()) {
    case NdbQueryOperandImpl::Linked: {
      appendedPattern |= QN_ScanFragNode::SF_PRUNE_LINKED;
      const NdbLinkedOperandImpl &linkedOp =
          *static_cast<const NdbLinkedOperandImpl *>(key);
      const NdbQueryOperationDefImpl *parent = getParentOperation();
      uint32 levels = 0;
      while (parent != &linkedOp.getParentOperation()) {
        if (parent->getType() ==
            NdbQueryOperationDef::UniqueIndexAccess)  // Represented with
                                                      // two nodes in
                                                      // QueryTree
          levels += 2;
        else
          levels += 1;
        parent = parent->getParentOperation();
        assert(parent != nullptr);
      }
      if (levels > 0) {
        serializedDef.append(QueryPattern::parent(levels));
      }
      serializedDef.append(QueryPattern::col(linkedOp.getLinkedColumnIx()));
      break;
    }
    case NdbQueryOperandImpl::Const: {
      //          appendedPattern |= QN_ScanFragNode::SF_PRUNE_CONST;
      const NdbConstOperandImpl &constOp =
          *static_cast<const NdbConstOperandImpl *>(key);

      // No of words needed for storing the constant data.
      const Uint32 wordCount =
          AttributeHeader::getDataSize(constOp.getSizeInBytes());
      // Set type and length in words of key pattern field.
      serializedDef.append(QueryPattern::data(wordCount));
      serializedDef.appendBytes(constOp.getAddr(), constOp.getSizeInBytes());
      break;
    }
    case NdbQueryOperandImpl::Param:
      appendedPattern |= QN_ScanFragNode::SF_PRUNE_PARAMS;
      m_paramInPruneKey = true;
      serializedDef.append(QueryPattern::param(paramCnt++));
      break;
    default:
      assert(false);
  }
  return appendedPattern;
}

Uint32 NdbQueryIndexScanOperationDefImpl::appendPrunePattern(
    Uint32Buffer &serializedDef, Uint32 minDbNodeVer) {
  Uint32 appendedPattern = 0;
  m_prunedToOneFragment = false;

  /**
   * Bound value for root operation is constructed when query is instantiated
   * with NdbQueryOperationImpl::prepareIndexKeyInfo()
   */
  if (getOpNo() == 0) return 0;

  /*
   * RonDB: the prune pattern is built from range 0 only; the ranges of a
   * multi-range bound may hash to different fragments, so it is never
   * pruned.
   */
  if (getNoOfRanges() > 1) return 0;

  if (m_bound.lowKeys == 0 && m_bound.highKeys == 0) return 0;

  const NdbRecord *const tableRecord = getTable().getDefaultRecord();
  const NdbRecord *const indexRecord = m_index.getDefaultRecord();

  if (getTable().m_base_partition_fanout > 1) {
    /*
     * Partition hash fanout (RONDB-1074): the rows of one base key are in
     * the fanout fragments of its grouped base hash. The prune pattern
     * holds the base-key columns, in key order, and SF_PRUNE_INTERVAL has
     * DBSPJ scan the fragments of that interval (DbspjMain.cpp,
     * computeBasePartitionHash). As for a root scan (checkPrunable), only
     * an index whose first columns are the base-key columns, bound equal
     * on all of them. A data node without SF_PRUNE_INTERVAL drops a prune
     * key on a fanout table, so the flag is sent only when every data
     * node supports it; without it the child scans every fragment, which
     * is correct.
     */
    if (!ndbd_support_spj_fanout_prune(minDbNodeVer)) return 0;
    const Uint32 baseKeys = getTable().m_base_partition_key_count;
    if (!index_has_base_partition_prefix(indexRecord, tableRecord,
                                         baseKeys)) {
      return 0;
    }
    if (m_bound.lowKeys < baseKeys || m_bound.highKeys < baseKeys) {
      return 0;  // Bounds too short to contain the base key.
    }
    for (Uint32 keyNo = 0; keyNo < baseKeys; keyNo++) {
      if (m_bound.low[keyNo] != m_bound.high[keyNo]) return 0;
    }

    int paramCnt = 0;
    const Uint32 startPos = serializedDef.getSize();
    serializedDef.append(0);  // Grab first word for length field, set below
    for (Uint32 keyNo = 0; keyNo < baseKeys; keyNo++) {
      appendedPattern |=
          appendPruneValue(serializedDef, m_bound.low[keyNo], paramCnt);
    }
    const Uint32 len = serializedDef.getSize() - startPos - 1;
    serializedDef.put(startPos, (paramCnt << 16) | (len));
    appendedPattern |= QN_ScanFragNode::SF_PRUNE_PATTERN |
                       QN_ScanFragNode::SF_PRUNE_INTERVAL;
    return appendedPattern;
  }

  if (indexRecord->m_no_of_distribution_keys !=
      tableRecord->m_no_of_distribution_keys) {
    return 0;  // Index does not contain all fields in the distribution key.
  }

  /**
   * This is the prefix (in number of fields) of the index key that will
   * contain all the distribution key fields.
   */
  Uint32 distKeys = indexRecord->m_min_distkey_prefix_length;
  if (m_bound.lowKeys < distKeys || m_bound.highKeys < distKeys) {
    // Bounds set on query definition are to short to contain full dist key.
    return 0;
  }

  /* All low/high bounds should be defined equal within the 'distKey' */
  for (unsigned keyNo = 0; keyNo < distKeys; keyNo++) {
    if (m_bound.low[keyNo] != m_bound.high[keyNo]) return 0;
  }

  {
    int paramCnt = 0;
    Uint32 startPos = serializedDef.getSize();
    serializedDef.append(
        0);  // Grab first word for length field, updated at end

    for (unsigned i = 0; i < indexRecord->distkey_index_length; i++) {
      const unsigned keyNo = indexRecord->distkey_indexes[i];
      assert(keyNo < indexRecord->noOfColumns);
      const NdbRecord::Attr &indexAttr = indexRecord->columns[keyNo];
      assert(indexAttr.flags & NdbRecord::IsDistributionKey);
      assert(indexAttr.index_attrId < m_bound.lowKeys);
      const NdbQueryOperandImpl *key = m_bound.low[indexAttr.index_attrId];
      appendedPattern |= appendPruneValue(serializedDef, key, paramCnt);
    }

    // Set total length of bound pattern.
    Uint32 len = serializedDef.getSize() - startPos - 1;
    serializedDef.put(startPos, (paramCnt << 16) | (len));
    appendedPattern |= QN_ScanFragNode::SF_PRUNE_PATTERN;
    // One fragment for each parent row (a fanout table returned above).
    m_prunedToOneFragment = true;
  }
  return appendedPattern;
}  // NdbQueryIndexScanOperationDefImpl::appendPrunePattern

Uint32 NdbQueryIndexScanOperationDefImpl::appendBoundValue(
    Uint32Buffer &serializedDef, NdbIndexScanOperation::BoundType type,
    const NdbQueryOperandImpl *value, Uint32 keyNo, int &paramCnt) const {
  Uint32 appendedPattern = 0;

  // Append BoundType as a constant value
  serializedDef.append(QueryPattern::data(1));
  serializedDef.append(type);

  switch (value->getKind()) {
    case NdbQueryOperandImpl::Linked: {
      appendedPattern |= DABits::NI_KEY_LINKED;
      const NdbLinkedOperandImpl &linkedOp =
          *static_cast<const NdbLinkedOperandImpl *>(value);
      const NdbQueryOperationDefImpl *parent = getParentOperation();
      uint32 levels = 0;
      while (parent != &linkedOp.getParentOperation()) {
        if (parent->getType() ==
            NdbQueryOperationDef::UniqueIndexAccess)  // Represented with two
                                                      // nodes in QueryTree
          levels += 2;
        else
          levels += 1;
        parent = parent->getParentOperation();
        assert(parent != nullptr);
      }
      if (levels > 0) {
        serializedDef.append(QueryPattern::parent(levels));
      }
      //    serializedDef.append(QueryPattern::col(linkedOp.getLinkedColumnIx()));
      serializedDef.append(QueryPattern::attrInfo(
          linkedOp.getLinkedColumnIx()));  // col w/ AttributeHeader
      break;
    }
    case NdbQueryOperandImpl::Const: {
      appendedPattern |= DABits::NI_KEY_CONSTS;
      const NdbConstOperandImpl &constOp =
          *static_cast<const NdbConstOperandImpl *>(value);

      // Build the AttributeHeader for the const value, stamping the index
      // column number ('keyNo') as the attribute id.  SPJ re-stamps the same
      // id via Dbspj::scanFrag_fixupBound() for parent-row driven child
      // scans, but a CTE-materialization root scan is not parent driven and
      // never gets renumbered — so a multi-column bound must carry correct,
      // distinct attribute ids here, or DBTUX rejects it as a duplicate
      // (error 4259, "Invalid set of range scan bounds").
      AttributeHeader ah(keyNo, constOp.getSizeInBytes());

      // Constant is then appended as AttributeHeader + const-value
      serializedDef.append(QueryPattern::data(1 + ah.getDataSize()));
      serializedDef.append(ah.m_value);
      serializedDef.appendBytes(constOp.getAddr(), constOp.getSizeInBytes());
      break;
    }
    case NdbQueryOperandImpl::Param: {
      appendedPattern |= DABits::NI_KEY_PARAMS;
      //    serializedDef.append(QueryPattern::param(paramCnt++));
      serializedDef.append(QueryPattern::paramHeader(paramCnt++));
      break;
    }
    default:
      assert(false);
  }

  return appendedPattern;
}  // NdbQueryIndexScanOperationDefImpl::appendBoundValue

/**
 * Append the complete patterns for hi & low bound for an index range scan.
 * Each bound may consist of multiple values which in turn are
 * added with NdbQueryIndexScanOperationDefImpl::appendBoundPattern()
 */
Uint32 NdbQueryIndexScanOperationDefImpl::appendBoundPattern(
    Uint32Buffer &serializedDef) const {
  Uint32 appendedPattern = 0;

  /**
   * Bound value for root operation is constructed when query is instantiated
   * with NdbQueryOperationImpl::prepareIndexKeyInfo()
   */
  if (getOpNo() == 0) return 0;

  if (getNoOfRanges() > 1) {
    /**
     * RonDB: a multi-range bound (constants only, no parent) is a fixed
     * key: one P_DATA block per range holding its KEYINFO words, the
     * first word stamped with the range length and number.  DBSPJ copies
     * P_DATA verbatim into the key (Dbspj::expand), and DBLQH scans the
     * ranges one after the other (Dblqh::copyNextRange).  One range is
     * bounded by the key size (far below a P_DATA block's 0xFFFF words);
     * a bound pattern over 0xFFFF words makes the node exceed 0xFFFF
     * words, which serializeOperation() refuses, and memory exhaustion is
     * caught by NdbQueryDefImpl.
     */
    const Uint32 startPos = serializedDef.getSize();
    serializedDef.append(0);  // Length of the bound pattern, set below
    for (Uint32 r = 0; r < getNoOfRanges(); r++) {
      const Uint32 dataPos = serializedDef.getSize();
      serializedDef.append(0);  // P_DATA header, set below
      const int error = appendConstRange(serializedDef, getRange(r), r);
      if (unlikely(error != 0)) {
        assert(error == Err_MemoryAlloc);
        return DABits::NI_KEY_CONSTS;
      }
      serializedDef.put(
          dataPos, QueryPattern::data(serializedDef.getSize() - dataPos - 1));
    }
    const Uint32 len = serializedDef.getSize() - startPos - 1;
    serializedDef.put(startPos, len & 0xFFFF);
    return DABits::NI_KEY_CONSTS;
  }

  if (m_bound.lowKeys > 0 || m_bound.highKeys > 0) {
    int paramCnt = 0;
    Uint32 startPos = serializedDef.getSize();
    serializedDef.append(
        0);  // Grab first word for length field, updated at end

    const uint key_count = (m_bound.lowKeys >= m_bound.highKeys)
                               ? m_bound.lowKeys
                               : m_bound.highKeys;

    for (uint keyNo = 0; keyNo < key_count; ++keyNo) {
      NdbIndexScanOperation::BoundType bound_type;

      /* If upper and lower limits are equal, a single BoundEQ is sufficient */
      if (keyNo < m_bound.lowKeys && keyNo < m_bound.highKeys &&
          m_bound.low[keyNo] == m_bound.high[keyNo]) {
        /* Inclusive if defined, or matching rows can include this value */
        bound_type = NdbIndexScanOperation::BoundEQ;

        appendedPattern |= appendBoundValue(serializedDef, bound_type,
                                            m_bound.low[keyNo], keyNo, paramCnt);

      } else {
        /* If key is part of lower bound */
        if (keyNo < m_bound.lowKeys) {
          /* Inclusive if defined, or matching rows can include this value */
          bound_type = m_bound.lowIncl || keyNo + 1 < m_bound.lowKeys
                           ? NdbIndexScanOperation::BoundLE
                           : NdbIndexScanOperation::BoundLT;

          appendedPattern |= appendBoundValue(serializedDef, bound_type,
                                              m_bound.low[keyNo], keyNo,
                                              paramCnt);
        }

        /* If key is part of upper bound */
        if (keyNo < m_bound.highKeys) {
          /* Inclusive if defined, or matching rows can include this value */
          bound_type = m_bound.highIncl || keyNo + 1 < m_bound.highKeys
                           ? NdbIndexScanOperation::BoundGE
                           : NdbIndexScanOperation::BoundGT;

          appendedPattern |= appendBoundValue(serializedDef, bound_type,
                                              m_bound.high[keyNo], keyNo,
                                              paramCnt);
        }
      }
    }  // for 'all bound values'

    // Set total length of bound pattern.
    Uint32 len = serializedDef.getSize() - startPos - 1;
    serializedDef.put(startPos, (paramCnt << 16) | (len));
  }

  return appendedPattern;
}  // NdbQueryIndexScanOperationDefImpl::appendBoundPattern

/**
 * Append the pattern required to construct the interpreter parameters
 * to be appended to the attrInfo in cases where interpreter instructions
 * refer such parameters.
 */
Uint32 NdbQueryOperationDefImpl::appendParamConstructor(
    Uint32Buffer &serializedDef) const {
  const Vector<const NdbQueryOperandImpl *> &interpretedParams =
      getInterpretedParams();
  const Vector<const NdbLinkedOperandImpl *> &linkedProj =
      m_options.getLinkedProjection();

  const Uint32 paramSize = interpretedParams.size();
  const Uint32 linkedSize = linkedProj.size();
  if (paramSize == 0 && linkedSize == 0) return 0;

  const Uint32 startPos = serializedDef.getSize();
  serializedDef.append(0);  // Grab first word for length field, updated at end

  /**
   * The interpretedParams consist of a set of NdbLinkedOperand's which
   * describes which ancestor operation (level) and the columnIx the param
   * value should be constructed from. This is the same way we encode how
   * lookup-keys, index-bounds and prune-keys are constructed.
   * (Also reuse the same SPJ code for constructing these items)
   *
   * The linkedProjection contains additional parent columns needed by the
   * aggregation program (e.g., GROUP BY on a parent column).  These are
   * appended after the interpreted params in the same P_ATTRINFO pattern.
   */
  auto appendLinkedOperand = [&](const NdbLinkedOperandImpl *param) {
    const NdbQueryOperationDefImpl *parent = getParentOperation();

    Uint32 levels = 0;
    if (getType() == NdbQueryOperationDef::UniqueIndexAccess) levels++;

    while (parent != &param->getParentOperation())  // Is a grandparent
    {
      if (parent->getType() == NdbQueryOperationDef::UniqueIndexAccess)
        // Represented with two nodes in QueryTree
        levels += 2;
      else
        levels += 1;

      parent = parent->getParentOperation();
      assert(parent != nullptr);
    }
    if (levels > 0) serializedDef.append(QueryPattern::parent(levels));

    const Uint32 columnIx = param->getLinkedColumnIx();
    serializedDef.append(QueryPattern::attrInfo(columnIx));
  };

  for (Uint32 i = 0; i < paramSize; ++i) {
    assert(interpretedParams[i]->getKind() == NdbQueryOperandImpl::Linked);
    appendLinkedOperand(
        static_cast<const NdbLinkedOperandImpl *>(interpretedParams[i]));
  }

  for (Uint32 i = 0; i < linkedSize; ++i) {
    appendLinkedOperand(linkedProj[i]);
  }

  // Set total length of param constructor pattern.
  const Uint32 patternLen = serializedDef.getSize() - startPos - 1;
  serializedDef.put(startPos, (patternLen << 16));
  return DABits::NI_ATTR_LINKED;
}  // NdbQueryOperationDefImpl::appendParamConstructor

int NdbQueryPKLookupOperationDefImpl ::serializeOperation(
    const Ndb * /*ndb*/, Uint32Buffer &serializedDef) {
  assert(m_keys[0] != nullptr);
  // This method should only be invoked once.
  assert(!m_isPrepared);
  m_isPrepared = true;

  // Reserve memory for LookupNode, fill in contents later when
  // 'length' and 'requestInfo' has been calculated.
  Uint32 startPos = serializedDef.getSize();
  serializedDef.alloc(QN_LookupNode::NodeSize);
  Uint32 requestInfo = 0;

  if (getMatchType() & NdbQueryOptions::MatchNonNull) {
    requestInfo |= DABits::NI_INNER_JOIN;  // No outer-joins
  }
  if (getMatchType() & NdbQueryOptions::MatchFirst || hasFirstMatchAncestor()) {
    // We set FirstMatch for 'completeness', even if it isn't really
    // required for a PK lookup. (There can only be a single 'first')
    requestInfo |= DABits::NI_FIRST_MATCH;
  }
  if (getMatchType() & NdbQueryOptions::MatchNullOnly) {
    requestInfo |= DABits::NI_ANTI_JOIN;
  }

  if (m_queryHasAggregation) {
    requestInfo |= DABits::NI_AGGREGATE;
    if (m_isAggregateLeaf) {
      requestInfo |= DABits::NI_AGGREGATE_LEAF;
    }
  }

  /**
   * NOTE: Order of sections within the optional part is fixed as:
   *    Part1:  'NI_HAS_PARENT'
   *    Part2:  'NI_KEY_PARAMS, NI_KEY_LINKED, NI_KEY_CONST'
   *    Part3:  'NI_ATTR_LINKED'
   *    PART4:  'NI_LINKED_ATTR ++
   */
  // Optional part1: Make list of parent nodes.
  requestInfo |= appendParentList(serializedDef);

  // Part2: Append m_keys[] values specifying lookup key.
  requestInfo |= appendKeyPattern(serializedDef);

  // Part3: Interpreter parameter to be appended to attrInfo
  requestInfo |= appendParamConstructor(serializedDef);

  // Part4: Columns required by SPJ to instantiate further child operations.
  requestInfo |= appendChildProjection(serializedDef);

  // Fill in LookupNode contents (Already allocated, 'startPos' is our handle:
  QN_LookupNode *node =
      reinterpret_cast<QN_LookupNode *>(serializedDef.addr(startPos));
  if (unlikely(node == nullptr)) {
    return Err_MemoryAlloc;
  }
  node->tableId = getTable().getObjectId();
  node->tableVersion = getTable().getObjectVersion();
  node->requestInfo = requestInfo;
  const Uint32 length = serializedDef.getSize() - startPos;
  if (unlikely(length > 0xFFFF)) {
    return QRY_DEFINITION_TOO_LARGE;  // Query definition too large.
  } else {
    QueryNode::setOpLen(node->len, QueryNode::QN_LOOKUP, length);
  }

#ifdef __TRACE_SERIALIZATION
  ndbout << "Serialized node " << getInternalOpNo() << " : ";
  for (Uint32 i = startPos; i < serializedDef.getSize(); i++) {
    char buf[12];
    sprintf(buf, "%.8x", serializedDef.get(i));
    ndbout << buf << " ";
  }
  ndbout << endl;
#endif

  return 0;
}  // NdbQueryPKLookupOperationDefImpl::serializeOperation

/**
 * Append per-column inline type info (2 words/col) for a CTE virt
 * table.  Sits between the CTE node's fixed header and the parseDA
 * optional region; consumed by DBSPJ's cte_lookup_build /
 * cte_scan_build.  See CteLinkedAttr.hpp for the encoding.
 *
 * For synthetic NdbDictionary::Table columns built via setType +
 * setLength (RonSQL's build_cte_virtual_tables), m_attrSize is left
 * at 0 and getSizeInBytes() silently returns 0.  Fall back to a
 * type-driven fixed-size lookup so the encoded maxBytes matches what
 * the kernel computes from AttributeDescriptor for the same type.
 */
static void appendCteVirtTypeInfo(Uint32Buffer &serializedDef,
                                   const NdbTableImpl &table,
                                   Uint32 numResultCols) {
  for (Uint32 i = 0; i < numResultCols; i++) {
    const NdbColumnImpl *col = table.getColumn(i);
    Uint32 typeId = (col != nullptr) ? Uint32(col->m_type) : 0;
    Uint32 maxBytes =
        (col != nullptr) ? Uint32(col->m_attrSize) * Uint32(col->m_arraySize)
                         : 0;
    if (maxBytes == 0) {
      switch (typeId) {
        case NDB_TYPE_TINYINT:
        case NDB_TYPE_TINYUNSIGNED:
          maxBytes = 1; break;
        case NDB_TYPE_SMALLINT:
        case NDB_TYPE_SMALLUNSIGNED:
        case NDB_TYPE_YEAR:
          maxBytes = 2; break;
        case NDB_TYPE_MEDIUMINT:
        case NDB_TYPE_MEDIUMUNSIGNED:
          maxBytes = 3; break;
        case NDB_TYPE_INT:
        case NDB_TYPE_UNSIGNED:
        case NDB_TYPE_FLOAT:
        case NDB_TYPE_TIME:
        case NDB_TYPE_DATE:
        case NDB_TYPE_TIMESTAMP:
          maxBytes = 4; break;
        case NDB_TYPE_BIGINT:
        case NDB_TYPE_BIGUNSIGNED:
        case NDB_TYPE_DOUBLE:
        case NDB_TYPE_DATETIME:
          maxBytes = 8; break;
        default:
          /* Char/Varchar with synthetic m_attrSize=0 falls through
           * with maxBytes=0; receiver rejects per the design's
           * "Cleanly-rejected shapes". */
          maxBytes = 0; break;
      }
    }
    Uint32 csNumber = 0;
    if (col != nullptr && col->m_cs != nullptr) {
      csNumber = Uint32(col->m_cs->number);
    }
    Uint32 *dst = serializedDef.alloc(2);
    if (likely(dst != nullptr)) {
      dst[0] = CteLinkedAttr::encodeWord0(typeId, maxBytes);
      dst[1] = CteLinkedAttr::encodeWord1(csNumber);
    }
  }
}

int NdbQueryCteLookupOperationDefImpl::serializeOperation(
    const Ndb * /*ndb*/, Uint32Buffer &serializedDef) {
  /* m_keys[0] == nullptr is legal here: the zero-key single-row
   * existence probe (setCteKeyColumns with count 0,
   * cte_single_row_kernel_plan.md) carries no key operands at all —
   * appendKeyPattern below already no-ops on an empty key list. */
  assert(m_keys[0] != nullptr || getOptions().hasCteKeyPositions());
  assert(!m_isPrepared);
  m_isPrepared = true;

  // Reserve memory for CteLookupNode header
  Uint32 startPos = serializedDef.getSize();
  serializedDef.alloc(QN_CteLookupNode::NodeSize);
  Uint32 requestInfo = 0;

  // Per-column virt-column type info for inline CTE marker encoding
  // in DBSPJ-built linked-attr buffers.  Lives between the fixed
  // header and the parseDA optional region; cte_lookup_build skips
  // past it before invoking parseDA.
  appendCteVirtTypeInfo(serializedDef, getTable(), m_numResultCols);

  /* Single-row CTE subset keys (cte_single_row_kernel_plan.md): the
   * bound-column position per key operand, appended directly after
   * the virt-type block.  The count travels in bits 16-23 of the
   * numResultCols header word; 0 means no positions present (the
   * grouped/scalar virt-PK key contract — unchanged wire image). */
  const bool hasKeyPositions = getOptions().hasCteKeyPositions();
  const Uint32 numKeyPositions =
      hasKeyPositions ? getOptions().getNumCteKeyPositions() : 0;
  assert(numKeyPositions <= QN_CteLookupNode::MaxKeyPositions);
  for (Uint32 i = 0; i < numKeyPositions; i++) {
    serializedDef.append(getOptions().getCteKeyPositions()[i]);
  }

  if (getMatchType() & NdbQueryOptions::MatchNonNull) {
    requestInfo |= DABits::NI_INNER_JOIN;
  }
  if (getMatchType() & NdbQueryOptions::MatchFirst || hasFirstMatchAncestor()) {
    requestInfo |= DABits::NI_FIRST_MATCH;
  }
  if (getMatchType() & NdbQueryOptions::MatchNullOnly) {
    requestInfo |= DABits::NI_ANTI_JOIN;
  }

  if (m_queryHasAggregation) {
    requestInfo |= DABits::NI_AGGREGATE;
    if (m_isAggregateLeaf) {
      requestInfo |= DABits::NI_AGGREGATE_LEAF;
    }
  }

  // Part1: Parent list
  requestInfo |= appendParentList(serializedDef);

  // Part2: Key pattern (linked values from parent for CTE GROUP BY key match)
  requestInfo |= appendKeyPattern(serializedDef);

  // Part3: Param constructor
  requestInfo |= appendParamConstructor(serializedDef);

  // Part4: Child projection (CTE lookups are typically leaves, but support it)
  requestInfo |= appendChildProjection(serializedDef);

  // Fill in CteLookupNode header
  QN_CteLookupNode *node =
      reinterpret_cast<QN_CteLookupNode *>(serializedDef.addr(startPos));
  if (unlikely(node == nullptr)) {
    return Err_MemoryAlloc;
  }
  node->cteId = m_cteId;
  assert((m_numResultCols & ~QN_CteLookupNode::NUM_RESULT_COLS_MASK) == 0);
  node->numResultCols =
      m_numResultCols |
      (numKeyPositions << QN_CteLookupNode::KEY_POSITIONS_SHIFT);
  node->requestInfo = requestInfo;
  const Uint32 length = serializedDef.getSize() - startPos;
  if (unlikely(length > 0xFFFF)) {
    return QRY_DEFINITION_TOO_LARGE;
  } else {
    QueryNode::setOpLen(node->len, QueryNode::QN_CTE_LOOKUP, length);
  }

#ifdef __TRACE_SERIALIZATION
  ndbout << "Serialized CTE lookup node " << getInternalOpNo() << " : ";
  for (Uint32 i = startPos; i < serializedDef.getSize(); i++) {
    char buf[12];
    sprintf(buf, "%.8x", serializedDef.get(i));
    ndbout << buf << " ";
  }
  ndbout << endl;
#endif

  return 0;
}  // NdbQueryCteLookupOperationDefImpl::serializeOperation

int NdbQueryCteScanOperationDefImpl::serializeOperation(
    const Ndb * /*ndb*/, Uint32Buffer &serializedDef) {
  assert(!m_isPrepared);
  m_isPrepared = true;

  // Reserve memory for CteScanNode header
  Uint32 startPos = serializedDef.getSize();
  serializedDef.alloc(QN_CteScanNode::NodeSize);
  Uint32 requestInfo = 0;

  // Per-column virt-column type info for inline CTE marker encoding
  // in DBSPJ-built linked-attr buffers.  Same layout as CteLookup.
  appendCteVirtTypeInfo(serializedDef, getTable(), m_numResultCols);

  // RONDB-1124 (NdbQueryOptions::setCteScanLinkedCte): the CTE whose
  // result the filter reads, in a word of its own after the type info,
  // announced by one flag of numResultCols.  A node without the option is
  // serialized as before.
  Uint32 numResultColsWord = m_numResultCols;
  if (getOptions().hasCteScanLinkedCte()) {
    numResultColsWord |= QN_CteScanNode::LINKED_CTE_FLAG;
    serializedDef.append(getOptions().getCteScanLinkedCteId());
  }

  if (getMatchType() & NdbQueryOptions::MatchNonNull) {
    requestInfo |= DABits::NI_INNER_JOIN;
  }
  if (getMatchType() & NdbQueryOptions::MatchFirst || hasFirstMatchAncestor()) {
    requestInfo |= DABits::NI_FIRST_MATCH;
  }
  if (getMatchType() & NdbQueryOptions::MatchNullOnly) {
    requestInfo |= DABits::NI_ANTI_JOIN;
  }

  if (m_queryHasAggregation) {
    requestInfo |= DABits::NI_AGGREGATE;
    if (m_isAggregateLeaf) {
      requestInfo |= DABits::NI_AGGREGATE_LEAF;
    }
  }

  // Part1: Parent list (CTE scan is typically a root, but support
  // NI_HAS_PARENT for the multi-scan case)
  requestInfo |= appendParentList(serializedDef);

  // Part2: Param constructor (for interpreted code on the result rows)
  requestInfo |= appendParamConstructor(serializedDef);

  // Part3: Child projection (columns required by children via linked values)
  requestInfo |= appendChildProjection(serializedDef);

  // Fill in CteScanNode header
  QN_CteScanNode *node =
      reinterpret_cast<QN_CteScanNode *>(serializedDef.addr(startPos));
  if (unlikely(node == nullptr)) {
    return Err_MemoryAlloc;
  }
  node->cteId = m_cteId;
  node->numResultCols = numResultColsWord;
  node->requestInfo = requestInfo;
  const Uint32 length = serializedDef.getSize() - startPos;
  if (unlikely(length > 0xFFFF)) {
    return QRY_DEFINITION_TOO_LARGE;
  } else {
    QueryNode::setOpLen(node->len, QueryNode::QN_CTE_SCAN, length);
  }

#ifdef __TRACE_SERIALIZATION
  ndbout << "Serialized CTE scan node " << getInternalOpNo() << " : ";
  for (Uint32 i = startPos; i < serializedDef.getSize(); i++) {
    char buf[12];
    sprintf(buf, "%.8x", serializedDef.get(i));
    ndbout << buf << " ";
  }
  ndbout << endl;
#endif

  return 0;
}  // NdbQueryCteScanOperationDefImpl::serializeOperation

int NdbQueryIndexOperationDefImpl ::serializeOperation(
    const Ndb * /*ndb*/, Uint32Buffer &serializedDef) {
  assert(m_keys[0] != nullptr);
  // This method should only be invoked once.
  assert(!m_isPrepared);
  m_isPrepared = true;

  /**
   * Serialize unique index as a separate lookupNode
   */
  {
    // Reserve memory for Index LookupNode, fill in contents later when
    // 'length' and 'requestInfo' has been calculated.
    Uint32 startPos = serializedDef.getSize();
    serializedDef.alloc(QN_LookupNode::NodeSize);
    Uint32 requestInfo = QN_LookupNode::L_UNIQUE_INDEX;

    if (getMatchType() & NdbQueryOptions::MatchNonNull) {
      requestInfo |= DABits::NI_INNER_JOIN;  // No outer-joins
    }
    if (getMatchType() & NdbQueryOptions::MatchFirst ||
        hasFirstMatchAncestor()) {
      // We set FirstMatch for 'completeness', even if it isn't really
      // required for a UQ lookup. (There can only be a single 'first')
      requestInfo |= DABits::NI_FIRST_MATCH;
    }
    if (getMatchType() & NdbQueryOptions::MatchNullOnly) {
      requestInfo |= DABits::NI_ANTI_JOIN;
    }

    if (m_queryHasAggregation) {
      requestInfo |= DABits::NI_AGGREGATE;
    }

    // Optional part1: Make list of parent nodes.
    assert(getInternalOpNo() > 0);
    requestInfo |= appendParentList(serializedDef);

    // Part2: m_keys[] are the keys to be used for index
    requestInfo |= appendKeyPattern(serializedDef);

    /* Basetable is executed as child operation of index:
     * Add projection of (only) NDB$PK column which is hidden *after* last index
     * column.
     */
    {
      requestInfo |= DABits::NI_LINKED_ATTR;
      Uint16Sequence spjProjSeq(serializedDef, 1);
      spjProjSeq.append(getIndex()->getNoOfColumns());
      spjProjSeq.finish();
    }

    // Fill in LookupNode contents (Already allocated, 'startPos' is our handle:
    QN_LookupNode *node =
        reinterpret_cast<QN_LookupNode *>(serializedDef.addr(startPos));
    if (unlikely(node == nullptr)) {
      return Err_MemoryAlloc;
    }
    node->tableId = getIndex()->getObjectId();
    node->tableVersion = getIndex()->getObjectVersion();
    node->requestInfo = requestInfo;
    const Uint32 length = serializedDef.getSize() - startPos;
    if (unlikely(length > 0xFFFF)) {
      return QRY_DEFINITION_TOO_LARGE;  // Query definition too large.
    } else {
      QueryNode::setOpLen(node->len, QueryNode::QN_LOOKUP, length);
    }

#ifdef __TRACE_SERIALIZATION
    ndbout << "Serialized index " << getInternalOpNo() - 1 << " : ";
    for (Uint32 i = startPos; i < serializedDef.getSize(); i++) {
      char buf[12];
      sprintf(buf, "%.8x", serializedDef.get(i));
      ndbout << buf << " ";
    }
    ndbout << endl;
#endif
  }  // End: Serialize unique index access

  // Reserve memory for LookupNode, fill in contents later when
  // 'length' and 'requestInfo' has been calculated.
  Uint32 startPos = serializedDef.getSize();
  serializedDef.alloc(QN_LookupNode::NodeSize);
  Uint32 requestInfo = 0;

  // Always INNER_JOINed with its index parent
  requestInfo |= DABits::NI_INNER_JOIN;

  if (m_queryHasAggregation) {
    requestInfo |= DABits::NI_AGGREGATE;
    if (m_isAggregateLeaf) {
      requestInfo |= DABits::NI_AGGREGATE_LEAF;
    }
  }

  /**
   * NOTE: Order of sections within the optional part is fixed as:
   *    Part1:  'NI_HAS_PARENT'
   *    Part2:  'NI_KEY_PARAMS, NI_KEY_LINKED, NI_KEY_CONST'
   *    Part3:  'NI_ATTR_LINKED'
   *    PART4:  'NI_LINKED_ATTR ++
   */
  // Optional part1: Append index as (single) parent op..
  {
    requestInfo |= DABits::NI_HAS_PARENT;
    Uint16Sequence parentSeq(serializedDef, 1);
    parentSeq.append(getInternalOpNo() - 1);
    parentSeq.finish();
  }

  // Part2: Append projected NDB$PK column as index -> table linkage
  {
    requestInfo |= DABits::NI_KEY_LINKED;
    serializedDef.append(
        1U);  // Length: Key pattern contains only the single PK column
    serializedDef.append(QueryPattern::colPk(0));
  }

  // Part3: Interpreter parameter to be appended to attrInfo
  requestInfo |= appendParamConstructor(serializedDef);

  // Part4: Columns required by SPJ to instantiate descendant child operations.
  requestInfo |= appendChildProjection(serializedDef);

  // Fill in LookupNode contents (Already allocated, 'startPos' is our handle:
  QN_LookupNode *node =
      reinterpret_cast<QN_LookupNode *>(serializedDef.addr(startPos));
  if (unlikely(node == nullptr)) {
    return Err_MemoryAlloc;
  }
  node->tableId = getTable().getObjectId();
  node->tableVersion = getTable().getObjectVersion();
  node->requestInfo = requestInfo;
  const Uint32 length = serializedDef.getSize() - startPos;
  if (unlikely(length > 0xFFFF)) {
    return QRY_DEFINITION_TOO_LARGE;  // Query definition too large.
  } else {
    QueryNode::setOpLen(node->len, QueryNode::QN_LOOKUP, length);
  }

#ifdef __TRACE_SERIALIZATION
  ndbout << "Serialized node " << getInternalOpNo() << " : ";
  for (Uint32 i = startPos; i < serializedDef.getSize(); i++) {
    char buf[12];
    sprintf(buf, "%.8x", serializedDef.get(i));
    ndbout << buf << " ";
  }
  ndbout << endl;
#endif

  return 0;
}  // NdbQueryIndexOperationDefImpl::serializeOperation

NdbQueryScanOperationDefImpl::NdbQueryScanOperationDefImpl(
    const NdbTableImpl &table, const NdbQueryOptionsImpl &options,
    const char *ident, Uint32 opNo, Uint32 internalOpNo, int &error)
    : NdbQueryOperationDefImpl(table, options, ident, opNo, internalOpNo,
                               error) {}

int NdbQueryScanOperationDefImpl::serialize(const Ndb *ndb,
                                            Uint32Buffer &serializedDef,
                                            const NdbTableImpl &tableOrIndex) {
  const bool isRoot = (getOpNo() == 0);
  const Uint32 minDbNodeVer = (ndb != nullptr) ? ndb->getMinDbNodeVersion() : 0;
  const bool useNewScanFrag = (ndbd_spj_multifrag_scan(minDbNodeVer));

  // This method should only be invoked once.
  assert(!m_isPrepared);
  m_isPrepared = true;
  // Reserve memory for ScanFragNode, fill in contents later when
  // 'length' and 'requestInfo' has been calculated.
  Uint32 startPos = serializedDef.getSize();
  serializedDef.alloc(QN_ScanFragNode::NodeSize);
  Uint32 requestInfo = 0;

  if (!isRoot && (getMatchType() & NdbQueryOptions::MatchNonNull) == 0) {
    // Outer-joined child tables need updated CONF-protocol to be supported
    if (unlikely(!ndbd_send_active_bitmask(minDbNodeVer)))
      return QRY_OJ_NOT_SUPPORTED;
  }

  if (getMatchType() & NdbQueryOptions::MatchNonNull) {
    requestInfo |= DABits::NI_INNER_JOIN;  // No outer-joins
  }
  if (getMatchType() & NdbQueryOptions::MatchFirst || hasFirstMatchAncestor()) {
    requestInfo |= DABits::NI_FIRST_MATCH;
  }
  if (getMatchType() & NdbQueryOptions::MatchNullOnly) {
    requestInfo |= DABits::NI_ANTI_JOIN;
  }

  if (m_queryHasAggregation) {
    requestInfo |= DABits::NI_AGGREGATE;
    if (m_isAggregateLeaf) {
      requestInfo |= DABits::NI_AGGREGATE_LEAF;
    }
  }

  // Optional part1: Make list of parent nodes.
  requestInfo |= appendParentList(serializedDef);

  // Part2: Append pattern for building upper/lower bounds.
  requestInfo |= appendBoundPattern(serializedDef);

  // Part3: Interpreter parameter to be appended to attrInfo
  requestInfo |= appendParamConstructor(serializedDef);

  // Part4: Columns required by SPJ to instantiate descendant child operations.
  requestInfo |= appendChildProjection(serializedDef);

  // Part5: Pattern to creating a prune key for range scan
  requestInfo |= appendPrunePattern(serializedDef, minDbNodeVer);

  const Uint32 length = serializedDef.getSize() - startPos;
  if (unlikely(length > 0xFFFF)) {
    return QRY_DEFINITION_TOO_LARGE;  // Query definition too large.
  }

  // Fill in ScanFragNode contents (Already allocated, 'startPos' is our handle:
  if (likely(useNewScanFrag)) {
    QN_ScanFragNode *node =
        reinterpret_cast<QN_ScanFragNode *>(serializedDef.addr(startPos));
    if (unlikely(node == nullptr)) {
      return Err_MemoryAlloc;
    }
    // Need NI_REPEAT_SCAN_RESULT if there are star-joined child scans
    if (!isRoot) {
      requestInfo |= DABits::NI_REPEAT_SCAN_RESULT;
    }
    node->tableId = tableOrIndex.getObjectId();
    node->tableVersion = tableOrIndex.getObjectVersion();
    node->requestInfo = requestInfo;
    QueryNode::setOpLen(node->len, QueryNode::QN_SCAN_FRAG, length);
  }
  // Deprecated QueryNode type, keep for backward comp
  else if (isRoot) {
    QN_ScanFragNode_v1 *node =
        reinterpret_cast<QN_ScanFragNode_v1 *>(serializedDef.addr(startPos));
    if (unlikely(node == nullptr)) {
      return Err_MemoryAlloc;
    }
    node->tableId = tableOrIndex.getObjectId();
    node->tableVersion = tableOrIndex.getObjectVersion();
    node->requestInfo = requestInfo;
    QueryNode::setOpLen(node->len, QueryNode::QN_SCAN_FRAG_v1, length);
  } else {
    QN_ScanIndexNode_v1 *node =
        reinterpret_cast<QN_ScanIndexNode_v1 *>(serializedDef.addr(startPos));
    if (unlikely(node == nullptr)) {
      return Err_MemoryAlloc;
    }
    node->tableId = tableOrIndex.getObjectId();
    node->tableVersion = tableOrIndex.getObjectVersion();
    // Need NI_REPEAT_SCAN_RESULT if there are star-joined scans
    node->requestInfo = requestInfo | DABits::NI_REPEAT_SCAN_RESULT;
    QueryNode::setOpLen(node->len, QueryNode::QN_SCAN_INDEX_v1, length);
  }

#ifdef __TRACE_SERIALIZATION
  ndbout << "Serialized node " << getInternalOpNo() << " : ";
  for (Uint32 i = startPos; i < serializedDef.getSize(); i++) {
    char buf[12];
    sprintf(buf, "%.8x", serializedDef.get(i));
    ndbout << buf << " ";
  }
  ndbout << endl;
#endif
  return 0;
}  // NdbQueryScanOperationDefImpl::serialize

int NdbQueryTableScanOperationDefImpl ::serializeOperation(
    const Ndb *ndb, Uint32Buffer &serializedDef) {
  return NdbQueryScanOperationDefImpl::serialize(ndb, serializedDef,
                                                 getTable());
}  // NdbQueryTableScanOperationDefImpl::serializeOperation

int NdbQueryIndexScanOperationDefImpl ::serializeOperation(
    const Ndb *ndb, Uint32Buffer &serializedDef) {
  return NdbQueryScanOperationDefImpl::serialize(ndb, serializedDef,
                                                 *m_index.getIndexTable());
}  // NdbQueryIndexScanOperationDefImpl::serializeOperation

// Instantiate Vector templates
template class Vector<NdbQueryOperationDefImpl *>;
template class Vector<NdbQueryOperandImpl *>;

template class Vector<const NdbParamOperandImpl *>;
template class Vector<const NdbColumnImpl *>;

#if 0
/**********************************************
 * Simple hack for module test & experimenting
 **********************************************/
#include <assert.h>
#include <stdio.h>

int
main(int argc, const char** argv)
{
  printf("Hello, I am the unit test for NdbQueryBuilder\n");

  printf("sizeof(NdbQueryOperationDef): %d\n", sizeof(NdbQueryOperationDef));
  printf("sizeof(NdbQueryLookupOperationDef): %d\n", sizeof(NdbQueryLookupOperationDef));

  // Assert that interfaces *only* contain the pimpl pointer:
  assert (sizeof(NdbQueryOperationDef) == sizeof(NdbQueryOperationDefImpl*));
  assert (sizeof(NdbQueryLookupOperationDef) == sizeof(NdbQueryOperationDefImpl*));
  assert (sizeof(NdbQueryTableScanOperationDef) == sizeof(NdbQueryOperationDefImpl*));
  assert (sizeof(NdbQueryIndexScanOperationDef) == sizeof(NdbQueryOperationDefImpl*));

  assert (sizeof(NdbQueryOperand) == sizeof(NdbQueryOperandImpl*));
  assert (sizeof(NdbConstOperand) == sizeof(NdbQueryOperandImpl*));
  assert (sizeof(NdbParamOperand) == sizeof(NdbQueryOperandImpl*));
  assert (sizeof(NdbLinkedOperand) == sizeof(NdbQueryOperandImpl*));

  NdbQueryBuilder* const myBuilder= NdbQueryBuilder::create();

  const NdbDictionary::Table *manager = (NdbDictionary::Table*)0xDEADBEAF;
//  const NdbDictionary::Index *ix = (NdbDictionary::Index*)0x11223344;

  const NdbQueryDef* q1 = 0;
  {
    NdbQueryBuilder* qb = myBuilder;

    const NdbQueryOperand* managerKey[] =  // Manager is indexed om {"dept_no", "emp_no"}
    {  qb->constValue("d005"),             // dept_no = "d005"
       qb->constValue(110567),             // emp_no  = 110567
       0
    };

    const NdbQueryLookupOperationDef *readManager = qb->readTuple(manager, managerKey);
//  if (readManager == NULL) APIERROR(myNdb.getNdbError());
    assert (readManager);

    printf("readManager : %p\n", readManager);
    printf("Index : %p\n", readManager->getIndex());
    printf("Table : %p\n", readManager->getTable());

    q1 = qb->prepare();
//  if (q1 == NULL) APIERROR(qb->getNdbError());
    assert (q1);

    // Some operations are intentionally disallowed through private declaration 
//  delete readManager;
//  NdbQueryLookupOperationDef illegalAssign = *readManager;
//  NdbQueryLookupOperationDef *illegalCopy1 = new NdbQueryLookupOperationDef(*readManager);
//  NdbQueryLookupOperationDef illegalCopy2(*readManager);
  }
}

#endif
