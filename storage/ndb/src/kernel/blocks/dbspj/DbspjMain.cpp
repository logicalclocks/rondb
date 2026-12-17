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

#define DBSPJ_C
#include "Dbspj.hpp"

#include <ndb_version.h>
#include <ndb_constants.h>
#include <AttributeDescriptor.hpp>
#include <AttributeHeader.hpp>
#include <CteLinkedAttr.hpp>
#include <Interpreter.hpp>
#include <KeyDescriptor.hpp>
#include <NdbSqlUtil.hpp>
#include <SectionReader.hpp>
#include <SignalLoopTime.hpp>
#include <kernel/ViolationType.hpp>
#include <cstring>
#include <signaldata/AlterTab.hpp>
#include <signaldata/AlterTable.hpp>
#include <signaldata/AttrInfo.hpp>
#include <signaldata/CreateTab.hpp>
#include <signaldata/DbspjErr.hpp>
#include <signaldata/DiGetNodes.hpp>
#include <signaldata/DihScanTab.hpp>
#include <signaldata/DropTab.hpp>
#include <signaldata/CteLookup.hpp>
#include <signaldata/CteScan.hpp>
#include <signaldata/JoinAgg.hpp>
#include "../dblqh/JoinAggregationState.hpp"
#include "../dbtup/JoinAggInterpreter.hpp"
#include <signaldata/LqhKey.hpp>
#include <signaldata/PrepDropTab.hpp>
#include <signaldata/QueryTree.hpp>
#include <signaldata/RouteOrd.hpp>
#include <signaldata/TcKeyConf.hpp>
#include <signaldata/TcKeyRef.hpp>
#include <signaldata/TransIdAI.hpp>
#include <signaldata/SetDomainId.hpp>

#include <Bitmask.hpp>
#include <EventLogger.hpp>
#include <signaldata/NodeFailRep.hpp>
#include <signaldata/DumpStateOrd.hpp>
#include <signaldata/ReadNodesConf.hpp>
#include <signaldata/SignalDroppedRep.hpp>
#include <util/rondb_hash.hpp>

#define JAM_FILE_ID 479

#if (defined(VM_TRACE) || defined(ERROR_INSERT))
//#define DEBUG_HASH 1
#define DEBUG_TRANSID_AI 1
//#define DEBUG_TRANSID_AI_DETAIL 1
//#define DEBUG_AGGREGATION 1
//#define DEBUG_STAR_AGG 1
//#define DEBUG_JOIN_AGG_TRACE 1
//#define DEBUG_MATCH 1
//#define DEBUG_SCAN_PARENT_ROW 1
//#define DEBUG_CTE 1
//#define DEBUG_CTE_PHASE 1
/* DEBUG_CTE_PHASE_VERBOSE traces every batch-completion check.  This is
 * useful for stuck outstanding/cnt_active debugging, but too chatty for
 * normal CTE phase tracing. */
//#define DEBUG_CTE_PHASE_VERBOSE 1
#define DEBUG_SCAN_HB_SEND 1
/* DEBUG_CTE_BUILD: per-node flag dump emitted at the end of each
 * TreeNode build (typed name, m_cteId, m_bits with named flags).
 * Very verbose — one line per built node per incoming SCAN_FRAGREQ —
 * so it's split out from DEBUG_CTE and defaulted OFF. Enable only
 * when debugging a specific CTE build/flag routing issue. */
//#define DEBUG_CTE_BUILD 1
/* DEBUG_CTE_INDEX: ordered-index child diagnostics for CTE parents.
 * Logs bound expansion, fixup, stored range count, and SCAN_FRAGREQ
 * send state.  Enable when debugging scanCte parent + scanIndex child
 * paths such as Phase N.1. */
//#define DEBUG_CTE_INDEX 1
#endif

#ifdef DEBUG_CTE
#define DEB_CTE(arglist) do { g_eventLogger->info arglist ; } while (0)
#else
#define DEB_CTE(arglist) do { } while (0)
#endif

#ifdef DEBUG_CTE_PHASE
#define DEB_CTE_PHASE(arglist) do { g_eventLogger->info arglist ; } while (0)
#else
#define DEB_CTE_PHASE(arglist) do { } while (0)
#endif

#ifdef DEBUG_CTE_PHASE_VERBOSE
#define DEB_CTE_PHASE_VERBOSE(arglist) \
  do { g_eventLogger->info arglist ; } while (0)
#else
#define DEB_CTE_PHASE_VERBOSE(arglist) do { } while (0)
#endif

/* fs_batch phase-timing probes (RonSQL vs MySQL comparison), DISABLED:
 * the investigation shipped as the x-ronsql-phases header, and the
 * per-scan g_eventLogger->info calls polluted production logs and
 * benchmark timings.  Re-enable by uncommenting DEBUG_AGGT (debug
 * builds only, per the DEB_XXX house pattern).
 */
#if (defined(VM_TRACE) || defined(ERROR_INSERT))
//#define DEBUG_AGGT 1
#endif
#ifdef DEBUG_AGGT
#define AGGT(arglist) do { g_eventLogger->info arglist ; } while (0)
#else
#define AGGT(arglist) do { } while (0)
#endif

#ifdef DEBUG_SCAN_HB_SEND
#define DEB_SCAN_HB_SEND(arglist) \
  do { g_eventLogger->info arglist ; } while (0)
#else
#define DEB_SCAN_HB_SEND(arglist) do { } while (0)
#endif

/* m_cnt_active is the SPJ request's count of tree nodes still in
 * TN_ACTIVE state.  Mutating it via these helpers (rather than the
 * raw ++/-- ) gives every site a name and makes the debug build emit
 * a trace line per change — invaluable when a tree node finishes its
 * active→inactive transition out of order with the CTE-phase
 * boundary (see ronsql_cte_multi_batch race in cte_nextreq_plan.md).
 *
 * To enable: uncomment DEBUG_CNT_ACTIVE below in a debug build and
 * rebuild ndbd.  Production builds always inline to a bare ++/--. */
#if (defined(VM_TRACE) || defined(ERROR_INSERT))
//#define DEBUG_CNT_ACTIVE 1
#endif

/* m_cnt_active mutations always inline to a bare ++/-- — keeping the
 * hot path zero-overhead vs. raw counter math.  The site/nodeNo
 * arguments document the call site (and are available for ad-hoc
 * traces if needed).  When a race is detected — e.g. the per-CTE
 * completion sweep in batchComplete sees inconsistent activity (under
 * DEBUG_CNT_ACTIVE) — dump_cnt_active_state walks the tree and prints
 * which TreeNodes are still TN_ACTIVE.  That identifies the path that
 * incremented but never decremented without slowing the race window
 * enough to mask the bug. */
#ifdef DEBUG_CNT_ACTIVE
/* Verbose counter trace: log every m_cnt_active mutation with its site label,
 * node number, and the resulting m_cnt_active / m_outstanding.  Used to chase
 * CTE hangs (a counter that never returns to 0 → checkBatchComplete never
 * trips → no terminal SCAN_FRAGCONF).  Debug/ERROR_INSERT builds only. */
#define INC_CNT_ACTIVE(reqP, site, nodeNo) do { (reqP)->m_cnt_active++; \
  g_eventLogger->info("(%u) INC_CNT_ACTIVE[%s] node=%u -> cnt_active=%u outstanding=%u", \
    instance(), (site), (Uint32)(nodeNo), (reqP)->m_cnt_active, (reqP)->m_outstanding); } while (0)
#define DEC_CNT_ACTIVE(reqP, site, nodeNo) do { (reqP)->m_cnt_active--; \
  g_eventLogger->info("(%u) DEC_CNT_ACTIVE[%s] node=%u -> cnt_active=%u outstanding=%u", \
    instance(), (site), (Uint32)(nodeNo), (reqP)->m_cnt_active, (reqP)->m_outstanding); } while (0)
#else
#define INC_CNT_ACTIVE(reqP, site, nodeNo) do { (reqP)->m_cnt_active++; } while (0)
#define DEC_CNT_ACTIVE(reqP, site, nodeNo) do { (reqP)->m_cnt_active--; } while (0)
#endif

#ifdef DEBUG_CTE_BUILD
#define DEB_CTE_BUILD(arglist) \
  do { g_eventLogger->info arglist ; } while (0)
#else
#define DEB_CTE_BUILD(arglist) do { } while (0)
#endif

#ifdef DEBUG_CTE_INDEX
#define DEB_CTE_INDEX(arglist) \
  do { g_eventLogger->info arglist ; } while (0)
#else
#define DEB_CTE_INDEX(arglist) do { } while (0)
#endif

#ifdef DEBUG_TRANSID_AI
#define DEB_TRANSID_AI(arglist) do { g_eventLogger->info arglist ; } while (0)
#else
#define DEB_TRANSID_AI(arglist) do { } while (0)
#endif

#ifdef DEBUG_TRANSID_AI_DETAIL
#define DEB_TRANSID_AI_DETAIL(arglist) do { g_eventLogger->info arglist ; } while (0)
#else
#define DEB_TRANSID_AI_DETAIL(arglist) do { } while (0)
#endif

#ifdef DEBUG_HASH
#define DEB_HASH(arglist) do { g_eventLogger->info arglist ; } while (0)
#else
#define DEB_HASH(arglist) do { } while (0)
#endif

#ifdef DEBUG_AGGREGATION
#define DEB_AGGREGATION(arglist) do { g_eventLogger->info arglist ; } while (0)
#else
#define DEB_AGGREGATION(arglist) do { } while (0)
#endif

#ifdef DEBUG_SCAN_PARENT_ROW
#define DEB_SCAN_PR(arglist) do { g_eventLogger->info arglist ; } while (0)
#else
#define DEB_SCAN_PR(arglist) do { } while (0)
#endif

#ifdef DEBUG_STAR_AGG
#define DEB_STAR_AGG(arglist) do { g_eventLogger->info arglist ; } while (0)
#else
#define DEB_STAR_AGG(arglist) do { } while (0)
#endif

/**
 * DEBUG_JOIN_AGG_TRACE: Hex dump of QueryTree nodes as received by DBSPJ,
 * showing tree/param bits, NI_ATTR_LINKED pattern, and PI_ATTR_INTERPRET
 * details per node.  Uncomment the define above to activate.
 */
#ifdef DEBUG_JOIN_AGG_TRACE
#define DEB_JOIN_AGG(arglist) do { g_eventLogger->info arglist ; } while (0)
static void dumpWordsToLog(Uint32 instance_no,
                           const char *label,
                           const Uint32 *buf,
                           Uint32 len) {
  char line[256];
  int pos = 0;
  g_eventLogger->info("(%u)DBSPJ %s (%u words):", instance_no, label, len);
  for (Uint32 i = 0; i < len; i++) {
    pos += snprintf(line + pos, sizeof(line) - pos, " 0x%08x", buf[i]);
    if ((i % 6) == 5 || i == len - 1) {
      g_eventLogger->info("  [%u..] %s", i - (i % 6), line);
      pos = 0;
    }
  }
}
#else
#define DEB_JOIN_AGG(arglist) do { } while (0)
#endif

#ifdef DEBUG_MATCH
#define DEB_MATCH(arglist) do { g_eventLogger->info arglist ; } while (0)
#else
#define DEB_MATCH(arglist) do { } while (0)
#endif

extern EventLogger* g_eventLogger;
extern Uint32 ErrorSignalReceive;
extern Uint32 ErrorMaxSegmentsToSeize;

static constexpr Uint32 ZCORRUPT_KEY_UNABLE_TO_XFRM = 290;

/**
 * 12 bits are used to represent the 'parent-row-correlation-id'.
 * Effectively limiting max rows in a batch. Also used to limit
 * the 'capacity' of the 'mapped' RowCollection
 */
static constexpr Uint32 MaxCorrelationId = (1 << 12);

/**
 * RONDB-1124: the batch DBSPJ gives a scan whose rows stay in the data
 * node (Dbspj::setLocalBatchSizes), rows and bytes. 990 rows is the batch
 * of a well configured API (BatchSize), 131072 bytes is what the NDB API
 * sends for a scan in a CTE body: 132 bytes a row at 990 rows.
 */
static constexpr Uint32 LocalBatchRows = 990;
static constexpr Uint32 LocalBatchBytes = 131072;

/**
 * RONDB-1124: the attribute information of one SCAN_FRAGREQ.
 *
 * DBTUP stores it as the scan's stored procedure and refuses 32768 words
 * or more (ZATTR_BUFFER_SIZE in Dbtup.hpp, error 874,
 * ZSTORED_TOO_MUCH_ATTRINFO_ERROR).  A scan with a parent that takes
 * values from its parents gets a block of them with every range, one for
 * each parent row, and the blocks of a fragment go in that fragment's
 * request (scanFrag_appendRange, scanFrag_send).  No request gathers
 * more than DBTUP takes:
 * - the NDB API gives the scan above a batch whose rows fit at the
 *   largest size of the values (NdbQueryOperationImpl::
 *   calculateBatchedRows), and setLocalBatchSizes leaves that batch as
 *   it is;
 * - scanFrag_appendRange stops the query with DBTUP's error when a
 *   fragment's blocks reach the limit all the same, as with a client
 *   that set no such batch, before the request is built and sent.
 */
static constexpr Uint32 MaxScanAttrInfoWords = 32768;
static constexpr Uint32 ScanAttrInfoTooLongError = 874;

/**
 * The most rows of a batch of a scan of a CTE whose rows go to the NDB
 * API, and of any scan of a CTE on a node whose DBLQH sends all rows of a
 * batch from one signal (ndbd_support_cte_scan_rt_break).
 */
static constexpr Uint32 CteScanBatchNoBreak = 256;

/**
 * RONDB-1124: the rows of the reply of a batch of CTE lookups that one
 * signal runs (cte_lookup_batch_runRows); the rest goes on from a
 * CONTINUEB.  A reply is up to CteLookupBatchReq::MaxKeys rows, and each
 * row is run as the row of a TRANSID_AI is: it may send a key request or
 * add a key to the batch of the next tree node.  At an estimated 500 ns a
 * row, 20 rows are about the 10 microseconds a signal should execute.
 * The figure is an estimate, not measured.
 */
static constexpr Uint32 CteBatchRowsPerSignal = 20;

/* RONDB-1124: the measured time of the signals that run those rows
 * (SignalLoopTime.hpp, compiled in by DEBUG_SIGNAL_LOOP_TIME), of the
 * executing thread.  DUMP 2370 prints and clears it. */
#ifdef DEBUG_SIGNAL_LOOP_TIME
static thread_local SignalLoopStat t_cteBatchRowsStat;
#endif

/**
 * The correlation ids of the rows a leaf scan sends to the API stay
 * below 0x8000.  A leaf's ids are not parent ids, so they are not held
 * to MaxCorrelationId, but the API keeps the top bit of a 16-bit tuple
 * id for its firstMatch skip flag (skipTupleFlag in
 * NdbQueryOperation.cpp, which asserts that it is clear), and DBLQH
 * forms a row's id as corrIdStart plus the row's number in its batch,
 * so an id of 0x10000 would also carry into the parent id above it.
 */
static constexpr Uint32 MaxLeafCorrelationId = (1 << 15);

/**
 * Limits for job-buffer congestion control, counted in number of
 * outstanding signal in a SPJ-request:
 *
 * If 'HighlyCongestedLimit' is reached, we start to defer LQHKEYREQ signals
 * by buffering the *parent-row* of the LQHKEYREQ, and storing its
 * correlation-id. (The LQHKEYREQ is not sent yet)
 *
 * When the reach 'MildlyCongestedLimit' we start resuming deferred
 * LQHKEYREQ signals by iterating the stored correlation-id's, locate the
 * related buffered row, which is then used to produce LQHKEYREQ's.
 * (See ::resumeCongestedNode())
 *
 * We will resume maximum 'ResumeCongestedQuota' LQHKEYREQ signals at
 * once. This serves both as a realtime break for the scheduler, and as a
 * mechanism for keeping the congestion level at ~MildlyCongestedLimit.
 * Note that we *do not* CONTINUEB when we take a real time break - Instead
 * we wait for the congestion level to reach 'MildlyCongestedLimit' again, which
 * will resume more LQHKEYREQ's. The intention of this is to leave some slack
 * for further incoming parent-rows to immediately create LQHKEYREQ's,
 * without these also having to be deferred.
 */
static constexpr Uint32 HighlyCongestedLimit = 256;
static constexpr Uint32 MildlyCongestedLimit = (HighlyCongestedLimit / 2);
static constexpr Uint32 ResumeCongestedQuota = 32;

/**
 * Error insert 17549 (ERROR_codes.txt) lowers the limits to 8 and 2
 * signals, so that a query of a few thousand rows is held back by
 * congestion control over and over.  Only the reply of a lookup resumes
 * held-back rows (maybeResumeCongestedNodes), and after the last one
 * each scan with a batch outstanding still counts one signal: the mild
 * limit stays at 2 so that a tree with two scans, an index scan below
 * the root scan, does not keep its rows held back for good.
 */
Uint32 Dbspj::highlyCongestedLimit() const {
  return ERROR_INSERTED(17549) ? Uint32(8) : HighlyCongestedLimit;
}

Uint32 Dbspj::mildlyCongestedLimit() const {
  return ERROR_INSERTED(17549) ? Uint32(2) : MildlyCongestedLimit;
}

#ifdef VM_TRACE
/**
 * DEBUG options for different parts of SPJ block.
 * Comment out those part you don't want DEBUG'ed.
 */
//#define DEBUG(x) ndbout << "DBSPJ: "<< x << endl
//#define DEBUG_DICT(x) ndbout << "DBSPJ: "<< x << endl
//#define DEBUG_LQHKEYREQ
//#define DEBUG_SCAN_FRAGREQ
#endif

/**
 * Provide empty defs for those DEBUGs which has to be defined.
 */
#if !defined(DEBUG)
#define DEBUG(x)
#endif

#if !defined(DEBUG_DICT)
#define DEBUG_DICT(x)
#endif

#define DEBUG_CRASH() ndbassert(false)

const Ptr<Dbspj::TreeNode> Dbspj::NullTreeNodePtr(0, RNIL);
const Dbspj::RowRef Dbspj::NullRowRef = {RNIL, GLOBAL_PAGE_SIZE_WORDS};

/**
 * The guarded pointers add an extra level of safety where incoming
 * signals refers internal objects via an 'i-pointer'. The getPtr()
 * method itself offer little protection against 'out of bounds' i-pointers.
 * Thus we maintain the guarded pointers in an internal hash list as well.
 * Using the hash list for looking up untrusty 'i-pointer' guarantees that
 * only valid i-pointers will find their real objects.
 */
void Dbspj::insertGuardedPtr(Ptr<Request> requestPtr,
                             Ptr<TreeNode> treeNodePtr) {
  treeNodePtr.p->key = treeNodePtr.i;
  m_treenode_hash.add(treeNodePtr);
}

void Dbspj::removeGuardedPtr(Ptr<TreeNode> treeNodePtr) {
  m_treenode_hash.remove(treeNodePtr);
}

inline bool Dbspj::getGuardedPtr(Ptr<TreeNode> &treeNodePtr, Uint32 ptrI) {
  /**
   * We could have looked up the pointer directly with getPtr(). However that
   * is regarded unsafe for a 'guarded pointer', as there is no checks
   * in getPtr() for the page_no / pos being within legal bounds.
   * So we use our internal (trusted) hash structures instead and search
   * for an object with the specified 'i-pointer'.
   */
  const bool found = m_treenode_hash.find(treeNodePtr, ptrI);
#if !defined(NDEBUG)
  if (found) {
    Ptr<TreeNode> check;
    ndbrequire(m_treenode_pool.getPtr(check, ptrI));
    ndbassert(check.p == treeNodePtr.p);
    ndbassert(check.i == treeNodePtr.i);
  }
#endif
  return found;
}

void Dbspj::insertGuardedPtr(Ptr<Request> requestPtr,
                             Ptr<ScanFragHandle> scanFragPtr) {
  scanFragPtr.p->key = scanFragPtr.i;
  m_scanfraghandle_hash.add(scanFragPtr);
}

void Dbspj::removeGuardedPtr(Ptr<ScanFragHandle> scanFragPtr) {
  m_scanfraghandle_hash.remove(scanFragPtr);
}

inline bool Dbspj::getGuardedPtr(Ptr<ScanFragHandle> &scanFragPtr,
                                 Uint32 ptrI) {
  const bool found = m_scanfraghandle_hash.find(scanFragPtr, ptrI);
#if !defined(NDEBUG)
  if (found) {
    Ptr<ScanFragHandle> check;
    ndbrequire(m_scanfraghandle_pool.getPtr(check, ptrI));
    ndbassert(check.p == scanFragPtr.p);
    ndbassert(check.i == scanFragPtr.i);
  }
#endif
  return found;
}

void Dbspj::execSIGNAL_DROPPED_REP(Signal *signal) {
  /* An incoming signal was dropped, handle it.
   * Dropped signal really means that we ran out of
   * long signal buffering to store its sections.
   */
  jamEntry();

  if (!assembleDroppedFragments(signal)) {
    jam();
    return;
  }

  const SignalDroppedRep *rep = (SignalDroppedRep *)&signal->theData[0];
  const Uint32 originalGSN = rep->originalGsn;

  DEBUG("SignalDroppedRep received for GSN " << originalGSN);

  switch (originalGSN) {
    case GSN_LQHKEYREQ:  // TC -> SPJ
    {
      jam();
      const LqhKeyReq *const truncatedLqhKeyReq =
          reinterpret_cast<const LqhKeyReq *>(&rep->originalData[0]);

      handle_early_lqhkey_ref(signal, truncatedLqhKeyReq,
                              DbspjErr::OutOfSectionMemory);
      break;
    }
    case GSN_SCAN_FRAGREQ:  // TC -> SPJ
    {
      jam();
      /* Get information necessary to send SCAN_FRAGREF back to TC */
      // TODO : Handle dropped signal fragments

      const ScanFragReq *const truncatedScanFragReq =
          reinterpret_cast<const ScanFragReq *>(&rep->originalData[0]);

      handle_early_scanfrag_ref(signal, truncatedScanFragReq,
                                DbspjErr::OutOfSectionMemory);
      break;
    }
    case GSN_TRANSID_AI:  // TUP -> SPJ
    {
      jam();
      const TransIdAI *const truncatedTransIdAI =
          reinterpret_cast<const TransIdAI *>(&rep->originalData[0]);
      const Uint32 ptrI = truncatedTransIdAI->connectPtr;

      Ptr<TreeNode> treeNodePtr;
      ndbrequire(getGuardedPtr(treeNodePtr, ptrI));
      Ptr<Request> requestPtr;
      ndbrequire(
          m_request_pool.getPtr(requestPtr, treeNodePtr.p->m_requestPtrI));

      /**
       * Register signal as arrived -> 'done' if this completed this treeNode
       */
      ndbassert(treeNodePtr.p->m_info && treeNodePtr.p->m_info->m_countSignal);
      (this->*(treeNodePtr.p->m_info->m_countSignal))(signal, requestPtr,
                                                      treeNodePtr, 1);

      abort(signal, requestPtr, DbspjErr::OutOfSectionMemory);
      break;
    }
    case GSN_CTE_LOOKUP_CONF:  // LQH -> SPJ, with a section
    {
      /* A CONF with a section: the rows of a batch of a CTE lookup in the
       * middle of an aggregation chain (possibly fragmented,
       * cte_lookup_batch_intermediate_plan.md), or a G2b cached payload.
       * The reply is retired as execCTE_LOOKUP_CONF retires it, one
       * count for the probe or the batch, and as its rows are lost the
       * request is aborted.  The sender in the header is the DBLQH that
       * sent the CONF. */
      jam();
      const CteLookupConf *const truncatedConf =
          reinterpret_cast<const CteLookupConf *>(&rep->originalData[0]);
      Ptr<TreeNode> treeNodePtr;
      ndbrequire(
          m_treenode_pool.getPtr(treeNodePtr, truncatedConf->senderData));
      Ptr<Request> requestPtr;
      ndbrequire(
          m_request_pool.getPtr(requestPtr, treeNodePtr.p->m_requestPtrI));
      cte_lookup_countReplies(requestPtr, treeNodePtr,
                              refToNode(signal->getSendersBlockRef()), 1);
      abort(signal, requestPtr, DbspjErr::OutOfSectionMemory);
      checkBatchComplete(signal, requestPtr);
      break;
    }
    default:
      jam();
      /* Don't expect dropped signals for other GSNs */
      SimulatedBlock::execSIGNAL_DROPPED_REP(signal);
  }

#ifdef ERROR_INSERT
  if (ErrorSignalReceive == DBSPJ) {
    jam();
    ErrorSignalReceive = 0;
  }
#endif

  return;
}

inline Uint32 Dbspj::TableRecord::checkTableError(Uint32 schemaVersion) const {
  DEBUG_DICT("Dbspj::TableRecord::checkTableError"
             << ", m_flags: " << m_flags
             << ", m_currentSchemaVersion: " << m_currentSchemaVersion
             << ", check schemaVersion: " << schemaVersion);

  if (!get_enabled()) return DbspjErr::NoSuchTable;
  if (get_dropping()) return DbspjErr::DropTableInProgress;
  if (table_version_major(schemaVersion) !=
      table_version_major(m_currentSchemaVersion))
    return DbspjErr::WrongSchemaVersion;

  return 0;
}

// create table prepare
void Dbspj::execTC_SCHVERREQ(Signal *signal) {
  jamEntry();
  if (!assembleFragments(signal)) {
    jam();
    return;
  }
  const TcSchVerReq *req = CAST_CONSTPTR(TcSchVerReq, signal->getDataPtr());
  const Uint32 tableId = req->tableId;
  const Uint32 senderRef = req->senderRef;
  const Uint32 senderData = req->senderData;

  DEBUG_DICT("Dbspj::execTC_SCHVERREQ"
             << ", tableId: " << tableId << ", version: " << req->tableVersion);

  TableRecordPtr tablePtr;
  tablePtr.i = tableId;
  ptrCheckGuard(tablePtr, c_tabrecFilesize, m_tableRecord);

  ndbrequire(tablePtr.p->get_prepared() == false);
  ndbrequire(tablePtr.p->get_enabled() == false);
  new (tablePtr.p) TableRecord(req->tableVersion);
  tablePtr.p->m_partition_hash_base_key_count =
      (Uint8)getPartitionHashBaseKeyCount(req->partitionHash);
  tablePtr.p->m_partition_hash_detail_key_count =
      (Uint8)getPartitionHashDetailKeyCount(req->partitionHash);
  tablePtr.p->m_partition_hash_fanout =
      (Uint16)getPartitionHashFanout(req->partitionHash);

  if (req->readBackup) {
    jam();
    tablePtr.p->m_flags |= TableRecord::TR_READ_BACKUP;
  }

  if (req->fullyReplicated) {
    jam();
    tablePtr.p->m_flags |= TableRecord::TR_FULLY_REPLICATED;
  }

  if (req->hashFunctionFlag)
  {
    jam();
    tablePtr.p->m_flags |= TableRecord::TR_HASH_FUNCTION;
  }

  DEB_HASH(("(%u) spj_index(%u) hashFunctionFlag: %u",
            instance(),
            tableId,
            req->hashFunctionFlag));

  /**
   * NOTE: Even if there are more information, like
   * 'tableType', 'noOfPrimaryKeys'etc available from
   * TcSchVerReq, we do *not* store that in TableRecord.
   * Instead this information is retrieved on demand from
   * g_key_descriptor_pool where it is readily available.
   * The 'contract' for consistency of this information is
   * such that:
   * 1) g_key_descriptor[ENTRY] will be populated *before*
   *    any blocks receiving CREATE_TAB_REQ (or equivalent).
   * 2) g_key_descriptor[ENTRY] will be invalidated *after*
   *    all blocks sent DROP_TAB_CONF (commit)
   * Thus, this info is consistent whenever required by SPJ.
   */
  TcSchVerConf *conf = (TcSchVerConf *)signal->getDataPtr();
  conf->senderRef = reference();
  conf->senderData = senderData;
  sendSignal(senderRef, GSN_TC_SCHVERCONF, signal, TcSchVerConf::SignalLength,
             JBB);
}  // Dbspj::execTC_SCHVERREQ()

// create table commit
void Dbspj::execTAB_COMMITREQ(Signal *signal) {
  jamEntry();
  const Uint32 senderData = signal->theData[0];
  const Uint32 senderRef = signal->theData[1];
  const Uint32 tableId = signal->theData[2];

  DEBUG_DICT("Dbspj::execTAB_COMMITREQ"
             << ", tableId: " << tableId);

  TableRecordPtr tablePtr;
  tablePtr.i = tableId;
  ptrCheckGuard(tablePtr, c_tabrecFilesize, m_tableRecord);

  ndbrequire(tablePtr.p->get_prepared() == true);
  ndbrequire(tablePtr.p->get_enabled() == false);
  tablePtr.p->set_enabled(true);
  tablePtr.p->set_prepared(false);
  tablePtr.p->set_dropping(false);

  signal->theData[0] = senderData;
  signal->theData[1] = reference();
  signal->theData[2] = tableId;
  sendSignal(senderRef, GSN_TAB_COMMITCONF, signal, 3, JBB);
}  // Dbspj::execTAB_COMMITREQ

void Dbspj::execPREP_DROP_TAB_REQ(Signal *signal) {
  jamEntry();

  PrepDropTabReq *req = (PrepDropTabReq *)signal->getDataPtr();
  const Uint32 tableId = req->tableId;
  const Uint32 senderRef = req->senderRef;
  const Uint32 senderData = req->senderData;

  DEBUG_DICT("Dbspj::execPREP_DROP_TAB_REQ"
             << ", tableId: " << tableId);

  TableRecordPtr tablePtr;
  tablePtr.i = tableId;
  ptrCheckGuard(tablePtr, c_tabrecFilesize, m_tableRecord);

  if (!tablePtr.p->get_enabled()) {
    jam();
    PrepDropTabRef *ref = (PrepDropTabRef *)signal->getDataPtrSend();
    ref->senderRef = reference();
    ref->senderData = senderData;
    ref->tableId = tableId;
    ref->errorCode = PrepDropTabRef::NoSuchTable;
    sendSignal(senderRef, GSN_PREP_DROP_TAB_REF, signal,
               PrepDropTabRef::SignalLength, JBB);
    return;
  }

  if (tablePtr.p->get_dropping()) {
    jam();
    PrepDropTabRef *ref = (PrepDropTabRef *)signal->getDataPtrSend();
    ref->senderRef = reference();
    ref->senderData = senderData;
    ref->tableId = tableId;
    ref->errorCode = PrepDropTabRef::DropInProgress;
    sendSignal(senderRef, GSN_PREP_DROP_TAB_REF, signal,
               PrepDropTabRef::SignalLength, JBB);
    return;
  }

  tablePtr.p->set_dropping(true);
  tablePtr.p->set_prepared(false);

  PrepDropTabConf *conf = (PrepDropTabConf *)signal->getDataPtrSend();
  conf->tableId = tableId;
  conf->senderRef = reference();
  conf->senderData = senderData;
  sendSignal(senderRef, GSN_PREP_DROP_TAB_CONF, signal,
             PrepDropTabConf::SignalLength, JBB);
}  // Dbspj::execPREP_DROP_TAB_REQ

void Dbspj::execDROP_TAB_REQ(Signal *signal) {
  jamEntry();

  const DropTabReq *req = (DropTabReq *)signal->getDataPtr();
  const Uint32 tableId = req->tableId;
  const Uint32 senderRef = req->senderRef;
  const Uint32 senderData = req->senderData;
  DropTabReq::RequestType rt = (DropTabReq::RequestType)req->requestType;

  DEBUG_DICT("Dbspj::execDROP_TAB_REQ"
             << ", tableId: " << tableId);

  TableRecordPtr tablePtr;
  tablePtr.i = tableId;
  ptrCheckGuard(tablePtr, c_tabrecFilesize, m_tableRecord);

  if (rt == DropTabReq::OnlineDropTab) {
    if (!tablePtr.p->get_enabled()) {
      jam();
      DropTabRef *ref = (DropTabRef *)signal->getDataPtrSend();
      ref->senderRef = reference();
      ref->senderData = senderData;
      ref->tableId = tableId;
      ref->errorCode = DropTabRef::NoSuchTable;
      sendSignal(senderRef, GSN_DROP_TAB_REF, signal, DropTabRef::SignalLength,
                 JBB);
      return;
    }
    if (!tablePtr.p->get_dropping()) {
      jam();
      DropTabRef *ref = (DropTabRef *)signal->getDataPtrSend();
      ref->senderRef = reference();
      ref->senderData = senderData;
      ref->tableId = tableId;
      ref->errorCode = DropTabRef::DropWoPrep;
      sendSignal(senderRef, GSN_DROP_TAB_REF, signal, DropTabRef::SignalLength,
                 JBB);
      return;
    }
  }

  tablePtr.p->set_enabled(false);
  tablePtr.p->set_prepared(false);
  tablePtr.p->set_dropping(false);

  DropTabConf *conf = (DropTabConf *)signal->getDataPtrSend();
  conf->tableId = tableId;
  conf->senderRef = reference();
  conf->senderData = senderData;
  sendSignal(senderRef, GSN_DROP_TAB_CONF, signal,
             PrepDropTabConf::SignalLength, JBB);
}  // Dbspj::execDROP_TAB_REQ

void Dbspj::execALTER_TAB_REQ(Signal *signal) {
  jamEntry();

  const AlterTabReq *req = (const AlterTabReq *)signal->getDataPtr();
  const Uint32 tableId = req->tableId;
  const Uint32 senderRef = req->senderRef;
  const Uint32 senderData = req->senderData;
  const Uint32 tableVersion = req->tableVersion;
  const Uint32 newTableVersion = req->newTableVersion;
  AlterTabReq::RequestType requestType =
      (AlterTabReq::RequestType)req->requestType;
  D("ALTER_TAB_REQ(SPJ)");

  DEBUG_DICT("Dbspj::execALTER_TAB_REQ"
             << ", tableId: " << tableId << ", version: " << tableVersion
             << " --> " << newTableVersion);

  TableRecordPtr tablePtr;
  tablePtr.i = tableId;
  ptrCheckGuard(tablePtr, c_tabrecFilesize, m_tableRecord);

  switch (requestType) {
    case AlterTabReq::AlterTablePrepare:
      jam();
      break;
    case AlterTabReq::AlterTableRevert:
      jam();
      tablePtr.p->m_currentSchemaVersion = tableVersion;
      break;
    case AlterTabReq::AlterTableCommit:
      jam();
      tablePtr.p->m_currentSchemaVersion = newTableVersion;
      if (AlterTableReq::getReadBackupFlag(req->changeMask)) {
        /**
         * We simply swap the flag, the preparatory work for this
         * change is done in DBTC.
         */
        if ((tablePtr.p->m_flags & TableRecord::TR_READ_BACKUP) != 0) {
          jam();
          /* Reset Read Backup flag */
          tablePtr.p->m_flags &= (~(TableRecord::TR_READ_BACKUP));
        } else {
          jam();
          /* Set Read Backup flag */
          tablePtr.p->m_flags |= TableRecord::TR_READ_BACKUP;
        }
      }
      break;
    default:
      ndbabort();
  }

  AlterTabConf *conf = (AlterTabConf *)signal->getDataPtrSend();
  conf->senderRef = reference();
  conf->senderData = senderData;
  conf->connectPtr = RNIL;
  sendSignal(senderRef, GSN_ALTER_TAB_CONF, signal, AlterTabConf::SignalLength,
             JBB);
}  // Dbspj::execALTER_TAB_REQ

/** A noop for now.*/
void Dbspj::execREAD_CONFIG_REQ(Signal *signal) {
  jamEntry();
  const ReadConfigReq req =
      *reinterpret_cast<const ReadConfigReq *>(signal->getDataPtr());

  Pool_context pc;
  pc.m_block = this;

  DEBUG("execREAD_CONFIG_REQ");
  DEBUG("sizeof(Request): " << sizeof(Request)
                            << " sizeof(TreeNode): " << sizeof(TreeNode));

  m_arenaAllocator.init(1024, RT_SPJ_ARENA_BLOCK, pc);
  m_request_pool.arena_pool_init(&m_arenaAllocator, RT_SPJ_REQUEST, pc);
  m_treenode_pool.arena_pool_init(&m_arenaAllocator, RT_SPJ_TREENODE, pc);
  m_scanfraghandle_pool.arena_pool_init(&m_arenaAllocator, RT_SPJ_SCANFRAG, pc);
  m_lookup_request_hash.setSize(16);
  m_scan_request_hash.setSize(16);
  m_treenode_hash.setSize(256);
  m_scanfraghandle_hash.setSize(1024);
  void *ptr = m_ctx.m_mm.get_memroot();
  m_page_pool.set((RowPage *)ptr, (Uint32)~0);

  Record_info ri;
  Dependency_map::createRecordInfo(ri, RT_SPJ_DATABUFFER);
  m_dependency_map_pool.init(&m_arenaAllocator, ri, pc);

  {
    const ndb_mgm_configuration_iterator *p =
        m_ctx.m_config.getOwnConfigIterator();
    ndbrequire(p != 0);

    ndbrequire(!ndb_mgm_get_int_parameter(p, CFG_SPJ_TABLE, &c_tabrecFilesize));
  }
  m_tableRecord = (TableRecord *)allocRecord("TableRecord", sizeof(TableRecord),
                                             c_tabrecFilesize);

  TableRecordPtr tablePtr;
  for (tablePtr.i = 0; tablePtr.i < c_tabrecFilesize; tablePtr.i++) {
    ptrAss(tablePtr, m_tableRecord);
    new (tablePtr.p) TableRecord;
  }  // for

  ReadConfigConf *const conf =
      reinterpret_cast<ReadConfigConf *>(signal->getDataPtrSend());
  conf->senderRef = reference();
  conf->senderData = req.senderData;

  sendSignal(req.senderRef, GSN_READ_CONFIG_CONF, signal,
             ReadConfigConf::SignalLength, JBB);
}  // Dbspj::execREAD_CONF_REQ()

static Uint32 f_STTOR_REF = 0;

void Dbspj::cteOwnerNodes(const Request *req, Uint32 cteIdx,
                          NdbNodeBitmask &mask) const {
  const Uint32 cnt = cteOwnerCount(req, cteIdx);
  for (Uint32 k = 0; k < cnt; k++) {
    mask.set(cteOwnerNode(req, cteIdx, k));
  }
}

void Dbspj::execSTTOR(Signal *signal) {
  // #define UNIT_TEST_DATABUFFER2

  jamEntry();
  /* START CASE */
  const Uint16 tphase = signal->theData[1];
  f_STTOR_REF = signal->getSendersBlockRef();

  if (tphase == 1) {
    jam();
    signal->theData[0] = 0;  // 0 -> Start the releaseGlobal() 'thread'
    signal->theData[1] = 0;  // 0 -> ... and sample usage statistics
    sendSignalWithDelay(reference(), GSN_CONTINUEB, signal, 1000, 2);
    c_tc = (Dbtc *)globalData.getBlock(DBTC, instance());
  }

  if (tphase == 4) {
    jam();

    signal->theData[0] = reference();
    sendSignal(NDBCNTR_REF, GSN_READ_NODESREQ, signal, 1, JBB);
    return;
  }

  sendSTTORRY(signal);

#ifdef UNIT_TEST_DATABUFFER2
  if (tphase == 120) {
    g_eventLogger->info("basic test of ArenaPool / DataBuffer");

    for (Uint32 i = 0; i < 100; i++) {
      ArenaHead ah;
      if (!m_arenaAllocator.seize(ah)) {
        g_eventLogger->info("Failed to allocate arena");
        break;
      }

      g_eventLogger->info("*** LOOP %u", i);
      Uint32 sum = 0;
      Dependency_map::Head head;
      LocalArenaPool<DataBufferSegment<14>> pool(ah, m_dependency_map_pool);
      for (Uint32 j = 0; j < 100; j++) {
        Uint32 sz = rand() % 1000;
        if (0) g_eventLogger->info("adding %u", sz);
        Local_dependency_map list(pool, head);
        for (Uint32 i = 0; i < sz; i++) signal->theData[i] = sum + i;
        list.append(signal->theData, sz);
        sum += sz;
      }

      {
        ndbrequire(head.getSize() == sum);
        Local_dependency_map list(pool, head);
        Dependency_map::ConstDataBufferIterator it;
        Uint32 cnt = 0;
        for (list.first(it); !it.isNull(); list.next(it)) {
          ndbrequire(*it.data == cnt);
          cnt++;
        }

        ndbrequire(cnt == sum);
      }

      Resource_limit rl;
      if (m_ctx.m_mm.get_resource_limit(RG_QUERY_MEMORY, rl))
      {
        g_eventLogger->info("Resource %d min: %d max: %d curr: %d", 7, rl.m_min,
                            rl.m_max, rl.m_curr);
      }

      {
        g_eventLogger->info("release map");
        Local_dependency_map list(pool, head);
        list.release();
      }

      g_eventLogger->info("release all");
      m_arenaAllocator.release(ah);
      g_eventLogger->info("*** LOOP %u sum: %u", i, sum);
    }
  }
#endif
}  // Dbspj::execSTTOR()

void Dbspj::sendSTTORRY(Signal *signal) {
  signal->theData[0] = 0;
  signal->theData[1] = 0; /* BLOCK CATEGORY */
  signal->theData[2] = 0; /* SIGNAL VERSION NUMBER */
  signal->theData[3] = 4;
  signal->theData[4] = 7; /* Build data node list for CTE routing */
#ifdef UNIT_TEST_DATABUFFER2
  signal->theData[5] = 120; /* Start phase end*/
#else
  signal->theData[5] = 255;
#endif
  signal->theData[6] = 255;
  sendSignal(f_STTOR_REF, GSN_STTORRY, signal, 7, JBB);
}

void Dbspj::execREAD_NODESCONF(Signal *signal) {
  jamEntry();

  ReadNodesConf *const conf = (ReadNodesConf *)signal->getDataPtr();
  {
    ndbrequire(signal->getNoOfSections() == 1);
    SegmentedSectionPtr ptr;
    SectionHandle handle(this, signal);
    ndbrequire(handle.getSection(ptr, 0));
    ndbrequire(ptr.sz == 5 * NdbNodeBitmask::Size);
    copy((Uint32 *)&conf->definedNodes.rep.data, ptr);
    releaseSections(handle);
  }

  if (getNodeState().getNodeRestartInProgress()) {
    jam();
    c_alive_nodes = conf->startedNodes;
    c_alive_nodes.set(getOwnNodeId());
  } else {
    jam();
    c_alive_nodes = conf->startingNodes;
    NdbNodeBitmask tmp = conf->startedNodes;
    c_alive_nodes.bitOR(tmp);
  }

  for (Uint32 i = 0; i < MAX_NDB_NODES; i++) {
    m_location_domain_id[i] = 0;
  }

  ndb_mgm_configuration_iterator *p_iter =
      ndb_mgm_create_configuration_iterator(m_ctx.m_config.getClusterConfig(),
                                            CFG_SECTION_NODE);
  for (ndb_mgm_first(p_iter); ndb_mgm_valid(p_iter); ndb_mgm_next(p_iter)) {
    jam();
    Uint32 location_domain_id = 0;
    Uint32 nodeId = 0;
    Uint32 nodeType = 0;
    ndbrequire(!ndb_mgm_get_int_parameter(p_iter, CFG_NODE_ID, &nodeId) &&
               nodeId != 0);
    jamLine(Uint16(nodeId));
    ndbrequire(
        !ndb_mgm_get_int_parameter(p_iter, CFG_TYPE_OF_SECTION, &nodeType));
    ndbrequire(nodeId != 0);
    if (nodeType != NODE_TYPE_DB) {
      jam();
      continue;
    }
    ndbrequire(nodeId < MAX_NDB_NODES);
    ndb_mgm_get_int_parameter(p_iter, CFG_LOCATION_DOMAIN_ID,
                              &location_domain_id);
    m_location_domain_id[nodeId] = location_domain_id;
  }
  ndb_mgm_destroy_iterator(p_iter);
  sendSTTORRY(signal);
}

void Dbspj::execSET_DOMAIN_ID_REQ(Signal *signal) {
  jamEntry();
  const SetDomainIdReq* const req =
    (const SetDomainIdReq *)signal->getDataPtr();
  Uint32 senderId = req->senderId;
  BlockReference senderRef = req->senderRef;
  NodeId changeNodeId = req->changeNodeId;
  Uint32 locationDomainId = req->locationDomainId;

  /* Change the location domain id of the changeNodeId */
  ndbrequire(1 <= changeNodeId && changeNodeId <= MAX_NODES_ID);
  m_location_domain_id[changeNodeId] = locationDomainId;

  /* Send response back, this should never fail, so always CONF */
  SetDomainIdConf* const conf = (SetDomainIdConf*)signal->getDataPtrSend();
  conf->senderId = senderId;
  conf->senderRef = reference();
  conf->changeNodeId = changeNodeId;
  conf->locationDomainId = locationDomainId;
  sendSignal(senderRef,
             GSN_SET_DOMAIN_ID_CONF,
             signal,
             SetDomainIdConf::SignalLength,
             JBB);
}

void Dbspj::execINCL_NODEREQ(Signal *signal) {
  jamEntry();
  const Uint32 senderRef = signal->theData[0];
  const Uint32 nodeId = signal->theData[1];

  ndbrequire(!c_alive_nodes.get(nodeId));
  c_alive_nodes.set(nodeId);

  signal->theData[0] = nodeId;
  signal->theData[1] = reference();
  sendSignal(senderRef, GSN_INCL_NODECONF, signal, 2, JBB);
}

void Dbspj::execNODE_FAILREP(Signal *signal) {
  jamEntry();

  NodeFailRep *rep = (NodeFailRep *)signal->getDataPtr();
  if (signal->getLength() == NodeFailRep::SignalLength) {
    ndbrequire(signal->getNoOfSections() == 1);
    ndbrequire(getNodeInfo(refToNode(signal->getSendersBlockRef())).m_version);
    SegmentedSectionPtr ptr;
    SectionHandle handle(this, signal);
    ndbrequire(handle.getSection(ptr, 0));
    memset(rep->theNodes, 0, sizeof(rep->theNodes));
    copy(rep->theNodes, ptr);
    releaseSections(handle);
  } else {
    memset(rep->theNodes + NdbNodeBitmask48::Size, 0, _NDB_NBM_DIFF_BYTES);
  }
  NdbNodeBitmask failed;
  failed.assign(NdbNodeBitmask::Size, rep->theNodes);

  c_alive_nodes.bitANDC(failed);

  /* Clean up possibly fragmented signals being received or sent */
  for (Uint32 node = 1; node < MAX_NDB_NODES; node++) {
    if (failed.get(node)) {
      jam();
      simBlockNodeFailure(signal, node);
    }  // if
  }    // for

  signal->theData[0] = 1;
  signal->theData[1] = 0;
  failed.copyto(NdbNodeBitmask::Size, signal->theData + 2);
  LinearSectionPtr lsptr[3];
  lsptr[0].p = signal->theData + 2;
  lsptr[0].sz = failed.getPackedLengthInWords();
  sendSignal(reference(), GSN_CONTINUEB, signal, 2, JBB, lsptr, 1);
}

void Dbspj::execAPI_FAILREQ(Signal *signal) {
  jamEntry();
  Uint32 failedApiNode = signal->theData[0];
  Uint32 ref = signal->theData[1];

  /**
   * We only need to care about lookups
   *   as SCAN's are aborted by DBTC
   *
   * As SPJ does not receive / send fragmented signals
   *   directly to API nodes, simBlockNodeFailure()
   *   should not really be required - assert this.
   */
  Uint32 elementsCleaned = simBlockNodeFailure(signal, failedApiNode);
  ndbassert(elementsCleaned == 0);  // As SPJ has no fragmented API signals
  (void)elementsCleaned;            // Avoid compiler error

  signal->theData[0] = failedApiNode;
  signal->theData[1] = reference();
  sendSignal(ref, GSN_API_FAILCONF, signal, 2, JBB);
}

void Dbspj::execCONTINUEB(Signal *signal) {
  jamEntry();
  switch (signal->theData[0]) {
    case 0:
      releaseGlobal(signal);
      return;
    case 1:
      nodeFail_checkRequests(signal);
      return;
    case 2:
      nodeFail_checkRequests(signal);
      return;
    case 3: {
      Ptr<TreeNode> treeNodePtr;
      Ptr<Request> requestPtr;
      ndbrequire(getGuardedPtr(treeNodePtr, signal->theData[1]));
      ndbrequire(
          m_request_pool.getPtr(requestPtr, treeNodePtr.p->m_requestPtrI));
      const Uint32 err =
          scanFrag_sendDihGetNodesReq(signal, requestPtr, treeNodePtr);
      if (unlikely(err != 0)) {
        /**
         * As in execDIH_SCAN_TAB_CONF. Ignoring it started the scan with
         * unresolved fragments (m_ref 0), which stopped the node in
         * getNodeInfo(0) (R-3).
         */
        jam();
        abort(signal, requestPtr, err);
      }
      checkPrepareComplete(signal, requestPtr);
      return;
    }
    case 4: {
      /* RONDB-1124: the rows of the reply of a batch of CTE lookups, after
       * a real-time break (cte_lookup_batch_runRows).  The reply holds an
       * outstanding count of the request until its last row, so the tree
       * node and the request are still there. */
      jam();
      SIGNAL_LOOP_TIME_CONT(&t_cteBatchRowsStat, signal);
      Ptr<TreeNode> treeNodePtr;
      Ptr<Request> requestPtr;
      ndbrequire(getGuardedPtr(treeNodePtr, signal->theData[1]));
      ndbrequire(
          m_request_pool.getPtr(requestPtr, treeNodePtr.p->m_requestPtrI));
      const Uint32 rowsPtrI = signal->theData[2];
      const Uint32 rowsDone = signal->theData[3];
      const Uint32 pos = signal->theData[4];
      const Uint32 senderRef = signal->theData[5];
      if (cte_lookup_batch_runRows(signal, requestPtr, treeNodePtr, rowsPtrI,
                                   rowsDone, pos, senderRef, false)) {
        jam();
        cte_lookup_batch_rowsDone(signal, requestPtr, treeNodePtr);
      }
      return;
    }
  }

  ndbabort();
}

void Dbspj::nodeFail_checkRequests(Signal *signal) {
  jam();
  const Uint32 type = signal->theData[0];
  const Uint32 bucket = signal->theData[1];

  NdbNodeBitmask failed;
  ndbrequire(signal->getNoOfSections() == 1);

  SegmentedSectionPtr ptr;
  SectionHandle handle(this, signal);
  ndbrequire(handle.getSection(ptr, 0));
  ndbrequire(ptr.sz <= NdbNodeBitmask::Size);
  copy(failed.rep.data, ptr);
  releaseSections(handle);

  Request_iterator iter;
  Request_hash *hash = NULL;
  switch (type) {
    case 1:
      hash = &m_lookup_request_hash;
      break;
    case 2:
      hash = &m_scan_request_hash;
      break;
    default:
      hash = NULL;  // Silence compiler warning
      ndbabort();   // Impossible, avoid warning
  }
  hash->next(bucket, iter);

  const Uint32 RT_BREAK = 64;
  Uint32 orphaned = 0;
  Uint32 orphanedRequester = 0;
  for (Uint32 i = 0;
       (i < RT_BREAK || iter.bucket == bucket) && !iter.curr.isNull(); i++) {
    jam();

    Ptr<Request> requestPtr = iter.curr;
    hash->next(iter);
    if ((requestPtr.p->m_state & Request::RS_WAITING) != 0 &&
        (requestPtr.p->m_bits & Request::RT_REQUESTER_FAILED) == 0 &&
        refToMain(requestPtr.p->m_senderRef) == DBTC &&
        failed.get(refToNode(requestPtr.p->m_senderRef))) {
      /* Waits for a SCAN_NEXTREQ its failed TC can no longer send:
       * nodeFail() aborts it and cleanup() releases it in full. */
      orphaned++;
      orphanedRequester = refToNode(requestPtr.p->m_senderRef);
    }
    i += nodeFail(signal, requestPtr, failed);
  }
  if (orphaned > 0) {
    jam();
    /* Cluster-log evidence that scans left waiting by a failed TC were
     * found; NF-13 (CteCoordinatorDiesWaitingScan) waits for it. */
    infoEvent("[SPJ_ORPHANED_SCANS node=%u instance=%u failed=%u count=%u]",
              getOwnNodeId(), instance(), orphanedRequester, orphaned);
  }

  if (!iter.curr.isNull()) {
    jam();
    signal->theData[0] = type;
    /* Resume where this slice stopped. The loop always finishes the
     * bucket it started in, so every slice advances; resuming at the
     * slice's first bucket instead re-walked the same requests and never
     * got past requests that stay in the hash (RS_ABORTED tombstones). */
    signal->theData[1] = iter.bucket;
    failed.copyto(NdbNodeBitmask::Size, signal->theData + 2);
    LinearSectionPtr lsptr[3];
    lsptr[0].p = signal->theData + 2;
    lsptr[0].sz = failed.getPackedLengthInWords();
    sendSignal(reference(), GSN_CONTINUEB, signal, 2, JBB, lsptr, 1);
  } else if (type == 1) {
    jam();
    signal->theData[0] = 2;
    signal->theData[1] = 0;
    failed.copyto(NdbNodeBitmask::Size, signal->theData + 2);
    LinearSectionPtr lsptr[3];
    lsptr[0].p = signal->theData + 2;
    lsptr[0].sz = failed.getPackedLengthInWords();
    sendSignal(reference(), GSN_CONTINUEB, signal, 2, JBB, lsptr, 1);
  } else if (type == 2) {
    jam();
  }
}

/**
 * DUMP_STATE_ORD: leak checks for autotest (see DumpStateOrd.hpp).
 */
void Dbspj::execDUMP_STATE_ORD(Signal *signal) {
  jamEntry();
  if (signal->theData[0] == DumpStateOrd::SpjDumpRequests) {
    jam();
    /**
     * Verify no request survives on this instance: every scan and lookup
     * request must have completed or been cleaned up after an abort,
     * including those aborted by node failure. Crashes on a leak so
     * autotest sees it (same discipline as LqhDumpJoinAggStates).
     */
    Uint32 leaked = 0;
    Request_hash *hashes[2] = {&m_scan_request_hash, &m_lookup_request_hash};
    for (Uint32 h = 0; h < 2; h++) {
      Request_iterator iter;
      for (bool ok = hashes[h]->first(iter); ok && !iter.curr.isNull();
           ok = hashes[h]->next(iter)) {
        g_eventLogger->info("DUMP 2650: leaked DBSPJ request i=%u state=0x%x "
                            "outstanding=%u cnt_active=%u bits=0x%x",
                            iter.curr.i, iter.curr.p->m_state,
                            iter.curr.p->m_outstanding,
                            iter.curr.p->m_cnt_active, iter.curr.p->m_bits);
        leaked++;
      }
    }
    if (leaked != 0) ndbabort();
    if (signal->getLength() == 2 && instance() == 1) {
      /* Optional test cookie, as DBLQH 2361: instance 1 answers once its
       * own check passed; a leak in any instance crashes the node. */
      infoEvent("[JOIN_AGG_LEAK_CHECK_OK node=%u dump=%u cookie=%u]",
                getOwnNodeId(), signal->theData[0], signal->theData[1]);
    }
    return;
  }
  if (signal->theData[0] == DumpStateOrd::SpjBatchStats) {
    /**
     * RONDB-1124: DUMP 2651 <0|1>: print the batch statistics of each
     * table scan when its request ends (scanFrag_printBatchStats).
     * Without a value nothing changes. Every instance has the setting;
     * the first one says what it is.
     */
    jam();
    if (signal->getLength() >= 2) {
      c_batchStatsPrint = (signal->theData[1] != 0);
    }
    if (instance() == 1) {
      g_eventLogger->info("SPJ batch statistics are %s",
                          c_batchStatsPrint ? "printed" : "not printed");
    }
    return;
  }
  if (signal->theData[0] == DumpStateOrd::SpjLocalBatchSize) {
    /**
     * RONDB-1124: DUMP 2652 <0|1>: 1, the default, lets DBSPJ choose the
     * batch of a scan whose rows stay in the data node
     * (setLocalBatchSizes); 0 uses the batch the NDB API sent. Without a
     * value nothing changes. For the requests built after the change.
     */
    jam();
    if (signal->getLength() >= 2) {
      c_localBatchSize = (signal->theData[1] != 0);
    }
    if (instance() == 1) {
      g_eventLogger->info(
          "SPJ batch of a scan whose rows stay in the data node: %s",
          c_localBatchSize ? "chosen by DBSPJ" : "as sent by the NDB API");
    }
    return;
  }
  if (signal->theData[0] == DumpStateOrd::LqhAggLoopTime) {
    /**
     * RONDB-1124: DUMP 2370 prints and clears the measured time of the
     * signals that run the rows of a CTE lookup batch reply
     * (cte_lookup_batch_runRows, SignalLoopTime.hpp), of this instance's
     * thread. DBLQH says whether the build measures.
     */
    jam();
#ifdef DEBUG_SIGNAL_LOOP_TIME
    signalLoopTimePrint("DBSPJ", instance(), getThreadId(),
                        "CTE lookup reply rows", &t_cteBatchRowsStat);
#endif
    return;
  }
}

/**
 * MODULE LQHKEYREQ
 */
void Dbspj::execLQHKEYREQ(Signal *signal) {
  jamEntry();
  if (unlikely(!assembleFragments(signal))) {
    jam();
    return;
  }

  c_Counters.incr_counter(CI_READS_RECEIVED, 1);

  if (ERROR_INSERTED(17014)) {
    ndbrequire(refToNode(signal->getSendersBlockRef()) == getOwnNodeId());
  }

  const LqhKeyReq *req =
      reinterpret_cast<const LqhKeyReq *>(signal->getDataPtr());

  /**
   * #0 - KEYINFO contains key for first operation (used for hash in TC)
   * #1 - ATTRINFO contains tree + parameters
   *      (unless StoredProcId is set, when only parameters are sent,
   *       but this is not yet implemented)
   */
  SegmentedSectionPtr attrPtr;
  SectionHandle handle(this, signal);
  if (unlikely(handle.m_cnt <= LqhKeyReq::AttrInfoSectionNum)) {
    // DBTC forwards a ViaSPJ TCKEYREQ without AttrInfo as it came (P-11)
    jam();
    rejectMalformedLqhKeyReq(signal, req, handle,
                             DbspjErr::ZeroLengthQueryTree);
    return;
  }
  ndbrequire(handle.getSection(attrPtr, LqhKeyReq::AttrInfoSectionNum));
  const Uint32 keyPtrI = handle.m_ptr[LqhKeyReq::KeyInfoSectionNum].i;

  Uint32 err;
  Ptr<Request> requestPtr(0, RNIL);
  bool in_hash = false;
  Uint32 maliciousViolationType = NUM_VIOLATION_TYPES;  // set by parseDA
  Uint32 maliciousNodeId = 0;
  do {
    ArenaHead ah;
    err = DbspjErr::OutOfQueryMemory;
    if (unlikely(!m_arenaAllocator.seize(ah))) break;

    if (ERROR_INSERTED_CLEAR(17001)) {
      jam();
      g_eventLogger->info(
          "Injecting OutOfQueryMem error 17001 at line %d file %s", __LINE__,
          __FILE__);
      break;
    }
    if (unlikely(!m_request_pool.seize(ah, requestPtr))) {
      jam();
      break;
    }
    new (requestPtr.p) Request(ah);
    if (unlikely(!do_init(requestPtr.p, req, signal->getSendersBlockRef()))) {
      jam();
      err = DbspjErr::OutOfQueryMemory;
      break;
    }

    Uint32 len_cnt;

    {
      SectionReader r0(attrPtr, getSectionSegmentPool());

      err = DbspjErr::ZeroLengthQueryTree;
      if (unlikely(!r0.getWord(&len_cnt))) break;
    }

    Uint32 len = QueryTree::getLength(len_cnt);
    Uint32 cnt = QueryTree::getNodeCnt(len_cnt);

    {
      SectionReader treeReader(attrPtr, getSectionSegmentPool());
      SectionReader paramReader(attrPtr, getSectionSegmentPool());
      // skip over tree to parameters
      err = DbspjErr::InvalidTreeNodeSpecification;
      if (unlikely(!paramReader.step(len))) {
        jam();  // tree length beyond the section (P-20)
        break;
      }

      Uint32 var_index = 0;
      if (LqhKeyReq::getUserIdFlag(req->requestInfo)) {
        var_index++;
      }
      Build_context ctx;
      ctx.m_resultRef = req->variableData[var_index];
      ctx.m_savepointId = req->savePointId;
      ctx.m_scanPrio = 1;
      ctx.m_start_signal = signal;
      ctx.m_senderRef = signal->getSendersBlockRef();
      ctx.m_cteSubtreeRemaining = 0;
      ctx.m_cteSubtreeCteId = RNIL;
      ctx.m_maliciousViolationType = NUM_VIOLATION_TYPES;  // set by parseDA
      ctx.m_maliciousNodeId = 0;

      err = build(ctx, requestPtr, treeReader, paramReader);
      if (unlikely(err != 0)) {
        maliciousViolationType = ctx.m_maliciousViolationType;
        maliciousNodeId = ctx.m_maliciousNodeId;
        break;
      }

      /**
       * Root TreeNode in Request takes ownership of keyPtr
       * section when build has completed.
       * We are done with attrPtr which are now released.
       */
      setRootKeyInfo(ctx.m_node_list[0], keyPtrI);
      release(attrPtr);
      handle.clear();
    }

    /**
     * Store request in list(s)/hash(es)
     */
    store_lookup(requestPtr);
    in_hash = true;

    /**
     * A query being shipped as a LQHKEYREQ may return at most a row
     * per operation i.e be a (multi-)lookup
     */
    if (ERROR_INSERTED_CLEAR(17013) ||
        unlikely(!requestPtr.p->isLookup() ||
                 requestPtr.p->m_node_cnt != cnt)) {
      jam();
      err = DbspjErr::InvalidRequest;
      break;
    }

    prepare(signal, requestPtr);
    checkPrepareComplete(signal, requestPtr);
    return;
  } while (0);

  /**
   * Error handling below,
   *  'err' should contain error code.
   */
  ndbassert(err != 0);
  if (!requestPtr.isNull()) {
    jam();
    cleanup(requestPtr, in_hash);
  }
  releaseSections(handle);  // a NOOP, if we reached 'handle.clear()' above
  handle_early_lqhkey_ref(signal, req, err);

  // Reported after the REF above, since reportMaliciousSignal reuses 'signal'.
  if (unlikely(maliciousViolationType < NUM_VIOLATION_TYPES)) {
    reportMaliciousSignal(signal, maliciousNodeId, maliciousViolationType);
  }
}

/**
 * The per-node aggStateKeys / lookup-node arrays of a Request, one
 * query-memory block freed by cleanup().  do_init allocates it last, once
 * every field cleanup() and the request-hash removal read is set, so an
 * exhausted query memory is an OutOfQueryMemory REF of this request
 * instead of an ndbrequire that stopped the node (F27, census run 4:
 * 8 concurrent many-group CTE queries).
 */
bool Dbspj::alloc_request_node_arrays(Request *requestP) {
  requestP->m_aggStateKeys = nullptr;
  requestP->m_lookup_node_data = nullptr;
  const Uint32 max_nodes = MAX_NDB_NODES;
  const size_t alloc_size = max_nodes * sizeof(Uint32) +
                            max_nodes * sizeof(Uint16);
  void *mem = nullptr;
  if (ERROR_INSERTED_CLEAR(17534)) {
    jam();
    g_eventLogger->info(
        "Injecting OutOfQueryMem error 17534 at line %d file %s", __LINE__,
        __FILE__);
  } else {
    mem = lc_ndbd_pool_malloc(alloc_size, RG_QUERY_MEMORY, getThreadId(),
                              true);
  }
  if (unlikely(mem == nullptr)) {
    jam();
    return false;
  }
  requestP->m_aggStateKeys = static_cast<Uint32 *>(mem);
  requestP->m_lookup_node_data = reinterpret_cast<Uint16 *>(
      static_cast<char *>(mem) + max_nodes * sizeof(Uint32));
  return true;
}

bool Dbspj::do_init(Request *requestP, const LqhKeyReq *req, Uint32 senderRef) {
  requestP->m_bits = 0;
  requestP->m_errCode = 0;
  requestP->m_state = Request::RS_BUILDING;
  requestP->m_node_cnt = 0;
  requestP->m_cnt_active = 0;
  requestP->m_rows = 0;
  requestP->m_numCtes = 0;
  requestP->m_ctesReady = 0;
  requestP->m_cteScansComplete = 0;
  requestP->m_joinAggQueryTag = RNIL;
  requestP->m_cteContexts = nullptr;
  requestP->m_cteAggStateKeys = nullptr;
  requestP->m_cteAggOwnerInstances = nullptr;
  requestP->m_cteOwnerNodes = nullptr;
  requestP->m_cteOwnerCount = nullptr;
  requestP->m_numCteKeyBlocks = 0;
  requestP->m_active_tree_nodes.clear();
  requestP->m_completed_tree_nodes.set();
  requestP->m_suspended_tree_nodes.clear();
  requestP->m_outstanding = 0;
  requestP->m_transId[0] = req->transId1;
  requestP->m_transId[1] = req->transId2;
  requestP->m_rootFragId = LqhKeyReq::getFragmentId(req->fragmentData);
  requestP->m_rootFragCnt = 1;
  requestP->m_parallelScansShare = 0;
  requestP->m_cteRootPartitionCount = 0;
  requestP->m_cteRootFragCnt = 0;
  requestP->m_cteRootFragIds = nullptr;
  /* Request objects come from a TransientPool (no constructor runs) and
   * the lookup protocol carries no aggStateKeys section, so without this
   * clear a recycled Request keeps the previous occupant's m_aggNodes
   * bits — defeating validateAggregateFlags' empty-check and potentially
   * routing agg feeds with stale keys.  The ScanFragReq do_init has the
   * same clear. */
  requestP->m_aggNodes.clear();
#ifdef SPJ_TRACE_TIME
  requestP->m_cnt_batches = 0;
  requestP->m_sum_rows = 0;
  requestP->m_sum_running = 0;
  requestP->m_sum_waiting = 0;
  requestP->m_save_time = NdbTick_getCurrentTicks();
  requestP->m_trace_start = requestP->m_save_time;
#endif
  const Uint32 reqInfo = req->requestInfo;
  Uint32 var_index = 0;
  if (LqhKeyReq::getUserIdFlag(reqInfo)) {
    requestP->m_user_id = req->variableData[0];
    var_index++;
  } else {
    requestP->m_user_id = RNIL;
  }
  Uint32 tmp = req->clientConnectPtr;
  if (LqhKeyReq::getDirtyFlag(reqInfo) &&
      LqhKeyReq::getOperation(reqInfo) == ZREAD) {
    jam();

    ndbrequire(LqhKeyReq::getApplicationAddressFlag(reqInfo));
    tmp = req->variableData[var_index + 1];
    requestP->m_senderData = tmp;
    requestP->m_senderRef = senderRef;
  } else {
    if (LqhKeyReq::getSameClientAndTcFlag(reqInfo) == 1) {
      if (LqhKeyReq::getApplicationAddressFlag(reqInfo))
        tmp = req->variableData[var_index + 2];
      else
        tmp = req->variableData[var_index];
    }
    requestP->m_senderData = tmp;
    requestP->m_senderRef = senderRef;
  }
  requestP->m_rootResultData = tmp;
  return alloc_request_node_arrays(requestP);
}

void Dbspj::store_lookup(Ptr<Request> requestPtr) {
  ndbassert(requestPtr.p->isLookup());
  Ptr<Request> tmp;
  bool found = m_lookup_request_hash.find(tmp, *requestPtr.p);
  ndbrequire(found == false);
  m_lookup_request_hash.add(requestPtr);
}

void Dbspj::handle_early_lqhkey_ref(Signal *signal, const LqhKeyReq *lqhKeyReq,
                                    Uint32 err) {
  /**
   * Error path...
   */
  ndbrequire(err);
  const Uint32 reqInfo = lqhKeyReq->requestInfo;
  const Uint32 transid[2] = {lqhKeyReq->transId1, lqhKeyReq->transId2};
  Uint32 var_index = LqhKeyReq::getUserIdFlag(reqInfo);

  if (LqhKeyReq::getDirtyFlag(reqInfo) &&
      LqhKeyReq::getOperation(reqInfo) == ZREAD) {
    jam();
    /* Dirty read sends TCKEYREF direct to client, and nothing to TC */
    ndbrequire(LqhKeyReq::getApplicationAddressFlag(reqInfo));
    const Uint32 apiRef = lqhKeyReq->variableData[var_index];
    const Uint32 apiOpRec = lqhKeyReq->variableData[var_index + 1];

    TcKeyRef *const tcKeyRef =
        reinterpret_cast<TcKeyRef *>(signal->getDataPtrSend());

    tcKeyRef->connectPtr = apiOpRec;
    tcKeyRef->transId[0] = transid[0];
    tcKeyRef->transId[1] = transid[1];
    tcKeyRef->errorCode = err;
    sendTCKEYREF(signal, apiRef, signal->getSendersBlockRef());
  } else {
    jam();
    const Uint32 returnref = signal->getSendersBlockRef();
    const Uint32 clientPtr = lqhKeyReq->clientConnectPtr;

    Uint32 TcOprec = clientPtr;
    if (LqhKeyReq::getSameClientAndTcFlag(reqInfo) == 1) {
      if (LqhKeyReq::getApplicationAddressFlag(reqInfo))
        TcOprec = lqhKeyReq->variableData[var_index + 2];
      else
        TcOprec = lqhKeyReq->variableData[var_index];
    }

    LqhKeyRef *const ref =
        reinterpret_cast<LqhKeyRef *>(signal->getDataPtrSend());
    ref->userRef = clientPtr;
    ref->connectPtr = TcOprec;
    ref->errorCode = err;
    ref->transId1 = transid[0];
    ref->transId2 = transid[1];
    ref->flags = 0;
    sendSignal(returnref, GSN_LQHKEYREF, signal, LqhKeyRef::SignalLength, JBB);
  }
}

/**
 * Refuse a LQHKEYREQ that DBSPJ can't parse at all, and report the API
 * node that sent it.
 */
void Dbspj::rejectMalformedLqhKeyReq(Signal *signal, const LqhKeyReq *req,
                                     SectionHandle &handle, Uint32 err) {
  const Uint32 apiNodeId = refToNode(
      req->variableData[LqhKeyReq::getUserIdFlag(req->requestInfo)]);
  releaseSections(handle);
  handle_early_lqhkey_ref(signal, req, err);
  // Reported after the REF, since reportMaliciousSignal reuses 'signal'.
  reportMaliciousSignal(signal, apiNodeId, VT_SPJ_MALFORMED_REQUEST);
}

void Dbspj::sendTCKEYREF(Signal *signal, Uint32 ref, Uint32 routeRef) {
  const Uint32 nodeId = refToNode(ref);
  const bool connectedToNode = getNodeInfo(nodeId).m_connected;

  if (likely(connectedToNode)) {
    jam();
    sendSignal(ref, GSN_TCKEYREF, signal, TcKeyRef::SignalLength, JBB);
  } else {
    jam();
    memmove(signal->theData + 25, signal->theData, 4 * TcKeyRef::SignalLength);
    RouteOrd *ord = (RouteOrd *)signal->getDataPtrSend();
    ord->dstRef = ref;
    ord->srcRef = reference();
    ord->gsn = GSN_TCKEYREF;
    ord->cnt = 0;
    LinearSectionPtr ptr[3];
    ptr[0].p = signal->theData + 25;
    ptr[0].sz = TcKeyRef::SignalLength;
    sendSignal(routeRef, GSN_ROUTE_ORD, signal, RouteOrd::SignalLength, JBB,
               ptr, 1);
  }
}

void Dbspj::sendTCKEYCONF(Signal *signal, Uint32 len, Uint32 ref,
                          Uint32 routeRef) {
  const Uint32 nodeId = refToNode(ref);
  const bool connectedToNode = getNodeInfo(nodeId).m_connected;

  if (likely(connectedToNode)) {
    jam();
    sendSignal(ref, GSN_TCKEYCONF, signal, len, JBB);
  } else {
    jam();
    memmove(signal->theData + 25, signal->theData, 4 * len);
    RouteOrd *ord = (RouteOrd *)signal->getDataPtrSend();
    ord->dstRef = ref;
    ord->srcRef = reference();
    ord->gsn = GSN_TCKEYCONF;
    ord->cnt = 0;
    LinearSectionPtr ptr[3];
    ptr[0].p = signal->theData + 25;
    ptr[0].sz = len;
    sendSignal(routeRef, GSN_ROUTE_ORD, signal, RouteOrd::SignalLength, JBB,
               ptr, 1);
  }
}

/**
 * END - MODULE LQHKEYREQ
 */

/**
 * MODULE SCAN_FRAGREQ
 */
void Dbspj::execSCAN_FRAGREQ(Signal *signal) {
  jamEntry();

  /* Reassemble if the request was fragmented */
  if (!assembleFragments(signal)) {
    jam();
    return;
  }

  if (ERROR_INSERTED(17014)) {
    ndbrequire(refToNode(signal->getSendersBlockRef()) == getOwnNodeId());
  }

  /**
   * RONDB-1124: DBTC sends this request's share of the parallel scans of
   * its query in bits 24-31 of fragmentNoKeyLen
   * (ScanFragReq::setParallelScansShare). Take it out here, so that the
   * word is the fragment id for all the code below and in the copies of
   * the request that are kept.
   */
  Uint32 parallelScansShare = 0;
  {
    ScanFragReq *const reqRW = (ScanFragReq *)&signal->theData[0];
    parallelScansShare =
        ScanFragReq::getParallelScansShare(reqRW->fragmentNoKeyLen);
    reqRW->fragmentNoKeyLen =
        ScanFragReq::getFragmentNo(reqRW->fragmentNoKeyLen);
  }

  const ScanFragReq *req = (ScanFragReq *)&signal->theData[0];

#ifdef DEBUG_SCAN_FRAGREQ
  g_eventLogger->info("Incoming SCAN_FRAGREQ ");
  printSCAN_FRAGREQ(stdout, signal->getDataPtrSend(),
                    ScanFragReq::SignalLength + 2, DBLQH);
#endif

  /**
   * #0 - ATTRINFO contains tree + parameters
   *      (unless StoredProcId is set, when only parameters are sent,
   *       but this is not yet implemented)
   * #1 - KEYINFO if first op is index scan - contains bounds for first scan
   *              if first op is lookup - contains keyinfo for lookup
   */
  SectionHandle handle(this, signal);
  SegmentedSectionPtr attrPtr;
  const bool multiFragReq = ScanFragReq::getMultiFragFlag(req->requestInfo);
  const bool joinAggReq = ScanFragReq::getJoinAggFlag(req->requestInfo);
  /**
   * The MultiFrag list and the aggKeys (JoinAgg) are trailing sections
   * after AttrInfo and the optional KeyInfo; with both flags they share
   * one. A request without them would read AttrInfo as the aggKeys and
   * release it twice (P-10).
   */
  if (unlikely(handle.m_cnt < 1 + ((multiFragReq || joinAggReq) ? 1 : 0))) {
    jam();
    rejectMalformedScanFragReq(signal, req, handle, DbspjErr::InvalidRequest);
    return;
  }
  ndbrequire(handle.getSection(attrPtr, ScanFragReq::AttrInfoSectionNum));

  Uint32 err;
  Ptr<Request> requestPtr(0, RNIL);
  bool in_hash = false;
  Uint32 maliciousViolationType = NUM_VIOLATION_TYPES;  // set by parseDA
  Uint32 maliciousNodeId = 0;
  do {
    ArenaHead ah;
    err = DbspjErr::OutOfQueryMemory;
    if (unlikely(!m_arenaAllocator.seize(ah))) break;

    if (ERROR_INSERTED_CLEAR(17002)) {
      g_eventLogger->info(
          "Injecting OutOfQueryMem error 17002 at line %d file %s", __LINE__,
          __FILE__);
      jam();
      break;
    }
    if (unlikely(!m_request_pool.seize(ah, requestPtr))) {
      jam();
      break;
    }
    new (requestPtr.p) Request(ah);
    if (unlikely(!do_init(requestPtr.p, req, signal->getSendersBlockRef()))) {
      jam();
      err = DbspjErr::OutOfQueryMemory;
      break;
    }
    requestPtr.p->m_parallelScansShare = parallelScansShare;

    Uint32 len_cnt;
    {
      SectionReader r0(attrPtr, getSectionSegmentPool());
      err = DbspjErr::ZeroLengthQueryTree;
      if (unlikely(!r0.getWord(&len_cnt))) break;
    }

    Uint32 len = QueryTree::getLength(len_cnt);
    Uint32 cnt = QueryTree::getNodeCnt(len_cnt);

    Uint32 sectionCnt = handle.m_cnt;
    Uint32 fragIdsPtrI = RNIL;
    /**
     * With both MultiFrag and JoinAgg set, DBTC packs the fragId list
     * and the aggKeys into ONE trailing section
     * [fragCount, fragIds..., aggKeys...], since AttrInfo + optional
     * KeyInfo would otherwise make 4 sections (a signal carries at
     * most 3).  aggKeysReadOffset marks where the aggKeys part starts
     * within that combined section (0 = separate sections, the
     * pre-fragsPerWorker layout).
     */
    Uint32 aggKeysReadOffset = 0;
    if (multiFragReq) {
      jam();
      sectionCnt--;
      fragIdsPtrI = handle.m_ptr[sectionCnt].i;
      SectionReader fragsReader(fragIdsPtrI, getSectionSegmentPool());

      Uint32 fragCnt;
      if (joinAggReq) {
        jam();
        /* Combined section: explicit count word first */
        if (unlikely(!fragsReader.getWord(&fragCnt)) ||
            unlikely(fragCnt > MAX_NDB_PARTITIONS)) {
          jam();
          err = DbspjErr::InvalidRequest;
          break;
        }
        aggKeysReadOffset = 1 + fragCnt;
      } else {
        /* Pure fragId list: section size == count */
        fragCnt = fragsReader.getSize();
      }

      // Unpack into extended signal memory:
      signal->theData[25] = fragCnt;
      if (unlikely(!fragsReader.getWords(&signal->theData[26], fragCnt))) {
        jam();
        err = DbspjErr::InvalidRequest;
        break;
      }
    }

    /**
     * Part A: parseJoinAggKeyInfo runs BEFORE build() — but the
     * CteContexts it needs to update are only created later when
     * cte_lookup_build() processes each QN_CTE_LOOKUP / QN_CTE_SCAN /
     * QN_CTE_SUBTREE node. We therefore parse the per-CTE metadata
     * (depMask / flags) into a small local temp array here, and apply
     * it to the CteContexts after build() returns. Otherwise the
     * apply loop silently no-ops (numCtes is 0 at parse time) and all
     * CTEs end up with empty depMasks, breaking the dependency
     * sequencing between e.g. CTE 1 and CTE 0 in a CTE-to-CTE lookup
     * query.
     */
    ParsedCteMeta parsedCteMeta[MaxCteKeyBlocks];
    Uint32 parsedCteMetaCount = 0;

    Uint32 aggKeysPtrI = RNIL;
    if (joinAggReq) {
      jam();
      Uint32 aggReadPtrI;
      if (multiFragReq) {
        jam();
        /* Combined section (see above); aggKeysPtrI stays RNIL so the
         * release below frees the shared section exactly once (via
         * fragIdsPtrI). */
        aggReadPtrI = fragIdsPtrI;
      } else {
        sectionCnt--;
        aggKeysPtrI = handle.m_ptr[sectionCnt].i;
        aggReadPtrI = aggKeysPtrI;
      }
      err = parseJoinAggKeys(requestPtr, aggReadPtrI, aggKeysReadOffset,
                             parsedCteMeta, parsedCteMetaCount);
      if (unlikely(err != 0)) {
        jam();
        break;
      }
    }

    {
      SectionReader treeReader(attrPtr, getSectionSegmentPool());
      SectionReader paramReader(attrPtr, getSectionSegmentPool());
      // skip over tree to parameters
      err = DbspjErr::InvalidTreeNodeSpecification;
      if (unlikely(!paramReader.step(len))) {
        jam();  // tree length beyond the section (P-20)
        break;
      }

      Build_context ctx;
      ctx.m_resultRef = req->resultRef;
      ctx.m_scanPrio = ScanFragReq::getScanPrio(req->requestInfo);
      ctx.m_savepointId = req->savePointId;
      ctx.m_start_signal = signal;
      ctx.m_senderRef = signal->getSendersBlockRef();
      ctx.m_cteSubtreeRemaining = 0;
      ctx.m_cteSubtreeCteId = RNIL;
      ctx.m_maliciousViolationType = NUM_VIOLATION_TYPES;  // set by parseDA
      ctx.m_maliciousNodeId = 0;

      err = build(ctx, requestPtr, treeReader, paramReader);
      if (unlikely(err != 0)) {
        maliciousViolationType = ctx.m_maliciousViolationType;
        maliciousNodeId = ctx.m_maliciousNodeId;
        break;
      }

      /**
       * Part A: build() has now created CteContexts via cte_lookup_build()
       * for each QN_CTE_LOOKUP / QN_CTE_SCAN / QN_CTE_SUBTREE node.
       * Apply the metadata we stashed earlier from the aggKeys
       * section — depMask, flags — so that checkPrepareComplete()
       * and the DAG scheduler see the real dependency masks.
       */
      for (Uint32 c = 0; c < parsedCteMetaCount; c++) {
        const ParsedCteMeta &m = parsedCteMeta[c];
        for (Uint32 i = 0; i < requestPtr.p->m_numCtes; i++) {
          if (requestPtr.p->m_cteContexts[i].m_cteId == m.cteId) {
            requestPtr.p->m_cteContexts[i].m_depMask = m.depMask;
            requestPtr.p->m_cteContexts[i].m_flags = m.flags;
            DEB_CTE(("(%u) apply CteContext[%u]: cteId=%u "
                     "depMask=%llx flags=0x%x",
                     instance(), i, m.cteId,
                     (unsigned long long)m.depMask, m.flags));
            break;
          }
        }
      }

      /* With the CTE flags known: which CTE lookups send their probes
       * in CTE_LOOKUP_BATCH_REQ (cte_lookup_batch_plan.md). */
      cte_lookup_plan_batching(requestPtr);

      /**
       * Root TreeNode in Request takes ownership of keyPtr
       * section when build has completed.
       * We are done with attrPtr and MultiFrag-list which are
       * now released.
       */
      if (sectionCnt > ScanFragReq::KeyInfoSectionNum) {
        jam();
        sectionCnt--;
        setRootKeyInfo(ctx.m_node_list[0],
                       handle.m_ptr[ScanFragReq::KeyInfoSectionNum].i);
      }
      release(attrPtr);
      releaseSection(fragIdsPtrI);  // MultiFrag list
      releaseSection(aggKeysPtrI);  // aggStateKeys (no-op if RNIL)
      handle.clear();
    }

    /**
     * Store request in list(s)/hash(es)
     */
    store_scan(requestPtr);
    in_hash = true;

    if (ERROR_INSERTED_CLEAR(17013) ||
        unlikely(!requestPtr.p->isScan() || requestPtr.p->m_node_cnt != cnt)) {
      jam();
      err = DbspjErr::InvalidRequest;
      break;
    }

    prepare(signal, requestPtr);
    checkPrepareComplete(signal, requestPtr);
    return;
  } while (0);

  /**
   * Error handling below,
   *  'err' should contain error code.
   */
  ndbassert(err != 0);
  if (!requestPtr.isNull()) {
    jam();
    cleanup(requestPtr, in_hash);
  }
  releaseSections(handle);  // a NOOP, if we reached 'handle.clear()' above
  handle_early_scanfrag_ref(signal, req, err);

  // Reported after the REF above, since reportMaliciousSignal reuses 'signal'.
  if (unlikely(maliciousViolationType < NUM_VIOLATION_TYPES)) {
    reportMaliciousSignal(signal, maliciousNodeId, maliciousViolationType);
  }
}

bool Dbspj::do_init(Request *requestP, const ScanFragReq *req,
                    Uint32 senderRef) {
  requestP->m_bits = Request::RT_SCAN;
  requestP->m_errCode = 0;
  requestP->m_state = Request::RS_BUILDING;
  requestP->m_node_cnt = 0;
  requestP->m_cnt_active = 0;
  requestP->m_rows = 0;
  requestP->m_numCtes = 0;
  requestP->m_ctesReady = 0;
  requestP->m_cteScansComplete = 0;
  requestP->m_joinAggQueryTag = RNIL;
  requestP->m_cteContexts = nullptr;
  requestP->m_cteAggStateKeys = nullptr;
  requestP->m_cteAggOwnerInstances = nullptr;
  requestP->m_cteOwnerNodes = nullptr;
  requestP->m_cteOwnerCount = nullptr;
  requestP->m_numCteKeyBlocks = 0;
  requestP->m_active_tree_nodes.clear();
  requestP->m_completed_tree_nodes.set();
  requestP->m_suspended_tree_nodes.clear();
  requestP->m_outstanding = 0;
  requestP->m_senderRef = senderRef;
  requestP->m_senderData = req->senderData;
  requestP->m_transId[0] = req->transId1;
  requestP->m_transId[1] = req->transId2;
  requestP->m_rootResultData = req->resultData;
  requestP->m_rootFragId = req->fragmentNoKeyLen;
  requestP->m_rootFragCnt = 0;  // Filled in later
  requestP->m_parallelScansShare = 0;  // Set by execSCAN_FRAGREQ
  requestP->m_cteRootPartitionCount = 0;
  requestP->m_cteRootFragCnt = 0;
  requestP->m_cteRootFragIds = nullptr;
  requestP->m_aggNodes.clear();
  requestP->m_lastHbrepTicks = getHighResTimer();
#ifdef SPJ_TRACE_TIME
  requestP->m_cnt_batches = 0;
  requestP->m_sum_rows = 0;
  requestP->m_sum_running = 0;
  requestP->m_sum_waiting = 0;
  requestP->m_save_time = NdbTick_getCurrentTicks();
  requestP->m_trace_start = requestP->m_save_time;
#endif
  if (ScanFragReq::getUserIdFlag(req->requestInfo)) {
    requestP->m_user_id = req->variableData[0];
  } else {
    requestP->m_user_id = RNIL;
  }
  return alloc_request_node_arrays(requestP);
}

void Dbspj::store_scan(Ptr<Request> requestPtr) {
  ndbassert(requestPtr.p->isScan());
  Ptr<Request> tmp;
  bool found = m_scan_request_hash.find(tmp, *requestPtr.p);
  ndbrequire(found == false);
  m_scan_request_hash.add(requestPtr);
}

void Dbspj::handle_early_scanfrag_ref(Signal *signal, const ScanFragReq *_req,
                                      Uint32 err) {
  ScanFragReq req = *_req;
  Uint32 senderRef = signal->getSendersBlockRef();

  ScanFragRef *ref = (ScanFragRef *)&signal->theData[0];
  ref->senderData = req.senderData;
  ref->transId1 = req.transId1;
  ref->transId2 = req.transId2;
  ref->errorCode = err;
  sendSignal(senderRef, GSN_SCAN_FRAGREF, signal, ScanFragRef::SignalLength,
             JBB);
}

/**
 * Refuse a SCAN_FRAGREQ that DBSPJ can't parse at all, and report the API
 * node that sent it.
 */
void Dbspj::rejectMalformedScanFragReq(Signal *signal, const ScanFragReq *req,
                                       SectionHandle &handle, Uint32 err) {
  const Uint32 apiNodeId = refToNode(req->resultRef);
  releaseSections(handle);
  handle_early_scanfrag_ref(signal, req, err);
  // Reported after the REF, since reportMaliciousSignal reuses 'signal'.
  reportMaliciousSignal(signal, apiNodeId, VT_SPJ_MALFORMED_REQUEST);
}

/**
 * Parse the aggregation keys that DBTC sends with a join-aggregation
 * SCAN_FRAGREQ, from word 'offset' of section 'ptrI':
 *
 *   [QUERY_TAG_MARKER, queryTag]               optional
 *   [nodeId, aggStateKey]...                   the main aggregation
 *   [CTE_KEYS_MARKER, numCtes, flags,          optional
 *    {cteId, depLo, depHi, flags, numNodes,
 *     [nodeId, key, ownerInstance]...}...]
 *
 * The query tag (RONDB-1120 P1) is DBTC's per-query discriminator for
 * identity-based JoinAggregationState resolution in DBLQH. The per-CTE
 * metadata goes to 'cteMeta' (at most MaxCteKeyBlocks entries) until
 * build() has created the CteContexts.
 *
 * The words are checked rather than required: a malformed section is a
 * REF of this request, not a node stop.
 *
 * @return 0, or the error code
 */
Uint32 Dbspj::parseJoinAggKeys(Ptr<Request> requestPtr, Uint32 ptrI,
                               Uint32 offset, ParsedCteMeta *cteMeta,
                               Uint32 &cteMetaCount) {
  static constexpr Uint32 CTE_KEYS_MARKER = 0xCCEE0000;
  static constexpr Uint32 QUERY_TAG_MARKER = 0xCCEE0001;
  SectionReader reader(ptrI, getSectionSegmentPool());
  if (offset > 0 && unlikely(!reader.step(offset))) {
    jam();
    return DbspjErr::InvalidRequest;
  }
  Uint32 totalWords = reader.getSize() - offset;
  Uint32 peekWord;
  if (totalWords >= 2 && reader.peekWord(&peekWord) &&
      peekWord == QUERY_TAG_MARKER) {
    jam();
    Uint32 marker = 0, tag = 0;
    if (unlikely(!reader.getWord(&marker) || !reader.getWord(&tag))) {
      jam();
      return DbspjErr::InvalidRequest;
    }
    requestPtr.p->m_joinAggQueryTag = tag;
    totalWords -= 2;
    DEB_CTE(("(%u) JoinAgg queryTag=%u", instance(), tag));
  }

  // The main aggregation keys, until CTE_KEYS_MARKER or the section end
  Uint32 wordsRead = 0;
  while (wordsRead + 2 <= totalWords) {
    if (unlikely(!reader.peekWord(&peekWord))) {
      jam();
      return DbspjErr::InvalidRequest;
    }
    if (peekWord == CTE_KEYS_MARKER) break;  // CTE section follows
    Uint32 nodeId = 0, aggKey = 0;
    if (unlikely(!reader.getWord(&nodeId) || !reader.getWord(&aggKey) ||
                 nodeId >= MAX_NDB_NODES)) {
      jam();
      return DbspjErr::InvalidRequest;
    }
    requestPtr.p->m_aggStateKeys[nodeId] = aggKey;
    requestPtr.p->m_aggNodes.set(nodeId);
    DEB_CTE(("(%u) MAIN aggStateKey: node=%u key=%u",
             instance(), nodeId, aggKey));
    wordsRead += 2;
  }

  if (wordsRead >= totalWords || !reader.peekWord(&peekWord) ||
      peekWord != CTE_KEYS_MARKER) {
    return 0;
  }
  jam();
  reader.step(1);  // skip marker
  Uint32 numCtes, cteFlags;
  if (unlikely(!reader.getWord(&numCtes))) {
    jam();
    return DbspjErr::InvalidRequest;
  }
  if (unlikely(numCtes > MaxCteKeyBlocks)) {
    jam();
    return DbspjErr::InvalidTreeNodeSpecification;
  }
  if (unlikely(!reader.getWord(&cteFlags))) {
    jam();
    return DbspjErr::InvalidRequest;
  }
  /**
   * Bit 0 of cteFlags asked a scanCte to read all nodes, for a query with
   * fewer requests than the CTE has nodes. It is not used any more: every
   * request then read every node, so with more than one request the
   * groups came once per request. A request now reads the parts that
   * follow from its fragments of the routing table (cte_scan_start).
   */
  (void)cteFlags;

  const Uint32 max_nodes = MAX_NDB_NODES;
  /* keys | owner instances | owner node lists | owner counts */
  const size_t alloc_size =
      (3 * numCtes * max_nodes + numCtes) * sizeof(Uint32);
  void *mem = lc_ndbd_pool_malloc(alloc_size, RG_QUERY_MEMORY,
                                  getThreadId(), true);
  if (unlikely(mem == nullptr)) {
    jam();
    return DbspjErr::OutOfQueryMemory;
  }
  requestPtr.p->m_cteAggStateKeys = static_cast<Uint32 *>(mem);
  requestPtr.p->m_cteAggOwnerInstances =
      requestPtr.p->m_cteAggStateKeys + numCtes * max_nodes;
  requestPtr.p->m_cteOwnerNodes =
      requestPtr.p->m_cteAggOwnerInstances + numCtes * max_nodes;
  requestPtr.p->m_cteOwnerCount =
      requestPtr.p->m_cteOwnerNodes + numCtes * max_nodes;
  requestPtr.p->m_numCteKeyBlocks = numCtes;

  for (Uint32 c = 0; c < numCtes; c++) {
    Uint32 cteId = 0, perCteFlags = 0, cteNodeCount = 0;
    Uint32 depLo = 0, depHi = 0;
    if (unlikely(!reader.getWord(&cteId) || !reader.getWord(&depLo) ||
                 !reader.getWord(&depHi) || !reader.getWord(&perCteFlags) ||
                 !reader.getWord(&cteNodeCount) ||
                 cteNodeCount > max_nodes)) {
      jam();
      return DbspjErr::InvalidRequest;
    }
    ndbrequire(cteMetaCount < MaxCteKeyBlocks);
    ParsedCteMeta &m = cteMeta[cteMetaCount++];
    m.cteId = cteId;
    m.depMask = (Uint64(depHi) << 32) | depLo;
    m.flags = perCteFlags;

    /* The per-CTE node list is DBTC's SETUP target set for this
     * CTE (m_aggNodes), written in ascending node order: the owner
     * list, indexed by the CTE's position c (== its cteId, DBTC
     * writes the blocks in cteId order). */
    requestPtr.p->m_cteOwnerCount[c] = cteNodeCount;
    const Uint32 *const ownerNodes =
        requestPtr.p->m_cteOwnerNodes + c * max_nodes;
    for (Uint32 n = 0; n < cteNodeCount; n++) {
      Uint32 nodeId = 0, cteAggKey = 0, ownerInstance = 0;
      if (unlikely(!reader.getWord(&nodeId) || !reader.getWord(&cteAggKey) ||
                   !reader.getWord(&ownerInstance) || nodeId >= max_nodes ||
                   (n > 0 && nodeId <= ownerNodes[n - 1]))) {
        jam();
        return DbspjErr::InvalidRequest;
      }
      requestPtr.p->m_cteOwnerNodes[c * max_nodes + n] = nodeId;
      requestPtr.p->m_cteAggStateKeys[c * max_nodes + nodeId] = cteAggKey;
      requestPtr.p->m_cteAggOwnerInstances[c * max_nodes + nodeId] =
          ownerInstance;
      DEB_CTE(("(%u) CTE aggStateKey: cte[%u] node=%u key=%u",
               instance(), c, nodeId, cteAggKey));
    }
  }
  return 0;
}

/**
 * The root TreeNode takes ownership of the KeyInfo section of the request.
 * A key that parseDA built too (NI_KEY_CONSTS/PARAMS) is released (P-12).
 */
void Dbspj::setRootKeyInfo(Ptr<TreeNode> rootNodePtr, Uint32 keyPtrI) {
  if (unlikely(rootNodePtr.p->m_send.m_keyInfoPtrI != RNIL)) {
    jam();
    releaseSection(rootNodePtr.p->m_send.m_keyInfoPtrI);
  }
  rootNodePtr.p->m_send.m_keyInfoPtrI = keyPtrI;
}

/**
 * END - MODULE SCAN_FRAGREQ
 */

/**
 * MODULE GENERIC
 */
Uint32
Dbspj::build(Build_context& ctx,
             Ptr<Request> requestPtr,
             SectionReader & tree,
             SectionReader & param)
{
  Uint32 tmp0 = 0;
  Uint32 tmp1 = 0;
  Uint32 err = DbspjErr::ZeroLengthQueryTree;
  ctx.m_cnt = 0;
  ctx.m_scan_cnt = 0;
  ctx.m_aggregate_node_count = 0;

  tree.getWord(&tmp0);
  Uint32 loop = QueryTree::getNodeCnt(tmp0);

  DEBUG("::build()");
  err = DbspjErr::InvalidTreeNodeCount;
  if (loop == 0 || loop > NDB_SPJ_MAX_TREE_NODES) {
    jam();
    goto error;
  }

  while (ctx.m_cnt < loop) {
    DEBUG(" - loop " << ctx.m_cnt << " pos: " << tree.getPos().currPos);
    bool treePeekOk = tree.peekWord(&tmp0);
    bool paramPeekOk = param.peekWord(&tmp1);
    Uint32 node_len = QueryNode::getLength(tmp0);
    Uint32 param_len = QueryNodeParameters::getLength(tmp1);
    Uint32 node_op = QueryNode::getOpType(tmp0);
    Uint32 param_op = QueryNodeParameters::getOpType(tmp1);
    (void)node_op;
    (void)param_op;
    DEB_CTE(("(%u) build loop node[%u]: treePeek=%d paramPeek=%d "
             "node_op=%u node_len=%u param_op=%u param_len=%u "
             "paramPos=%u paramSize=%u",
             instance(), ctx.m_cnt,
             (int)treePeekOk, (int)paramPeekOk,
             node_op, node_len, param_op, param_len,
             param.getPos().currPos, param.getSize()));
    /**
     * A tree or parameter block that ends before the declared node count,
     * or a node shorter than its header, is malformed (P-20). Without the
     * peek the length came from the previous node.
     */
    err = DbspjErr::InvalidTreeNodeSpecification;
    if (unlikely(!treePeekOk || node_len == 0)) {
      jam();
      goto error;
    }
    err = DbspjErr::InvalidTreeParametersSpecification;
    if (unlikely(!paramPeekOk || param_len == 0)) {
      jam();
      goto error;
    }

    err = DbspjErr::QueryNodeTooBig;
    if (unlikely(node_len >= NDB_ARRAY_SIZE(m_buffer0))) {
      jam();
      goto error;
    }

    err = DbspjErr::QueryNodeParametersTooBig;
    if (unlikely(param_len >= NDB_ARRAY_SIZE(m_buffer1))) {
      jam();
      goto error;
    }

    err = DbspjErr::InvalidTreeNodeSpecification;
    if (unlikely(tree.getWords(m_buffer0, node_len) == false)) {
      jam();
      goto error;
    }

    err = DbspjErr::InvalidTreeParametersSpecification;
    if (unlikely(param.getWords(m_buffer1, param_len) == false)) {
      jam();
      goto error;
    }

#if defined(DEBUG_LQHKEYREQ) || defined(DEBUG_SCAN_FRAGREQ)
    printf("node: len: %u, ", node_len);
    for (Uint32 i = 0; i < node_len; i++) printf("0x%.8x ", m_buffer0[i]);
    printf("\n");

    printf("param: param_len: %u, ", param_len);
    for (Uint32 i = 0; i < param_len; i++) printf("0x%.8x ", m_buffer1[i]);
    printf("\n");
#endif

#ifdef DEBUG_JOIN_AGG_TRACE
    {
      /* Decode tree node header and flags */
      Uint32 treeBits = (node_len > 1) ? m_buffer0[1] : 0;
      Uint32 paramBits = (param_len > 1) ? m_buffer1[1] : 0;
      DEB_JOIN_AGG(("(%u) DBSPJ build() node[%u]: op=%u len=%u  "
                     "treeBits=0x%08x paramBits=0x%08x",
                     instance(),
                     ctx.m_cnt,
                     node_op,
                     node_len,
                     treeBits,
                     paramBits));
      /* Decode key flags */
      const char *agg = (treeBits & DABits::NI_AGGREGATE) ?
        " NI_AGGREGATE" : "";
      const char *aggLeaf = (treeBits & DABits::NI_AGGREGATE_LEAF) ?
        " NI_AGGREGATE_LEAF" : "";
      const char *linked = (treeBits & DABits::NI_LINKED_ATTR) ?
        " NI_LINKED_ATTR" : "";
      const char *keyLnk = (treeBits & DABits::NI_KEY_LINKED) ?
        " NI_KEY_LINKED" : "";
      const char *attrInt = (treeBits & DABits::NI_ATTR_INTERPRET) ?
        " NI_ATTR_INTERPRET" : "";
      const char *attrLnk = (treeBits & DABits::NI_ATTR_LINKED) ?
        " NI_ATTR_LINKED" : "";
      const char *piInt = (paramBits & DABits::PI_ATTR_INTERPRET) ?
        " PI_ATTR_INTERPRET" : "";
      const char *piList = (paramBits & DABits::PI_ATTR_LIST) ?
        " PI_ATTR_LIST" : "";
      DEB_JOIN_AGG(("(%u)  flags:%s%s%s%s%s%s%s%s",
                     instance(),
                     agg,
                     aggLeaf,
                     linked,
                     keyLnk,
                     attrInt,
                     attrLnk,
                     piInt,
                     piList));
      dumpWordsToLog(instance(), "  tree node", m_buffer0, node_len);
      dumpWordsToLog(instance(), "  param node", m_buffer1, param_len);
    }
#endif

    err = DbspjErr::UnknowQueryOperation;
    if (unlikely(node_op != param_op)) {
      jam();
#ifdef DEBUG_CTE
      DEB_CTE(("(%u) build node[%u]: node_op=%u != param_op=%u "
               "param_len=%u paramPos=%u paramSize=%u "
               "tmp1=0x%08x",
        instance(), ctx.m_cnt,
        node_op, param_op, param_len,
        param.getPos().currPos, param.getSize(),
        tmp1));
      /* Dump raw param words around the mismatch position */
      {
        SectionReader::PosInfo savedPos = param.getPos();
        Uint32 remaining = param.getSize() - savedPos.currPos;
        Uint32 dumpLen = (remaining > 12) ? 12 : remaining;
        Uint32 dumpBuf[12];
        param.getWords(dumpBuf, dumpLen);
        for (Uint32 d = 0; d < dumpLen; d++) {
          DEB_CTE(("  param[%u+%u] = 0x%08x",
            savedPos.currPos, d, dumpBuf[d]));
        }
        param.setPos(savedPos);
      }
#endif
      goto error;
    }
    if (ERROR_INSERTED_CLEAR(17006)) {
      g_eventLogger->info(
          "Injecting UnknowQueryOperation error 17006 at line %d file %s",
          __LINE__, __FILE__);
      jam();
      goto error;
    }

    const OpInfo *info = NULL;
    if (unlikely(node_op == QueryNode::QN_SCAN_FRAG_v1)) {
      /**
       * Convert the deprecated SCAN_FRAG_v1 node+param to new SCAN_FRAG:
       *  - The 'node' formats are identical, no conversion needed.
       *  - The QN_ScanFragParameters has two additional 'batch_size' members.
       *    In addition there is three unused Uint32 member for future use. (5)
       *    Extend entire param block to make room for it, fill in from 'req'.
       *
       *    {len, requestInfo, resultData}
       *     -> {len, requestInfo, resultData,
       *         batch_size_rows, batch_size_bytes, unused0-2}
       */
      jam();
      QN_ScanFragParameters_v1 *param_old =
          (QN_ScanFragParameters_v1 *)m_buffer1;
      const Uint32 requestInfo = param_old->requestInfo;
      const Uint32 resultData = param_old->resultData;

      err = checkV1ScanParameters(ctx, param_len, param_old->NodeSize, 5);
      if (unlikely(err != 0)) {
        jam();
        goto error;
      }
      QN_ScanFragParameters *param = (QN_ScanFragParameters *)m_buffer1;
      /* Moving data beyond 'NodeSize' after the space for new parameters */
      memmove(((Uint32 *)param) + param->NodeSize,
              ((Uint32 *)param_old) + param_old->NodeSize,
              (param_len - param_old->NodeSize) * sizeof(Uint32));
      param_len += 5;

      param->requestInfo = requestInfo;
      param->resultData = resultData;

      /* Calculate and fill in param 'batchSize' from request */
      Signal *signal = ctx.m_start_signal;
      const ScanFragReq *req = (const ScanFragReq *)(signal->getDataPtr());
      param->batch_size_rows = req->batch_size_rows;
      param->batch_size_bytes = req->batch_size_bytes;
      param->parallelScans = 0;
      param->unused1 = 0;
      param->maxRows = 0;

      /* Execute root scan with full parallelism - as SCAN_FRAG_v1 always did */
      param->requestInfo |= QN_ScanFragParameters::SFP_PARALLEL;

      info = &Dbspj::g_ScanFragOpInfo;
    } else if (unlikely(node_op == QueryNode::QN_SCAN_INDEX_v1)) {
      /**
       * Convert the deprecated SCAN_INDEX_v1 node+param to new SCAN_FRAG:
       *  - The 'node' formats are identical, no conversion needed.
       *  - The QN_ScanIndexParameters has split the single batchSize into
       *    two separate 'batch_size' members and introduced an additional
       *    three unused Uint32 members for future use. (Total 4)
       *    Extend entire param block to make room for it,
       *    fill in from old batchSize argument.
       *
       *    {len, requestInfo, batchSize, resultData}
       *     -> {len, requestInfo, resultData,
       *         batch_size_rows, batch_size_bytes, unused0-2}
       */
      jam();
      QN_ScanIndexParameters_v1 *param_old =
          (QN_ScanIndexParameters_v1 *)m_buffer1;
      const Uint32 requestInfo = param_old->requestInfo;
      const Uint32 batchSize = param_old->batchSize;
      const Uint32 resultData = param_old->resultData;

      err = checkV1ScanParameters(ctx, param_len, param_old->NodeSize, 4);
      if (unlikely(err != 0)) {
        jam();
        goto error;
      }
      QN_ScanFragParameters *param = (QN_ScanFragParameters *)m_buffer1;
      /* Moving data beyond 'NodeSize' after the space for new parameters */
      memmove(((Uint32 *)param) + param->NodeSize,
              ((Uint32 *)param_old) + param_old->NodeSize,
              (param_len - param_old->NodeSize) * sizeof(Uint32));
      param_len += 4;

      param->requestInfo = requestInfo;
      param->resultData = resultData;
      param->batch_size_rows =
          batchSize & ~(0xFFFFFFFF << QN_ScanIndexParameters_v1::BatchRowBits);
      param->batch_size_bytes =
          batchSize >> QN_ScanIndexParameters_v1::BatchRowBits;
      param->parallelScans = 0;
      param->unused1 = 0;
      param->maxRows = 0;

      info = &Dbspj::g_ScanFragOpInfo;
    } else {
      info = getOpInfo(node_op);
      if (unlikely(info == NULL)) {
        jam();
        goto error;
      }
    }

    QueryNode *qn = (QueryNode *)m_buffer0;
    QueryNodeParameters *qp = (QueryNodeParameters *)m_buffer1;
    qn->len = node_len;
    qp->len = param_len;
    err = (this->*(info->m_build))(ctx, requestPtr, qn, qp);
    if (unlikely(err != 0)) {
      jam();
      goto error;
    }

    /**
     * Mark embedded nodes that belong to a CTE subtree.
     * cte_subtree_build() sets m_cteSubtreeRemaining = numNodes;
     * the subsequent numNodes are the embedded materialization nodes.
     *
     * QN_CTE_LOOKUP and QN_CTE_SCAN nodes inside a subtree read from
     * OTHER CTEs. Only a subtree root driving materialization is marked
     * T_CTE_SCAN below; child CTE readers are driven by their parent.
     */
    if (ctx.m_cteSubtreeRemaining > 0 &&
        node_op != QueryNode::QN_CTE_SUBTREE) {
      ctx.m_cteSubtreeRemaining--;
      DEB_CTE(("(%u) SubtreeRemaining: %u",
        instance(), ctx.m_cteSubtreeRemaining));

      /* Part A: every node inside a CTE subtree belongs to the
       * enclosing CTE. Record the cteId on every member so
       * cte_lookup_send() can route a nested CTE_LOOKUP's result
       * into the enclosing CTE's joinAggStateKey (otherwise the
       * RNIL m_cteId falls through to the main aggregator). */
      Ptr<TreeNode> nodePtr = ctx.m_node_list[ctx.m_cnt];
      nodePtr.p->m_cteId = ctx.m_cteSubtreeCteId;

      const bool isCteOnlyNode =
          (node_op == QueryNode::QN_CTE_LOOKUP ||
           node_op == QueryNode::QN_CTE_SCAN);

      if (!isCteOnlyNode) {
        jam();
        nodePtr.p->m_bits |= TreeNode::T_CTE_SCAN;

        // Record the scan tree node in the CteContext
        for (Uint32 i = 0; i < requestPtr.p->m_numCtes; i++) {
          if (requestPtr.p->m_cteContexts[i].m_cteId ==
              ctx.m_cteSubtreeCteId) {
            requestPtr.p->m_cteContexts[i].m_scanTreeNodeNo =
                nodePtr.p->m_node_no;
            break;
          }
        }
      }

      /* For any aggregate leaf inside a CTE subtree, check whether
       * the subtree root is a CTE-only node (lookupCte / scanCte).
       * If so, the root must become the materialization start point
       * (T_CTE_SCAN), since there's no real-table scan driving it.
       * If the root is a real-table node, mark it T_CTE_INDIRECT_FEED
       * so scanFrag_send() skips JoinAggFlag on its SCAN_FRAGREQ. */
      if ((nodePtr.p->m_bits & TreeNode::T_AGGREGATE_LEAF) != 0) {
        jam();
        Uint32 ancestorPtrI = nodePtr.p->m_parentPtrI;
        bool foundScanAncestor = false;
        while (ancestorPtrI != RNIL) {
          Ptr<TreeNode> ancestorPtr;
          ndbrequire(m_treenode_pool.getPtr(ancestorPtr, ancestorPtrI));
          if (ancestorPtr.p->m_parentPtrI == RNIL) {
            const bool ancestorIsCteOnly =
                (ancestorPtr.p->m_info == &g_CteLookupOpInfo ||
                 ancestorPtr.p->m_info == &g_CteScanOpInfo);
            if (ancestorIsCteOnly) {
              ancestorPtr.p->m_bits |= TreeNode::T_CTE_SCAN;
              DEB_CTE(("(%u) build: mark T_CTE_SCAN on CTE-only "
                       "subtree root node %u (agg leaf "
                       "node %u cteId=%u)",
                       instance(), ancestorPtr.p->m_node_no,
                       nodePtr.p->m_node_no,
                       nodePtr.p->m_cteId));
              for (Uint32 i = 0; i < requestPtr.p->m_numCtes; i++) {
                if (requestPtr.p->m_cteContexts[i].m_cteId ==
                    ctx.m_cteSubtreeCteId) {
                  requestPtr.p->m_cteContexts[i].m_scanTreeNodeNo =
                      ancestorPtr.p->m_node_no;
                  break;
                }
              }
            } else {
              ancestorPtr.p->m_bits |= TreeNode::T_CTE_INDIRECT_FEED;
              DEB_CTE(("(%u) build: mark T_CTE_INDIRECT_FEED on "
                       "subtree root node %u (agg leaf "
                       "node %u cteId=%u)",
                       instance(), ancestorPtr.p->m_node_no,
                       nodePtr.p->m_node_no,
                       nodePtr.p->m_cteId));
            }
            foundScanAncestor = true;
            break;
          }
          /* A real-table node between the root and the aggregate leaf
           * returns its rows to DBSPJ to drive its children, as the
           * root does: only the leaf feeds the CTE's aggregation.  With
           * T_CTE_SCAN alone lookup_send() and scanFrag_send() set
           * JoinAggFlag on it, and its rows went through the leaf's
           * aggregation program instead (E-8b, "t JOIN c JOIN n" in a
           * CTE body: error 1869). */
          if (ancestorPtr.p->m_bits & TreeNode::T_CTE_SCAN) {
            jam();
            ancestorPtr.p->m_bits |= TreeNode::T_CTE_INDIRECT_FEED;
          }
          ancestorPtrI = ancestorPtr.p->m_parentPtrI;
        }
        /* A CTE reader can be both the subtree root and its aggregate
         * leaf. Mark both scanCte and constant-key lookupCte roots as
         * materialization start points. In particular, RonSQL can turn
         * a scan of a single-group predecessor into lookupCte; without
         * T_CTE_SCAN the READY broadcast never starts that subtree.
         * The scheduler dispatches through m_info->m_start, selecting
         * cte_scan_start or cte_lookup_start as appropriate. */
        if (!foundScanAncestor && isCteOnlyNode &&
            nodePtr.p->m_parentPtrI == RNIL) {
          jam();
          nodePtr.p->m_bits |= TreeNode::T_CTE_SCAN;
          DEB_CTE(("(%u) build: mark T_CTE_SCAN on nested "
                   "CTE reader root node %u (subtree CTE %u, "
                   "feeds enclosing aggregator)",
                   instance(), nodePtr.p->m_node_no,
                   ctx.m_cteSubtreeCteId));
          for (Uint32 i = 0; i < requestPtr.p->m_numCtes; i++) {
            if (requestPtr.p->m_cteContexts[i].m_cteId ==
                ctx.m_cteSubtreeCteId) {
              requestPtr.p->m_cteContexts[i].m_scanTreeNodeNo =
                  nodePtr.p->m_node_no;
              break;
            }
          }
        }
      }

      /**
       * The last node of the subtree.  In a body with an aggregate leaf
       * only that leaf feeds the CTE's aggregation; every other
       * real-table node returns its rows to DBSPJ.  The walk above marks
       * the nodes between the root and the leaf.  A node beside that
       * path, a lookup that is not above the last table, kept T_CTE_SCAN
       * alone, so lookup_send() set JoinAggFlag on it and its rows went
       * through the leaf's aggregation program as well:
       * "orders JOIN customer c2 JOIN customer c3", both keyed from
       * orders, in a CTE body failed with error 1869 (RONDB-1124).
       */
      if (ctx.m_cteSubtreeRemaining == 0) {
        jam();
        bool bodyHasAggLeaf = false;
        for (Uint32 i = 0; i <= ctx.m_cnt; i++) {
          const Ptr<TreeNode> memberPtr = ctx.m_node_list[i];
          if (memberPtr.p->m_cteId == ctx.m_cteSubtreeCteId &&
              (memberPtr.p->m_bits & TreeNode::T_AGGREGATE_LEAF) != 0) {
            jam();
            bodyHasAggLeaf = true;
            break;
          }
        }
        for (Uint32 i = 0; bodyHasAggLeaf && i <= ctx.m_cnt; i++) {
          Ptr<TreeNode> memberPtr = ctx.m_node_list[i];
          const bool realTable = (memberPtr.p->m_info == &g_LookupOpInfo ||
                                  memberPtr.p->m_info == &g_ScanFragOpInfo);
          if (memberPtr.p->m_cteId == ctx.m_cteSubtreeCteId && realTable &&
              (memberPtr.p->m_bits & TreeNode::T_CTE_SCAN) != 0 &&
              (memberPtr.p->m_bits & TreeNode::T_AGGREGATE_LEAF) == 0 &&
              (memberPtr.p->m_bits & TreeNode::T_CTE_INDIRECT_FEED) == 0) {
            jam();
            memberPtr.p->m_bits |= TreeNode::T_CTE_INDIRECT_FEED;
            DEB_CTE(("(%u) build: mark T_CTE_INDIRECT_FEED on node %u "
                     "beside the path to the agg leaf (cteId=%u)",
                     instance(), memberPtr.p->m_node_no,
                     ctx.m_cteSubtreeCteId));
          }
        }
      }
    }

    /**
     * m_start_signal is consumed inside parseScanFrag() and
     * lookup_build() when they detect the main query root
     * (ctx.m_start_signal != NULL && cteSubtreeRemaining == 0).
     * They set ctx.m_start_signal = NULL after use.
     *
     * For CTE compound queries, the signal is preserved through
     * CTE subtree nodes until the main query root is built.
     * For non-CTE queries, the first node (root) consumes it.
     */

#ifdef DEBUG_CTE_BUILD
    /* Post-build flag dump: print the final TreeNode state that
     * cte_lookup_build / scanFrag_build / lookup_build / etc. have set on
     * this node, PLUS the subtree membership bits applied in the
     * block above. Useful for debugging CTE routing bugs where the
     * TreeNode flags disagree with what later signal handlers
     * expect.
     *
     * Gated on DEBUG_CTE_BUILD (separate from DEBUG_CTE) because
     * this dump is very verbose — one line per built node per
     * incoming SCAN_FRAGREQ. Keeping it off by default lets us
     * enable DEBUG_CTE for state-transition tracing without
     * drowning the log in build dumps.
     *
     * Prints a human-readable node type via m_info comparison so
     * "op=6" / "op=7" aren't inscrutable, and notes CTE_SUBTREE
     * containers explicitly since their T_LEAF bit is the stale
     * default from TreeNode's ctor (containers aren't leaf ops
     * and shouldn't be interpreted that way). The whole block is
     * #ifdef'd so the locals don't generate unused-variable
     * warnings when disabled. */
    {
      Ptr<TreeNode> dumpPtr = ctx.m_node_list[ctx.m_cnt];
      Uint32 bits = dumpPtr.p->m_bits;
      const char *typeName = "?";
      bool isContainer = false;
      if (dumpPtr.p->m_info == &g_LookupOpInfo) {
        typeName = "LOOKUP";
      } else if (dumpPtr.p->m_info == &g_ScanFragOpInfo) {
        typeName = "SCAN";
      } else if (dumpPtr.p->m_info == &g_CteLookupOpInfo) {
        typeName = "CTE_LOOKUP";
      } else if (dumpPtr.p->m_info == &g_CteScanOpInfo) {
        typeName = "CTE_SCAN";
      } else if (dumpPtr.p->m_info == &g_CteSubtreeOpInfo) {
        typeName = "CTE_SUBTREE";
        isContainer = true;
      }
      DEB_CTE_BUILD(("(%u) build node[%u]: %s op=%u m_cteId=%u "
               "m_parentPtrI=0x%x bits=0x%08x%s%s%s%s%s%s%s%s%s%s%s%s%s",
               instance(),
               ctx.m_cnt,
               typeName,
               node_op,
               dumpPtr.p->m_cteId,
               dumpPtr.p->m_parentPtrI,
               bits,
               isContainer ? " [container — T_LEAF is stale default]" :
                   ((bits & TreeNode::T_LEAF) ? " T_LEAF" : ""),
               (bits & TreeNode::T_INNER_JOIN) ? " T_INNER_JOIN" : "",
               (bits & TreeNode::T_FIRST_MATCH) ? " T_FIRST_MATCH" : "",
               (bits & TreeNode::T_ANTI_JOIN) ? " T_ANTI_JOIN" : "",
               (bits & TreeNode::T_EXPECT_TRANSID_AI) ?
                   " T_EXPECT_TRANSID_AI" : "",
               (bits & TreeNode::T_ATTR_INTERPRETED) ?
                   " T_ATTR_INTERPRETED" : "",
               (bits & TreeNode::T_KEYINFO_CONSTRUCTED) ?
                   " T_KEYINFO_CONSTRUCTED" : "",
               (bits & TreeNode::T_ATTRINFO_CONSTRUCTED) ?
                   " T_ATTRINFO_CONSTRUCTED" : "",
               (bits & TreeNode::T_ONE_SHOT) ? " T_ONE_SHOT" : "",
               (bits & TreeNode::T_BUFFER_ANY) ? " T_BUFFER_ANY" : "",
               (bits & TreeNode::T_AGGREGATE_LEAF) ?
                   " T_AGGREGATE_LEAF" : "",
               (bits & TreeNode::T_CTE_SCAN) ? " T_CTE_SCAN" : "",
               (bits & TreeNode::T_CTE_INDIRECT_FEED) ?
                   " T_CTE_INDIRECT_FEED" : "",
               ""));
    }
#endif  // DEBUG_CTE_BUILD

    ndbrequire(ctx.m_cnt < NDB_ARRAY_SIZE(ctx.m_node_list));
    ctx.m_cnt++;
  }
  requestPtr.p->m_node_cnt = ctx.m_cnt;

  if (ctx.m_scan_cnt > 1) {
    jam();
    requestPtr.p->m_bits |= Request::RT_MULTI_SCAN;
  }

  /* Before validateAggregateFlags(), whose cap for the scan ancestor of
   * an outer-joined aggregation is applied to what this sets. */
  setLocalBatchSizes(requestPtr);

  err = validateAggregateFlags(ctx, requestPtr);
  if (unlikely(err != 0)) {
    jam();
    goto error;
  }

  // Set up the order of execution plan
  err = buildExecPlan(requestPtr);
  if (unlikely(err != 0)) {
    jam();  // P-19
    goto error;
  }

#ifdef DEBUG_CTE
  dumpRequest("after buildExecPlan", requestPtr);
#endif

  // Construct RowBuffers where required
  err = initRowBuffers(requestPtr);
  if (unlikely(err != 0)) {
    jam();
    goto error;
  }

  return 0;

error:
  jam();
  return err;
}

/**
 * RONDB-1124: the tables a join scans: the table scans of the main query
 * (cteId RNIL) or of the body of one CTE, a scan of a CTE counted as a
 * table. A table read by key reads one row for each row of its parent
 * and has no batch of its own, so it is not counted.
 */
Uint32 Dbspj::scansOfJoin(Ptr<Request> requestPtr, Uint32 cteId) {
  Uint32 scans = 0;
  Local_TreeNode_list list(m_treenode_pool, requestPtr.p->m_nodes);
  Ptr<TreeNode> nodePtr;
  for (list.first(nodePtr); !nodePtr.isNull(); list.next(nodePtr)) {
    if (nodePtr.p->m_cteId == cteId &&
        (nodePtr.p->m_info == &g_ScanFragOpInfo ||
         nodePtr.p->m_info == &g_CteScanOpInfo)) {
      scans++;
    }
  }
  return scans;
}

/**
 * RONDB-1124: the batch of a scan whose rows stay in the data node.
 *
 * The NDB API sends each scan the batch it could take itself: its
 * BatchSize rows (384 unless configured), and bytes for the columns it
 * reads, which is none for a table of an aggregating join, so 12 bytes a
 * row. No row of such a scan goes to the API: the rows of the last table
 * are aggregated in DBLQH, and those of the tables above it come here to
 * make the keys of the next table. The rows in a batch decide how many
 * times each joined table is scanned, so the batch is chosen here:
 *
 * - Which scans: the scans of tables and of CTEs in the main query of a
 *   request with aggregation that send no column to the API, and every
 *   scan of a table or of a CTE in a CTE body.
 * - Rows: LocalBatchRows, or what the API sent if that is more. Then at
 *   most MaxCorrelationId divided by the tables the join scans
 *   (scansOfJoin): the 4096 rows are a budget of the join, so a join of
 *   five scanned tables has 819 rows a table. DBLQH's limit per fragment
 *   request is applied where the requests are sent, as before.
 * - Bytes: LocalBatchBytes, or what the API sent if that is more. A scan
 *   of a CTE has no bytes in its batch.
 *
 * A scan of a CTE behaves as a table: its rows are the groups of the CTE
 * that DBLQH sends here as the parent rows of the next table
 * (CTE_SCAN_REQ), where the API allowed at most CteScanBatchNoBreak a
 * batch. DBLQH takes real-time breaks between the rows of a batch
 * (Dblqh::cteScanEmitResults); a node whose DBLQH does not is asked for
 * no more than before (cte_scan_sendReq). A scan of a CTE that feeds an
 * aggregation in DBLQH sends no rows and has no use for the batch.
 *
 * Runs when the tree is built and no scan has started. The NDB API has
 * no buffer for these rows, so nothing there depends on the batch.
 * DUMP 2652 0 turns it off.
 */
void Dbspj::setLocalBatchSizes(Ptr<Request> requestPtr) {
  if (!c_localBatchSize) {
    jam();
    return;
  }
  const bool aggregation =
      (requestPtr.p->m_bits & Request::RT_AGGREGATE) != 0;

  Local_TreeNode_list list(m_treenode_pool, requestPtr.p->m_nodes);
  Ptr<TreeNode> treeNodePtr;

  /**
   * The scans whose rows are the parent rows of a scan that gets a block
   * of values with every range (T_ATTRINFO_CONSTRUCTED): the nearest
   * scan above such a scan.  The NDB API has given each of them a batch
   * whose rows fit in one request of the scan below
   * (MaxScanAttrInfoWords), so its rows are taken as they are and not
   * raised to LocalBatchRows.
   */
  TreeNodeBitMask feedsBlocks;
  for (list.first(treeNodePtr); !treeNodePtr.isNull();
       list.next(treeNodePtr)) {
    if (treeNodePtr.p->m_info != &g_ScanFragOpInfo ||
        (treeNodePtr.p->m_bits & TreeNode::T_ATTRINFO_CONSTRUCTED) == 0) {
      continue;
    }
    Uint32 parentPtrI = treeNodePtr.p->m_parentPtrI;
    while (parentPtrI != RNIL) {
      jam();
      Ptr<TreeNode> parentPtr;
      ndbrequire(m_treenode_pool.getPtr(parentPtr, parentPtrI));
      if (parentPtr.p->isScan()) {
        jam();
        feedsBlocks.set(parentPtr.p->m_node_no);
        break;
      }
      parentPtrI = parentPtr.p->m_parentPtrI;
    }
  }

  for (list.first(treeNodePtr); !treeNodePtr.isNull();
       list.next(treeNodePtr)) {
    const bool cteScan = (treeNodePtr.p->m_info == &g_CteScanOpInfo);
    if (!cteScan && treeNodePtr.p->m_info != &g_ScanFragOpInfo) {
      continue;
    }
    const Uint32 cteId = treeNodePtr.p->m_cteId;
    if (cteId == RNIL) {
      /* Main query: only when its rows are aggregated in the data node */
      if (!aggregation ||
          (treeNodePtr.p->m_bits & TreeNode::T_USER_PROJECTION) != 0) {
        jam();
        continue;
      }
    }
    jam();
    const Uint32 scans = scansOfJoin(requestPtr, cteId);
    ndbassert(scans > 0);
    const Uint32 budget = MaxCorrelationId / ((scans > 0) ? scans : 1);

    if (cteScan) {
      jam();
      CteScanData &data = treeNodePtr.p->m_cteScan_data;
      Uint32 cteRows = MAX(data.m_batchSize, LocalBatchRows);
      if (feedsBlocks.get(treeNodePtr.p->m_node_no) &&
          data.m_batchSize != 0 && data.m_batchSize < cteRows) {
        /* RONDB-1124 (A1): an index scan below the CTE scan gets a block
         * of values with every range, as below a fragment scan: the API's
         * batch fits them in one request of that scan. */
        jam();
        cteRows = data.m_batchSize;
      }
      if (cteRows > budget) {
        jam();
        cteRows = budget;
      }
      if (cteRows == 0) {
        cteRows = 1;
      }
      data.m_batchSize = cteRows;
      treeNodePtr.p->m_batch_size = cteRows;
      continue;
    }

    ScanFragReq *const req = reinterpret_cast<ScanFragReq *>(
        treeNodePtr.p->m_scanFrag_data.m_scanFragReq);

    Uint32 rows = MAX(req->batch_size_rows, LocalBatchRows);
    if (feedsBlocks.get(treeNodePtr.p->m_node_no) &&
        req->batch_size_rows != 0 && req->batch_size_rows < rows) {
      jam();
      rows = req->batch_size_rows;
    }
    if (rows > budget) {
      jam();
      rows = budget;
    }
    if (rows == 0) {
      rows = 1;
    }
    Uint32 bytes = MAX(req->batch_size_bytes, LocalBatchBytes);
    if (bytes < rows) {
      bytes = rows;  // DBLQH refuses more rows than bytes
    }
    req->batch_size_rows = rows;
    req->batch_size_bytes = bytes;
    treeNodePtr.p->m_batch_size = rows;
  }
}

/**
 * Validate aggregate flag consistency before execution.
 * The NDB API sets NI_AGGREGATE on every node and NI_AGGREGATE_LEAF
 * on one or more leaf nodes. For multi-leaf star schema queries,
 * multiple leaves may have NI_AGGREGATE_LEAF. Verify this to catch
 * malformed queries early rather than crashing later in DBTC/DBLQH.
 *
 * NI_AGGREGATE on CTE subtree nodes (T_CTE_SCAN) does not set
 * RT_AGGREGATE or count toward m_aggregate_node_count. CTE
 * aggregation uses the T_CTE_SCAN/JoinAggFlag path independently.
 * This allows the main SELECT to be a normal SPJ query while CTEs
 * aggregate their materialization data.
 */
Uint32
Dbspj::validateAggregateFlags(Build_context &ctx, Ptr<Request> requestPtr) {
  if (requestPtr.p->m_bits & Request::RT_AGGREGATE) {
    jam();
    Uint32 aggregate_leaf_count = 0;
    bool aggregate_leaf_all_are_leaves = true;

    Local_TreeNode_list list(m_treenode_pool, requestPtr.p->m_nodes);
    Ptr<TreeNode> treeNodePtr;
    for (list.first(treeNodePtr); !treeNodePtr.isNull();
         list.next(treeNodePtr)) {
      /* Count only main query aggregate leaves. Exclude anything
       * inside a CTE subtree — those use the CTE materialization
       * path (either direct scan-agg feed for readTuple-style leaves
       * or indirect via cte_lookup_send's joinAggStateKey for
       * nested CTE_LOOKUP leaves). The m_cteId == RNIL predicate
       * is the canonical "not part of a subtree" check: it covers
       * subtree containers, T_CTE_SCAN nodes, AND nested
       * CTE_LOOKUP / CTE_SCAN children (which are not marked
       * T_CTE_SCAN — see build-loop Part A handling). */
      if ((treeNodePtr.p->m_bits & TreeNode::T_AGGREGATE_LEAF) &&
          treeNodePtr.p->m_cteId == RNIL) {
        jam();
        treeNodePtr.p->m_agg_leaf_index = aggregate_leaf_count;
        DEB_STAR_AGG(("(%u)DBSPJ STAR_AGG: node %u is agg leaf index %u,"
                      " isLeaf=%d",
                      instance(),
                      treeNodePtr.p->m_node_no,
                      aggregate_leaf_count,
                      treeNodePtr.p->isLeaf()));
        aggregate_leaf_count++;
        if (!treeNodePtr.p->isLeaf()) {
          aggregate_leaf_all_are_leaves = false;
        }
        /**
         * A first-match fragment scan as the aggregation leaf (the
         * semi-join of an EXISTS): each fragment ends a range at its
         * first row and gives that row to the aggregation, so a parent
         * row is aggregated once only when its range goes to a single
         * fragment.  That is a scan pruned by a constant key or by a
         * pattern, but not to a fanout interval: an interval spans
         * several fragments, also for a constant key (T_CONST_PRUNE with
         * T_PRUNE_INTERVAL).  An unpruned one would aggregate a parent
         * row once for each fragment with a match.  The anti-join leaf
         * (T_ANTI_JOIN, NOT EXISTS) aggregates no row of its scan and is
         * not limited.  The bits come from the API, so the query is
         * refused, not the node.
         */
        if (treeNodePtr.p->m_info == &g_ScanFragOpInfo &&
            (treeNodePtr.p->m_bits & TreeNode::T_FIRST_MATCH) &&
            !(treeNodePtr.p->m_bits & TreeNode::T_ANTI_JOIN)) {
          const Uint32 bits = treeNodePtr.p->m_bits;
          const bool oneFragment =
              (bits & (TreeNode::T_CONST_PRUNE | TreeNode::T_PRUNE_PATTERN)) &&
              !(bits & TreeNode::T_PRUNE_INTERVAL);
          if (unlikely(!oneFragment)) {
            jam();
            g_eventLogger->debug(
                "DBSPJ %u: first-match aggregation leaf, node %u, is not"
                " pruned to one fragment",
                instance(), treeNodePtr.p->m_node_no);
            return DbspjErr::UnprunedFirstMatchAggLeaf;
          }
        }
      }
    }

    /* When CTE subtree nodes exist, only main query nodes contribute
     * to m_aggregate_node_count (CTE subtree nodes are excluded via
     * ctx.m_cteSubtreeRemaining during build). Count the CTE-subtree
     * nodes by m_cteId != RNIL; this uniformly covers containers,
     * base-table materialization nodes (T_CTE_SCAN) and nested
     * CTE_LOOKUP / CTE_SCAN children. The all-or-nothing balance
     * then only applies to the remaining main-query nodes. */
    {
      Uint32 cteNodeCount = 0;
      for (list.first(treeNodePtr); !treeNodePtr.isNull();
           list.next(treeNodePtr)) {
        if (treeNodePtr.p->m_cteId != RNIL)
          cteNodeCount++;
      }
      if (unlikely(ctx.m_aggregate_node_count + cteNodeCount !=
                   ctx.m_cnt)) {
        jam();
        return DbspjErr::InvalidAggregateFlags;
      }
    }
    if (unlikely(aggregate_leaf_count < 1)) {
      jam();
      return DbspjErr::InvalidAggregateFlags;
    }
    if (unlikely(!aggregate_leaf_all_are_leaves)) {
      jam();
      return DbspjErr::InvalidAggregateFlags;
    }

    /* Main aggregation needs the per-node agg state supplied by the
     * request's [nodeId, aggStateKey] pairs (parsed into m_aggNodes).
     * DBTC only performs JOIN_AGG_SETUP on the scan path, so a
     * lookup-protocol (TCKEYREQ) aggregate request — or a scan request
     * missing its aggStateKeys section — arrives with an empty
     * m_aggNodes.  The tree bits are API-controlled data: fail the
     * query, not the node (the aggregate-leaf sends previously
     * ndbrequire-crashed on this at DbspjMain.cpp:8748). */
    if (unlikely(requestPtr.p->m_aggNodes.isclear())) {
      jam();
      return DbspjErr::InvalidAggregateFlags;
    }

    /**
     * Validate multi-leaf consistency: all aggregate leaf nodes must
     * share the same parent (fan-out from a single node). Different
     * parents would require separate aggregation states which is not
     * supported.
     */
    if (aggregate_leaf_count > 1) {
      jam();
      Uint32 commonParent = RNIL;
      for (list.first(treeNodePtr); !treeNodePtr.isNull();
           list.next(treeNodePtr)) {
        if ((treeNodePtr.p->m_bits & TreeNode::T_AGGREGATE_LEAF) &&
            treeNodePtr.p->m_cteId == RNIL) {
          jam();
          if (commonParent == RNIL) {
            commonParent = treeNodePtr.p->m_parentPtrI;
          } else if (treeNodePtr.p->m_parentPtrI != commonParent) {
            jam();
            g_eventLogger->debug(
                "DBSPJ %u: Multi-leaf aggregate nodes have different "
                "parents (node %u parent %u vs expected %u)",
                instance(), treeNodePtr.p->m_node_no,
                treeNodePtr.p->m_parentPtrI, commonParent);
            return DbspjErr::InvalidAggregateFlags;
          }
        }
      }
      DEB_STAR_AGG(("(%u)DBSPJ STAR_AGG: %u aggregate leaves, "
                    "commonParent=%u — validated",
                    instance(), aggregate_leaf_count, commonParent));
    }

    /**
     * Mark all ancestors of aggregate leaf nodes with T_AGGREGATE_ANCESTOR.
     * For multi-leaf star schema queries, walk up from EACH aggregate leaf.
     * The union of all ancestor paths gets marked, which is correct because
     * any node that is an ancestor of ANY leaf must participate in the
     * aggregation flow.
     */
    for (list.first(treeNodePtr); !treeNodePtr.isNull();
         list.next(treeNodePtr)) {
      if ((treeNodePtr.p->m_bits & TreeNode::T_AGGREGATE_LEAF) &&
          treeNodePtr.p->m_cteId == RNIL) {
        jam();
        Uint32 parentPtrI = treeNodePtr.p->m_parentPtrI;
        while (parentPtrI != RNIL) {
          jam();
          Ptr<TreeNode> ancestorPtr;
          ndbrequire(m_treenode_pool.getPtr(ancestorPtr, parentPtrI));
          ancestorPtr.p->m_bits |= TreeNode::T_AGGREGATE_ANCESTOR;
          parentPtrI = ancestorPtr.p->m_parentPtrI;
        }
      }
    }

    /**
     * RONDB-1124 (star_schema_chain_plan.md §4.1): with one aggregation
     * leaf, a scan of the main query that is neither the leaf nor one of
     * its ancestors is not joined as SQL joins it.  planSequentialExec
     * plans it after the INNER lookups, so beside a lookup leaf, whose
     * rows go to the aggregation and never come back here to start it,
     * it never runs; beside a scan leaf, the leaf runs once for each
     * parent row and not once for each row of the scan.  The tree comes
     * from the API, so the query is refused.  Lookups beside the leaf's
     * path are joined right (an INNER one runs before the scans and its
     * miss stops the row, a LEFT one has at most one row), and the leaves
     * of a multi-leaf aggregation are beside each other by design.
     */
    if (aggregate_leaf_count == 1) {
      jam();
      for (list.first(treeNodePtr); !treeNodePtr.isNull();
           list.next(treeNodePtr)) {
        if (treeNodePtr.p->m_cteId == RNIL && treeNodePtr.p->isScan() &&
            (treeNodePtr.p->m_bits & (TreeNode::T_AGGREGATE_LEAF |
                                      TreeNode::T_AGGREGATE_ANCESTOR)) ==
                0) {
          jam();
          g_eventLogger->debug(
              "DBSPJ %u: scan node %u is neither the aggregation leaf nor"
              " its ancestor",
              instance(), treeNodePtr.p->m_node_no);
          return DbspjErr::OffPathAggScan;
        }
      }
    }

    /**
     * Enable match tracking on the scan ancestor for intermediate
     * outer join aggregate ancestors. When such a node gets LQHKEYREF(626),
     * DBSPJ doesn't have the parent rowRef. Instead, we track which parent
     * rows were matched via TRANSID_AI, and at completion iterate unmatched
     * rows to inject null rows for the aggregate leaf.
     */
    for (list.first(treeNodePtr); !treeNodePtr.isNull();
         list.next(treeNodePtr)) {
      if ((treeNodePtr.p->m_bits & TreeNode::T_AGGREGATE_ANCESTOR) &&
          !(treeNodePtr.p->m_bits & TreeNode::T_INNER_JOIN)) {
        jam();
        /**
         * Find the nearest scan ancestor by walking m_parentPtrI.
         * We can't use m_scanAncestorPtrI here because setupAncestors()
         * hasn't been called yet at this point in the build sequence.
         */
        Ptr<TreeNode> scanAncestorPtr;
        Uint32 parentPtrI = treeNodePtr.p->m_parentPtrI;
        bool found = false;
        while (parentPtrI != RNIL) {
          jam();
          ndbrequire(m_treenode_pool.getPtr(scanAncestorPtr, parentPtrI));
          if (scanAncestorPtr.p->isScan()) {
            found = true;
            break;
          }
          parentPtrI = scanAncestorPtr.p->m_parentPtrI;
        }
        if (!found) {
          jam();
          continue;  // No scan ancestor - skip this node
        }
        scanAncestorPtr.p->m_bits |=
            TreeNode::T_BUFFER_ROW | TreeNode::T_BUFFER_MAP |
            TreeNode::T_BUFFER_MATCH;
        requestPtr.p->m_bits |= Request::RT_AGG_ANCESTOR_MATCH;
      }
    }
  } else {
    if (unlikely(ctx.m_aggregate_node_count != 0)) {
      jam();
      g_eventLogger->debug(
          "DBSPJ %u: NI_AGGREGATE on %u nodes but RT_AGGREGATE not set",
          instance(), ctx.m_aggregate_node_count);
      return DbspjErr::InvalidAggregateFlags;
    }
  }

  {
    Local_TreeNode_list list(m_treenode_pool, requestPtr.p->m_nodes);
    Ptr<TreeNode> treeNodePtr;
    /**
     * Also enable match tracking for outer-joined aggregate LEAF scans.
     * In fan-out (star) topology, leaves are direct scan children of the
     * root with no intermediate ancestors.  Without T_BUFFER_MATCH on the
     * scan ancestor, handleAggLeafScanComplete() can't detect unmatched
     * parent rows and inject NULL aggregate rows.
     * This runs without RT_AGGREGATE too, as for the CTE_LOOKUP leaves
     * below: an outer-joined scan leaf in a CTE body feeds that CTE's
     * aggregation also when the main query does not aggregate (S-6b).
     * RT_AGG_ANCESTOR_MATCH then only makes execTRANSID_AI set the match
     * bits on the scan ancestors marked here.
     */
    for (list.first(treeNodePtr); !treeNodePtr.isNull();
         list.next(treeNodePtr)) {
      if ((treeNodePtr.p->m_bits & TreeNode::T_AGGREGATE_LEAF) &&
          !(treeNodePtr.p->m_bits & TreeNode::T_INNER_JOIN) &&
          treeNodePtr.p->isScan()) {
        jam();
        Ptr<TreeNode> scanAncestorPtr;
        Uint32 parentPtrI = treeNodePtr.p->m_parentPtrI;
        bool found = false;
        while (parentPtrI != RNIL) {
          jam();
          ndbrequire(m_treenode_pool.getPtr(scanAncestorPtr, parentPtrI));
          if (scanAncestorPtr.p->isScan()) {
            found = true;
            break;
          }
          parentPtrI = scanAncestorPtr.p->m_parentPtrI;
        }
        if (found) {
          jam();
          scanAncestorPtr.p->m_bits |=
              TreeNode::T_BUFFER_ROW | TreeNode::T_BUFFER_MAP |
              TreeNode::T_BUFFER_MATCH;
          requestPtr.p->m_bits |= Request::RT_AGG_ANCESTOR_MATCH;

          /**
           * Cap the scan ancestor's batch_size_rows so that the total
           * parent rows across all its fragments stays within
           * MaxCorrelationId.  The outer-join aggregate leaf uses
           * m_agg_range_cnt to track parent rows for the match bitmask,
           * and this counter accumulates across ALL scan ancestor
           * fragments in a single batch.
           * Only a fragment scan: the data of a CTE scan ancestor is
           * m_cteScan_data, and read as m_scanFrag_data it gave a
           * fragment count and a request pointer that are other fields.
           * A CTE scan with child nodes reads one part at a time
           * (cte_scan_partsAtOnce), at most MaxCorrelationId rows of it
           * (CteScanBatchNoBreak, setLocalBatchSizes).
           */
          if (scanAncestorPtr.p->m_info == &g_ScanFragOpInfo) {
            ScanFragReq *ancestorReq = reinterpret_cast<ScanFragReq *>(
                scanAncestorPtr.p->m_scanFrag_data.m_scanFragReq);
            const Uint32 fragCount =
                scanAncestorPtr.p->m_scanFrag_data.m_fragCount;
            if (fragCount > 1) {
              jam();
              const Uint32 maxPerFrag = MaxCorrelationId / fragCount;
              if (ancestorReq->batch_size_rows > maxPerFrag) {
                jam();
                ancestorReq->batch_size_rows = maxPerFrag;
              }
            }
          }

          /**
           * If the leaf's direct parent is a lookup (not the scan ancestor),
           * enable row buffering on the parent so handleAggLeafScanComplete
           * can iterate parent rows for per-row match tracking.
           * The scan bitmask range_no is assigned per-parent-row, so we
           * need the parent's buffered rows to correlate range_no to rows.
           */
          Ptr<TreeNode> leafParentPtr;
          ndbrequire(m_treenode_pool.getPtr(leafParentPtr,
                                            treeNodePtr.p->m_parentPtrI));
          if (!leafParentPtr.p->isScan() &&
              leafParentPtr.i != scanAncestorPtr.i) {
            jam();
            leafParentPtr.p->m_bits |=
                TreeNode::T_BUFFER_ROW | TreeNode::T_BUFFER_MAP;
          }
        }
      }
    }

    /**
     * Outer-join CTE_LOOKUP agg-leaf: buffer the DIRECT parent's rows
     * in MAP layout so execCTE_LOOKUP_REF(GROUP_NOT_FOUND) can resolve
     * the unmatched parent via getBufferedRow() using the correlation
     * echoed back in CteLookupRef, then inject a NULL row into the
     * downstream JoinAggInterpreter via sendJoinAggNullRow (Phase 5).
     * The leaf's attrParamPattern is relative to its direct parent
     * (P_ATTRINFO = a parent column, P_PARENT(n) = n levels above the
     * parent), so the NULL row must be expanded from the direct
     * parent's row, as the probe's key and linked columns were.  The
     * parent is the scan ancestor for a single outer join; in a chain
     * (scan -> outer CTE_LOOKUP -> outer CTE_LOOKUP leaf) it is the
     * intermediate, whose row-shaped outer-chain rows are otherwise
     * gone once they have driven the leaf's probe.  Expanding from the
     * scan ancestor's row instead walked P_PARENT past the root
     * (ndbassert in appendFromParent, fs_ronsql finding F15).
     * Only a leaf with a scan ancestor NULL-extends a miss (a root
     * probe feeds zero rows), hence the scan-ancestor search.
     * Regular lookup agg-leaves don't need this: they use the
     * completion-time sweep in handleAggAncestorComplete iterating
     * a COLLECTION_LIST.
     * This runs without RT_AGGREGATE too: a leaf in a CTE body feeds
     * that CTE's aggregation also when the main query does not
     * aggregate (S-6).
     */
    for (list.first(treeNodePtr); !treeNodePtr.isNull();
         list.next(treeNodePtr)) {
      if ((treeNodePtr.p->m_bits & TreeNode::T_AGGREGATE_LEAF) &&
          !(treeNodePtr.p->m_bits & TreeNode::T_INNER_JOIN) &&
          treeNodePtr.p->m_info == &g_CteLookupOpInfo) {
        jam();
        Ptr<TreeNode> scanAncestorPtr;
        Uint32 parentPtrI = treeNodePtr.p->m_parentPtrI;
        bool found = false;
        while (parentPtrI != RNIL) {
          jam();
          ndbrequire(m_treenode_pool.getPtr(scanAncestorPtr, parentPtrI));
          if (scanAncestorPtr.p->isScan()) {
            found = true;
            break;
          }
          parentPtrI = scanAncestorPtr.p->m_parentPtrI;
        }
        if (found) {
          jam();
          Ptr<TreeNode> leafParentPtr;
          ndbrequire(m_treenode_pool.getPtr(leafParentPtr,
                                            treeNodePtr.p->m_parentPtrI));
          leafParentPtr.p->m_bits |=
              TreeNode::T_BUFFER_ROW | TreeNode::T_BUFFER_MAP;
        }
      }
    }

    /**
     * RONDB-1124: the ancestors of the aggregation leaf of a CTE body are
     * T_AGGREGATE_ANCESTOR, as those of the main query's leaves are in
     * the RT_AGGREGATE branch above, which skips the leaves of CTE
     * bodies and which a request whose main query does not aggregate
     * does not run.  An outer-joined lookup between a body's root and
     * its leaf gets the NULL-extended rows of the parent rows it did not
     * match from the completion-time sweep (handleAggAncestorComplete,
     * propagateNullToAggLeaf), which runs only for T_AGGREGATE_ANCESTOR
     * nodes and reads the match bits on the nearest scan ancestor, so
     * that scan buffers its rows with match bits.  Without the mark those
     * parent rows were lost from the CTE: "s JOIN e LEFT JOIN f LEFT ON
     * f.pk = e.x" in a CTE body counted only the rows e matched
     * (testCteNdbApiOuterJoin Test 27).  The mark on an INNER ancestor
     * only makes the sweeps pass it by.  A body whose root is a scan: a
     * fragment scan, or a CTE scan of an earlier CTE, whose batches the
     * sweep takes as they come (handleAggCteScanBatchComplete).  Before
     * the CTE scan was taken, "m JOIN x LEFT JOIN e LEFT JOIN f ON f.pk =
     * e.x" in a body with the CTE scan m lost the rows e did not match
     * (Test 33).  Below a root that is a lookup no ancestor is a scan,
     * and nothing is swept.
     */
    for (list.first(treeNodePtr); !treeNodePtr.isNull();
         list.next(treeNodePtr)) {
      if ((treeNodePtr.p->m_bits & TreeNode::T_AGGREGATE_LEAF) == 0 ||
          treeNodePtr.p->m_cteId == RNIL ||
          treeNodePtr.p->m_parentPtrI == RNIL) {
        continue;
      }
      jam();
      Ptr<TreeNode> rootPtr = treeNodePtr;
      while (rootPtr.p->m_parentPtrI != RNIL) {
        ndbrequire(m_treenode_pool.getPtr(rootPtr, rootPtr.p->m_parentPtrI));
      }
      if (!rootPtr.p->isScan()) {
        jam();
        continue;
      }
      Uint32 parentPtrI = treeNodePtr.p->m_parentPtrI;
      while (parentPtrI != RNIL) {
        jam();
        Ptr<TreeNode> ancestorPtr;
        ndbrequire(m_treenode_pool.getPtr(ancestorPtr, parentPtrI));
        ancestorPtr.p->m_bits |= TreeNode::T_AGGREGATE_ANCESTOR;
        if ((ancestorPtr.p->m_bits & TreeNode::T_INNER_JOIN) == 0 &&
            ancestorPtr.p->m_parentPtrI != RNIL) {
          /* Match tracking on its nearest scan ancestor, as for an
           * outer-joined ancestor of the main query above. */
          jam();
          Uint32 scanPtrI = ancestorPtr.p->m_parentPtrI;
          while (scanPtrI != RNIL) {
            jam();
            Ptr<TreeNode> scanAncestorPtr;
            ndbrequire(m_treenode_pool.getPtr(scanAncestorPtr, scanPtrI));
            if (scanAncestorPtr.p->isScan()) {
              jam();
              scanAncestorPtr.p->m_bits |= TreeNode::T_BUFFER_ROW |
                                           TreeNode::T_BUFFER_MAP |
                                           TreeNode::T_BUFFER_MATCH;
              requestPtr.p->m_bits |= Request::RT_AGG_ANCESTOR_MATCH;
              break;
            }
            scanPtrI = scanAncestorPtr.p->m_parentPtrI;
          }
        }
        parentPtrI = ancestorPtr.p->m_parentPtrI;
      }
    }
  }
  return 0;
}

/**
 * initRowBuffers will decide row-buffering strategy, and init
 * the RowBuffers where required.
 */
Uint32 Dbspj::initRowBuffers(Ptr<Request> requestPtr) {
  /**
   * Init BUFFERS in case TreeNode need to buffer any rows/matches
   */
  Local_TreeNode_list list(m_treenode_pool, requestPtr.p->m_nodes);
  Ptr<TreeNode> treeNodePtr;
  for (list.first(treeNodePtr); !treeNodePtr.isNull(); list.next(treeNodePtr)) {
    if (treeNodePtr.p->m_info == &g_CteSubtreeOpInfo) continue;
    ndbassert(treeNodePtr.p->m_batch_size > 0);
    /**
     * Construct the local treeNode RowBuffer allocator.
     * As the RowBuffers are pr TreeNode, entire buffer area
     * may be released, instead of releasing row by row.
     */
    treeNodePtr.p->m_rowBuffer.init();

    /**
     * Construct a List or Map RowCollection for those TreeNodes
     * requiring rows to be buffered.
     */
    if (treeNodePtr.p->m_bits & TreeNode::T_BUFFER_MAP) {
      jam();
      treeNodePtr.p->m_rows.construct(RowCollection::COLLECTION_MAP,
                                      treeNodePtr.p->m_rowBuffer,
                                      MaxCorrelationId);
    } else {
      jam();
      treeNodePtr.p->m_rows.construct(RowCollection::COLLECTION_LIST,
                                      treeNodePtr.p->m_rowBuffer,
                                      MaxCorrelationId);
    }
  }

  return 0;
}  // Dbspj::initRowBuffers

/**
 * setupAncestors():
 *
 * Complete the query tree topology as given by the SPJ API:
 *
 * Fill in the m_ancestors bitMask, and set the reference to
 * our closest scanAncestor in each TreeNode. Also set
 * the 'm_coverage' of each TreeNode.
 */
void Dbspj::setupAncestors(Ptr<Request> requestPtr, Ptr<TreeNode> treeNodePtr,
                           Uint32 scanAncestorPtrI) {
  LocalArenaPool<DataBufferSegment<14>> pool(requestPtr.p->m_arena,
                                             m_dependency_map_pool);
  Local_dependency_map const childList(pool, treeNodePtr.p->m_child_nodes);
  Dependency_map::ConstDataBufferIterator it;

  treeNodePtr.p->m_scanAncestorPtrI = scanAncestorPtrI;
  if (treeNodePtr.p->isScan()) {
    scanAncestorPtrI = treeNodePtr.i;
  }

  for (childList.first(it); !it.isNull(); childList.next(it)) {
    jam();
    Ptr<TreeNode> childPtr;
    ndbrequire(m_treenode_pool.getPtr(childPtr, *it.data));

    childPtr.p->m_ancestors = treeNodePtr.p->m_ancestors;
    childPtr.p->m_ancestors.set(treeNodePtr.p->m_node_no);

    setupAncestors(requestPtr, childPtr, scanAncestorPtrI);

    treeNodePtr.p->m_coverage.bitOR(childPtr.p->m_coverage);
  }
  treeNodePtr.p->m_coverage.set(treeNodePtr.p->m_node_no);
}

/**
 * buildExecPlan()
 *
 *   Decides the order/pace in which the different TreeNodes should
 *   be executed. We basically choose between two strategies:
 *
 *   Lookup-queries returns at most a single row from each
 *   TreeNode in the SPJ-request. We believe these to impose
 *   a relatively low CPU load on the system. We try to reduce
 *   the elapsed execution time for these requests by
 *   submitting as many of the LQHKEYREQ's as possible in parallel.
 *   Thereby also taking advantage of the datanode parallelism.
 *
 *   On the other hand, scan queries has the potential for returning
 *   huge result sets. Furthermore, the root scan operation will
 *   result is SPJ sub requests being sent to all datanodes. Thus
 *   the datanode parallelism is utilized without executing
 *   the SPJ requests TreeNodes in parallel. For such queries
 *   we will execute INNER-joined TreeNodes in sequence, wherever
 *   possible taking advantage of that we can skip further operations
 *   on rows where preceding matches were not found.
 *
 *   Note that prior to introducing INNER-join handling in SPJ,
 *   all queries effectively were executed with the most parallel
 *   execution plan.
 */
Uint32 Dbspj::buildExecPlan(Ptr<Request> requestPtr) {
  Local_TreeNode_list list(m_treenode_pool, requestPtr.p->m_nodes);

  /**
   * In CTE compound queries, multiple root-level nodes exist:
   * CTE subtree containers, CTE root scans, and the main query
   * root all have parentPtrI == RNIL. Build execution plans for
   * ALL root-level nodes so each subtree gets its m_next_nodes
   * chains populated. Each root's subtree is disjoint.
   */
  /**
   * A multi-leaf aggregation is a main query with several aggregation
   * leaves (validateAggregateFlags).  The leaf of a CTE body, which
   * aggregates into the CTE, is not one of them.  Counted, it made every
   * aggregating main query that has a CTE a multi-leaf one, run by
   * planParallelExec: an INNER CTE lookup beside the path to the
   * aggregation then ran in parallel with it and removed no row.
   * `customer, CTE, orders` counted the orders of every customer, also of
   * those the CTE has no row for (RONDB-1124,
   * spj_cte_lookup_beside_chain.test).
   */
  bool multiLeafAgg = false;
  if (requestPtr.p->isScan() &&
      (requestPtr.p->m_bits & Request::RT_AGGREGATE)) {
    Uint32 leafCount = 0;
    Ptr<TreeNode> tn;
    for (list.first(tn); !tn.isNull(); list.next(tn)) {
      if ((tn.p->m_bits & TreeNode::T_AGGREGATE_LEAF) &&
          tn.p->m_cteId == RNIL)
        leafCount++;
    }
    multiLeafAgg = (leafCount > 1);
  }

  // First pass: setup ancestors for ALL root-level nodes before
  // building any execution plans. This ensures m_ancestors is fully
  // populated for all nodes — needed because planSequentialExec
  // walks the global node list and checks ancestors across subtrees.
  Ptr<TreeNode> nodePtr;
  for (list.first(nodePtr); !nodePtr.isNull();
       list.next(nodePtr)) {
    if (nodePtr.p->m_parentPtrI != RNIL) continue;
    setupAncestors(requestPtr, nodePtr, RNIL);
  }

  // Second pass: build execution plans.
  for (list.first(nodePtr); !nodePtr.isNull();
       list.next(nodePtr)) {
    if (nodePtr.p->m_parentPtrI != RNIL) continue;

    Uint32 err;
    if (requestPtr.p->isScan()) {
      err = multiLeafAgg
          ? planParallelExec(requestPtr, nodePtr)
          : planSequentialExec(requestPtr, nodePtr,
                               NullTreeNodePtr);
    } else {
      err = planParallelExec(requestPtr, nodePtr);
    }
    if (unlikely(err)) return err;
  }

  return 0;
}  // buildExecPlan()

/**
 * planParallelExec():
 *
 *  Set up the most parallelized execution plan for the query.
 *  This happens to be the same query topology as represented by the
 *  child / parent references represented in SPJ request from the API.
 *  So we could simply copy the child / ancestor dependencies as
 *  the final order of execution.
 *
 *  For such an execution plan we may execute all child-TreeNodes in
 *  parallel - Even if there are non-matching child rows which will
 *  eventually result in both the parent row, and all adjacent child rows
 *  to be eliminated from a final inner-joined result set.
 *
 *  Such a join plan is most suited for a query processing relatively few
 *  rows, where the overhead of returning rows which are later eliminated
 *  is low. The possible advantage if this query plan is a lower elapsed time
 *  for the query execution, possible at the cost of some higher CPU usage.
 */
Uint32 Dbspj::planParallelExec(Ptr<Request> requestPtr,
                               Ptr<TreeNode> treeNodePtr) {
  LocalArenaPool<DataBufferSegment<14>> pool(requestPtr.p->m_arena,
                                             m_dependency_map_pool);
  Local_dependency_map child(pool, treeNodePtr.p->m_child_nodes);
  Local_dependency_map execList(pool, treeNodePtr.p->m_next_nodes);
  Dependency_map::ConstDataBufferIterator it;

  DEB_CTE(("(%u) planParallelExec: node=%u childCount=%u",
           instance(), treeNodePtr.p->m_node_no, child.getSize()));

  treeNodePtr.p->m_predecessors = treeNodePtr.p->m_ancestors;
  treeNodePtr.p->m_dependencies = treeNodePtr.p->m_ancestors;

  for (child.first(it); !it.isNull(); child.next(it)) {
    Ptr<TreeNode> childPtr;
    ndbrequire(m_treenode_pool.getPtr(childPtr, *it.data));
    if (ERROR_INSERTED(17540)) {  // See ERROR_codes.txt
      jam();
      errorInsertFired(childPtr, "OutOfQueryMemory appending to the plan");
      return DbspjErr::OutOfQueryMemory;
    }
    if (unlikely(!execList.append(&childPtr.i, 1))) {
      jam();
      return DbspjErr::OutOfQueryMemory;
    }

    const Uint32 err = planParallelExec(requestPtr, childPtr);
    if (unlikely(err)) return err;

    treeNodePtr.p->m_coverage.bitOR(childPtr.p->m_coverage);
  }

  return 0;
}  // Dbspj::planParallelExec

/**
 * planSequentialExec()
 *
 *   Build an execution plan where INNER-joined TreeNodes are executed in
 *   sequence, such that further evaluation of non-matching rows could be
 *   skipped as early as possible.
 *
 *  Steps:
 *
 * 1)
 *  Each 'branch' has the property that it starts with either a scan-TreeNode,
 *  or an outer joined TreeNode. Any INNER-joined lookup-nodes having
 *  this TreeNode as a (grand-)parent, is also a member of the branch.
 *
 *  Such a 'branch' of INNER-joined lookups has the property that an EQ-match
 *  has to be found from all its TreeNodes in order for any of the related
 *  rows to be part of the joined result set. Thus, during execution we can
 *  skip any further child lookups as soon as a non-match is found. This is
 *  represented in the execution plan by appending the INNER-joined lookups
 *  in a sequence.
 *
 *  Note that we are 'greedy' in appending these INNER-joined lookups,
 *  such that a lookup-TreeNode may effectively be executed prior to a
 *  scan-TreeNode, even if the scan is located before the lookup in the
 *  'm_nodes' list produced by the SPJ-API. This is intentional as a
 *  potential non-matching lookup row would eliminate the need for
 *  executing the much more expensive (index-)scan operation.
 *
 * 2)
 *  Recursively append a *single* INNER-joined scan-*branch* after the
 *  end of the branch from 1). As it is called recursively, the scan
 *  branch will append further lookup-nodes which depended on this scan-node,
 *  and finally append any remaining INNER-joined scan branches.
 *
 *  Note1 that due to old legacy in the SPJ-API protocol, all scan nodes
 *  has to be executed in order relative to each other. (Explains the 'single'
 *  mentioned above)
 *
 *  Note2: After the two steps above has completed, including the recursive call
 *  handling the INNER-joined scan, all INNER-joined TreeNodes to be joined with
 *  this 'branch' have been added to the exec plan.
 *
 *  Note3: Below we use the term 'non-INNER-joined', instead of 'OUTER-joined'.
 *  This is due to SPJ-API protocol compatibility, where we previously didn't
 *  tag the TreeNodes as being INNER-joined or not. Thus when receiving a SPJ
 *  request from an API client, we can't tell for sure whether the TreeNode
 *  is outer joined, or if the (old) client simply didn't specify INNER-joins.
 *  Thus all we know is that nodes are 'non-INNER-joined'.
 *
 *  Also note that for any request from such an old API client, there will
 *  not be appended any 'sequential' TreeNodes to the exec plan in 1) and 2)
 *  above. Only steps 3) and 4) below will effectively be used, which will
 *  (intentionally) result in a parallelized query plan, identical to what
 *  it used to be prior to introducing these INNER-join optimizations.
 *
 * 3)
 *  Recursively append all non-INNER-joined branches to be executed in
 *  *parallel* with each other - after the sequence of INNER-joins. (from 1+2)
 */
Uint32 Dbspj::planSequentialExec(Ptr<Request> requestPtr,
                                 const Ptr<TreeNode> branchPtr,
                                 Ptr<TreeNode> prevExecPtr,
                                 TreeNodeBitMask outerJoins) {
  DEBUG("planSequentialExec, start branch at treeNode no: "
        << branchPtr.p->m_node_no);

  // Append head of branch to be executed after 'prevExecPtr'
  {
    LocalArenaPool<DataBufferSegment<14>> pool2(requestPtr.p->m_arena,
                                                m_dependency_map_pool);
    Local_dependency_map const clist(pool2, branchPtr.p->m_child_nodes);
    DEB_CTE(("(%u) planSequentialExec: branch node=%u childCount=%u "
             "isInner=%d isLookup=%d",
             instance(), branchPtr.p->m_node_no, clist.getSize(),
             (int)((branchPtr.p->m_bits & TreeNode::T_INNER_JOIN) != 0),
             (int)branchPtr.p->isLookup()));
  }
  const Uint32 err = appendTreeNode(requestPtr, branchPtr, prevExecPtr);
  if (unlikely(err)) return err;

  Local_TreeNode_list list(m_treenode_pool, requestPtr.p->m_nodes);
  TreeNodeBitMask predecessors(branchPtr.p->m_predecessors);
  predecessors.set(branchPtr.p->m_node_no);

  // In case we enter a new outer-joined-nest, add it to our recursed context
  if ((branchPtr.p->m_bits & TreeNode::T_INNER_JOIN) == 0)
    outerJoins.set(branchPtr.p->m_node_no);

  /**
   * 1) Append all INNER-joined lookups to the 'plan' to be executed in
   * sequence. Maintain the set of 'predecessor' TreeNodes which are already
   * executed. Don't append TreeNodes where its ancestors are not part of the
   * 'plan'
   */
  Ptr<TreeNode> treeNodePtr(branchPtr);
  prevExecPtr = treeNodePtr;
  while (list.next(treeNodePtr)) {
    // Stop at another root-level node — it starts a different subtree
    // whose nodes (including children/leaves) are planned separately.
    if (treeNodePtr.p->m_parentPtrI == RNIL) break;
    DEB_CTE(("(%u) planSeq step1: check node=%u predClear=%d "
             "ancestorsContained=%d isInner=%d isLookup=%d",
             instance(), treeNodePtr.p->m_node_no,
             (int)treeNodePtr.p->m_predecessors.isclear(),
             (int)predecessors.contains(treeNodePtr.p->m_ancestors),
             (int)((treeNodePtr.p->m_bits & TreeNode::T_INNER_JOIN) != 0),
             (int)treeNodePtr.p->isLookup()));
    if (treeNodePtr.p->m_predecessors.isclear() &&
        predecessors.contains(treeNodePtr.p->m_ancestors) &&
        treeNodePtr.p->m_bits & TreeNode::T_INNER_JOIN &&
        treeNodePtr.p->isLookup()) {
      DEBUG("planSequentialExec, append INNER-join lookup treeNode: "
            << treeNodePtr.p->m_node_no
            << ", to branch at: " << branchPtr.p->m_node_no
            << ", as 'descendant' of node: " << prevExecPtr.p->m_node_no);

      // Add INNER-joined lookup treeNode to the join plan:
      const Uint32 err = appendTreeNode(requestPtr, treeNodePtr, prevExecPtr);
      if (unlikely(err)) return err;

      predecessors.set(treeNodePtr.p->m_node_no);
      prevExecPtr = treeNodePtr;
    }
  }  // for 'all request TreeNodes', starting from branchPtr

  /**
   * 2) After this INNER-joined lookup sequence:
   * Recursively append a *single* INNER-joined scan-branch, if found.
   *
   * Note that this branch, including any non-INNER joined branches below,
   * are planned to be executed in *parallel* after the 'prevExecPtr',
   * which is the end of the sequence of INNER-lookups.
   */
  treeNodePtr = branchPtr;  // Start over
  while (list.next(treeNodePtr)) {
    if (treeNodePtr.p->m_parentPtrI == RNIL) break;
    /**
     * Scan has to be executed in same order as found in the
     * list of TreeNodes. (Legacy of the original SPJ-API result protocol)
     */
    if (treeNodePtr.p->m_predecessors.isclear() &&
        predecessors.contains(treeNodePtr.p->m_ancestors) &&
        treeNodePtr.p->m_bits & TreeNode::T_INNER_JOIN) {
      DEBUG("planSequentialExec, append INNER-joined scan-branch at: "
            << treeNodePtr.p->m_node_no);

      ndbassert(treeNodePtr.p->isScan());
      const Uint32 err =
          planSequentialExec(requestPtr, treeNodePtr, prevExecPtr, outerJoins);
      if (unlikely(err)) return err;
      break;
    }
  }  // for 'all request TreeNodes', starting from branchPtr

  /**
   * Note: All INNER-Joins within current 'branch' will now have been handled,
   * either directly within this method at 1), or by recursively calling it in
   * 2).
   *
   * 3) Append the OUTER-joined branches to be executed after any INNER-joined
   * tables, taking advantage of that any non-matches in the INNER-joins may
   * eliminate the need for executing the entire OUTER-branch as well.
   *
   * Note: '->m_ancestors.contains(outerJoins)'
   * We need to take care to *not* add nodes which are not inside the
   * outer joined nests we have recursed into. We need to pop back to the
   * correct join-nest context before these can be added.
   */
  treeNodePtr = branchPtr;  // Start over
  while (list.next(treeNodePtr)) {
    if (treeNodePtr.p->m_parentPtrI == RNIL) break;
    if (treeNodePtr.p->m_predecessors.isclear() &&
        predecessors.contains(treeNodePtr.p->m_ancestors) &&
        treeNodePtr.p->m_ancestors.contains(outerJoins)) {
      DEBUG("planSequentialExec, append non-INNER-joined branch at: "
            << treeNodePtr.p->m_node_no
            << ", to branch at: " << branchPtr.p->m_node_no
            << ", as 'descendant' of node: " << prevExecPtr.p->m_node_no);

      // A non-INNER joined TreeNode
      ndbassert((treeNodePtr.p->m_bits & TreeNode::T_INNER_JOIN) == 0);
      const Uint32 err =
          planSequentialExec(requestPtr, treeNodePtr, prevExecPtr, outerJoins);
      if (unlikely(err)) return err;
    }
  }  // for 'all request TreeNodes', starting from branchPtr

  return 0;
}  // ::planSequentialExec

/**
 * appendTreeNode()
 *
 *  Appends 'treeNodePtr' to the execution plan after 'prevExecPtr'.
 *
 *  Fills in the 'predecessors' and 'dependencies' bitmask.
 *
 *  Sets of extra 'scheduling policy' described by 'm_resumeEvents',
 *  and BUFFERing of rows and/or their match bitmask
 *  as required by the chosen scheduling.
 */
Uint32 Dbspj::appendTreeNode(Ptr<Request> requestPtr, Ptr<TreeNode> treeNodePtr,
                             Ptr<TreeNode> prevExecPtr) {
  if (prevExecPtr.isNull()) {
    // Is root, assert that no further action would have been required below.
    ndbassert(treeNodePtr.p->m_parentPtrI == RNIL);
    ndbassert(treeNodePtr.p->m_scanAncestorPtrI == RNIL);
    return 0;
  }

  DEBUG("appendTreeNode, append treeNode: " << treeNodePtr.p->m_node_no
                                            << ", as 'descendant' of node: "
                                            << prevExecPtr.p->m_node_no);
  {
    LocalArenaPool<DataBufferSegment<14>> pool(requestPtr.p->m_arena,
                                               m_dependency_map_pool);

    // Add treeNode to the execution plan:
    Local_dependency_map execList(pool, prevExecPtr.p->m_next_nodes);
    if (ERROR_INSERTED(17540)) {  // See ERROR_codes.txt
      jam();
      errorInsertFired(treeNodePtr, "OutOfQueryMemory appending to the plan");
      return DbspjErr::OutOfQueryMemory;
    }
    if (unlikely(!execList.append(&treeNodePtr.i, 1))) {
      jam();
      return DbspjErr::OutOfQueryMemory;
    }
  }

  treeNodePtr.p->m_predecessors.bitOR(prevExecPtr.p->m_predecessors);
  treeNodePtr.p->m_predecessors.set(prevExecPtr.p->m_node_no);

  treeNodePtr.p->m_dependencies = prevExecPtr.p->m_dependencies;
  treeNodePtr.p->m_dependencies.set(prevExecPtr.p->m_node_no);

  ndbassert(
      treeNodePtr.p->m_predecessors.contains(treeNodePtr.p->m_dependencies));
  ndbassert(treeNodePtr.p->m_dependencies.contains(treeNodePtr.p->m_ancestors));

  /**
   * Below we set up any special scheduling policy.
   *
   * If nothing is set, completion of a request will submit new request(s) for
   * all 'm_next_nodes' in *parallel*. The result rows returned from the request
   * will be used directly as the 'parentRow' to produce the new request(s).
   *
   * So anything set up below is an exception to this basic rule!
   */

  /**
   * Job-buffer congestion control:
   *
   * A large number of rows may be returned in each scanBatch, each of them
   * resulting in a LQHKEYREQ being sent to any lookup child-TreeNodes.
   * The congestion control aims to limit the number of such LQHKEYREQs
   * to be 'outstanding'. Thus, all scan-TreeNodes having lookup children
   * should have T_CHK_CONGESTION set in order to activate the congestion
   * control. As T_CHK_CONGESTION may storeRow() on the scan-TreeNode,
   * later being looked up from its correlation-id, T_BUFFER_MAP is also
   * needed for such buffered rows.
   */
  if (treeNodePtr.p->isLookup() && prevExecPtr.p->isScan()) {
    prevExecPtr.p->m_bits |= TreeNode::T_CHK_CONGESTION;
    prevExecPtr.p->m_bits |= TreeNode::T_BUFFER_MAP;
  }

  /**    Example:
   *
   *       scan1
   *       /   \      ====INNER-join executed as===>  scan1 -> scan2 -> op3
   *    scan2  op3(scan or lookup)
   *
   * Considering case above, both scan2 and op3 has scan1 as its scanAncestor.
   * In an INNER-joined execution plan, we will take advantage of that
   * a match between scan1 join scan2 rows are required, else 'join op3' could
   * be skipped. Thus, even if scan1 is the scan-ancestor of op3, we will
   * execute scan2 in between these.
   *
   * Note that the result from scan2 may have multiple TRANSID_AI results
   * returned for each row from scan1. Thus we can't directly use the returned
   * scan2 rows to trigger production of the op3 requests. (Due to cardinality
   * mismatch). The op3 requests has to be produced based on scan1 results!
   *
   * We set up the scheduling policy below to solve this:
   * - TN_EXEC_WAIT is set on 'op3', which will prevent TRANSID_AI
   *     results from scan2 from submiting operations to op3.
   * - TN_RESUME_NODE is set on 'op3' which will result in
   *     ::resumeBufferedNode() being called when all TreeNodes
   *     which we depends in has completed their batches.
   *     (Also implies that the parent of any to-be-resumed-nodes
   *      need to BUFFER_ROW).
   *
   * ::resumeBufferedNode() will iterate all its buffered parent results.
   * For each row we will check if the required INNER-join matches from
   * the TreeNodes it has INNER-join dependencies on. Non-matching parent
   * rows are skipped from further requests.
   *
   * We maintain the found matches in the m_match-bitmask in the
   * BUFFER structure of each TreeNode scanAncestor. Below we set
   * the T_BUFFER_MATCH on the scanAncestor, and all scans in between
   * in order to having the match-bitmap being set up.
   */
  if (treeNodePtr.p->m_scanAncestorPtrI != RNIL) {
    Ptr<TreeNode> scanAncestorPtr;
    ndbrequire(m_treenode_pool.getPtr(scanAncestorPtr,
                                      treeNodePtr.p->m_scanAncestorPtrI));
    Ptr<TreeNode> ancestorPtr(scanAncestorPtr);

    // Note that scans are always added to exec plan such that their
    // relative order is kept.

    Local_TreeNode_list list(m_treenode_pool, requestPtr.p->m_nodes);
    while (list.next(ancestorPtr) && ancestorPtr.i != treeNodePtr.i) {
      if (ancestorPtr.p->isScan() &&
          treeNodePtr.p->m_dependencies.get(ancestorPtr.p->m_node_no)) {
        /**
         * 'ancestorPtr' is a scan executed in between this scan and its
         * scanAncestor. It is not among the ancestors of the TreeNode to be
         * executed
         */

        // Need 'resume-node' scheduling in preparation for 'next' scan-branch:
        treeNodePtr.p->m_resumeEvents |=
            TreeNode::TN_EXEC_WAIT | TreeNode::TN_RESUME_NODE;

        scanAncestorPtr.p->m_bits |=
            TreeNode::T_BUFFER_MAP | TreeNode::T_BUFFER_MATCH;

        /**
         * BUFFER_MATCH all scan ancestors of this treeNode which we
         * depends on (May exclude some outer-joined scan branches.)
         */
        if (!ancestorPtr.p->isLeaf()) {
          ancestorPtr.p->m_bits |=
              TreeNode::T_BUFFER_MAP | TreeNode::T_BUFFER_MATCH;
        }
      }
    }

    const bool pruned = treeNodePtr.p->m_bits &
                        (TreeNode::T_PRUNE_PATTERN | TreeNode::T_CONST_PRUNE);
    const bool leafAndFirstMatch =
        treeNodePtr.p->isLeaf() &&
        (treeNodePtr.p->m_bits & TreeNode::T_FIRST_MATCH);
    /**
     * Not this way for an aggregation leaf (RONDB-1167, the existence
     * join): removeMatchedKeys() finds the parent row of a range by the
     * row id in the range header and reads its match bit there.  The rows
     * of an aggregation leaf stay in DBLQH, so no match bit is ever set,
     * and an outer-joined aggregation leaf numbers its ranges 0, 1, 2, ...
     * (scanFrag_parent_row), which are not row ids of the scan ancestor.
     * Each fragment ends a range at its first row, and the existence leaf
     * reduces its keys from DBLQH's match bitmask instead (below).
     */
    const bool aggregateLeaf =
        (treeNodePtr.p->m_bits & TreeNode::T_AGGREGATE_LEAF) != 0;
    if (leafAndFirstMatch && !pruned && aggregateLeaf &&
        (treeNodePtr.p->m_bits & TreeNode::T_ANTI_JOIN) &&
        treeNodePtr.p->m_info == &g_ScanFragOpInfo &&
        treeNodePtr.p->m_scanFrag_data.m_dfmAsked) {
      /**
       * Dynamic first match (dynamic_first_match_plan.md, D1): the leaf of
       * an existence join whose keys go to every fragment takes the keys
       * matched in an earlier round out of the later rounds, as below,
       * but reads the matches from the bitmask merged from the
       * SCAN_FRAGCONFs that closed the earlier fragments
       * (m_agg_match_bitmask), at the range number of each range header.
       * No parent row is read, so the scan ancestor buffers nothing for
       * it. scanFrag_send() starts each batch on one fragment, so that
       * there is a later round. Only when the query asked for it on this
       * scan (NdbQueryOptions::setDynamicFirstMatch, RonSQL's
       * DYN_FIRST_MATCH and RDRS's RonSQL.DynamicFirstMatch).
       */
      jam();
      treeNodePtr.p->m_bits |= TreeNode::T_REDUCE_KEYS;
    } else if (leafAndFirstMatch && !pruned && !aggregateLeaf) {
      /**
       * firstMatch execution 'REDUCE_KEYS' to remove already found matches.
       * Only relevant if not 'pruned', else there are different keys sent
       * to each node.
       *
       * Ancestor of the firstMatched scan-node need to keep track of which
       * range-keys it found matches for, and how that row MAP'ed to its
       * ancestors.
       */
      treeNodePtr.p->m_bits |= TreeNode::T_REDUCE_KEYS;
      scanAncestorPtr.p->m_bits |=
          TreeNode::T_BUFFER_MAP | TreeNode::T_BUFFER_MATCH;
    }

  }

  /**
   * Only the result rows from the 'prevExec' is directly available when
   * operations for this TreeNode is scheduled. If that is not the parent
   * of this TreeNode, we have to BUFFER the parent rows such that
   * they can be looked up by the correlationId when needed. NOTE, that
   * all Lookup result rows having the same scanAncestor, will also
   * share the same correlationId as their scanAncestor. Such that the
   * correlationId from a prevExec result row, may be used to
   * BUFFER_MAP-locate the related parent rows.
   *
   * Also take care of buffering parent rows for enqueued ops and
   * to-be-resumed nodes, as described above.
   */
  if (treeNodePtr.p->m_parentPtrI != prevExecPtr.i ||
      (treeNodePtr.p->m_resumeEvents & TreeNode::TN_RESUME_NODE)) {
    /**
     * As execution of this tree branch is not initiated by
     * its own parent, we need to buffer the parent rows
     * such that they can be located when needed.
     */
    Ptr<TreeNode> parentPtr;
    ndbrequire(m_treenode_pool.getPtr(parentPtr, treeNodePtr.p->m_parentPtrI));
    parentPtr.p->m_bits |= TreeNode::T_BUFFER_MAP | TreeNode::T_BUFFER_ROW;
  }

  return 0;
}

void Dbspj::dumpExecPlan(Ptr<Request> requestPtr, Ptr<TreeNode> treeNodePtr) {
  LocalArenaPool<DataBufferSegment<14>> pool(requestPtr.p->m_arena,
                                             m_dependency_map_pool);
  const Local_dependency_map nextExec(pool, treeNodePtr.p->m_next_nodes);
  Dependency_map::ConstDataBufferIterator it;

  DEBUG("TreeNode no: "
        << treeNodePtr.p->m_node_no
        << ", coverage are: " << treeNodePtr.p->m_coverage.rep.data[0]
        << ", ancestors are: " << treeNodePtr.p->m_ancestors.rep.data[0]
        << ", predecessors are: " << treeNodePtr.p->m_predecessors.rep.data[0]
        << ", depending on: " << treeNodePtr.p->m_dependencies.rep.data[0]);

  if (treeNodePtr.p->isLookup()) {
    DEBUG("  'Lookup'-node");
  } else if (treeNodePtr.p->isScan()) {
    DEBUG("  '(Index-)Scan'-node");
  }

  if (treeNodePtr.p->m_parentPtrI != RNIL) {
    if (treeNodePtr.p->m_bits & TreeNode::T_INNER_JOIN) {
      DEBUG("  INNER_JOIN");
    } else if (treeNodePtr.p->m_parentPtrI != RNIL) {
      DEBUG("  OUTER_JOIN");
    }
    if (treeNodePtr.p->m_bits & TreeNode::T_FIRST_MATCH) {
      DEBUG("  FIRST_MATCH");
    }
  }

  if (treeNodePtr.p->m_resumeEvents & TreeNode::TN_EXEC_WAIT) {
    DEBUG("  has EXEC_WAIT");
  }
  if (treeNodePtr.p->m_resumeEvents & TreeNode::TN_RESUME_NODE) {
    DEBUG("  has RESUME_NODE");
  }

  static const Uint32 BufferAll =
      (TreeNode::T_BUFFER_ROW | TreeNode::T_BUFFER_MATCH);
  if ((treeNodePtr.p->m_bits & BufferAll) == BufferAll) {
    DEBUG("  BUFFER 'ROWS'+'MATCH'");
  } else if (treeNodePtr.p->m_bits & TreeNode::T_BUFFER_ROW) {
    DEBUG("  BUFFER 'ROWS'");
  } else if (treeNodePtr.p->m_bits & TreeNode::T_BUFFER_MATCH) {
    DEBUG("  BUFFER 'MATCH'");
  }
  if (treeNodePtr.p->m_bits & TreeNode::T_CHK_CONGESTION) {
    DEBUG("  BUFFER 'ROWS' If 'congested'");
  }

  for (nextExec.first(it); !it.isNull(); nextExec.next(it)) {
    Ptr<TreeNode> nextPtr;
    ndbrequire(m_treenode_pool.getPtr(nextPtr, *it.data));
    DEBUG("  TreeNode no: " << treeNodePtr.p->m_node_no
                            << ", has nextExec: " << nextPtr.p->m_node_no);
  }

  for (nextExec.first(it); !it.isNull(); nextExec.next(it)) {
    Ptr<TreeNode> nextPtr;
    ndbrequire(m_treenode_pool.getPtr(nextPtr, *it.data));
    dumpExecPlan(requestPtr, nextPtr);
  }
}

Uint32 Dbspj::createNode(Build_context &ctx, Ptr<Request> requestPtr,
                         Ptr<TreeNode> &treeNodePtr) {
  /**
   * In the future, we can have different TreeNode-allocation strategies
   *   that can be setup using the Build_context
   *
   */
  if (ERROR_INSERTED_CLEAR(17005)) {
    g_eventLogger->info(
        "Injecting OutOfOperations error 17005 at line %d file %s", __LINE__,
        __FILE__);
    jam();
    return DbspjErr::OutOfOperations;
  }
  if (m_treenode_pool.seize(requestPtr.p->m_arena, treeNodePtr)) {
    DEBUG("createNode - seize -> ptrI: " << treeNodePtr.i);
    new (treeNodePtr.p) TreeNode(requestPtr.i);
    ctx.m_node_list[ctx.m_cnt] = treeNodePtr;
    Local_TreeNode_list list(m_treenode_pool, requestPtr.p->m_nodes);
    list.addLast(treeNodePtr);
    treeNodePtr.p->m_node_no = ctx.m_cnt;
    insertGuardedPtr(requestPtr, treeNodePtr);
    return 0;
  }
  return DbspjErr::OutOfOperations;
}

/**
 * Depending on query type, a 'prepare' phase might be required
 * before starting the real data retrieval from the query.
 *
 * All ::exec<FOO> methods handling replies related to the query
 * prepare phase, should call ::checkPrepareComplete() before
 * they return.
 */
void Dbspj::prepare(Signal *signal, Ptr<Request> requestPtr) {
  Uint32 err = 0;
  if (requestPtr.p->m_bits & Request::RT_NEED_PREPARE) {
    jam();
    requestPtr.p->m_outstanding = 0;
    requestPtr.p->m_state = Request::RS_PREPARING;

    Ptr<TreeNode> nodePtr;
    Local_TreeNode_list list(m_treenode_pool, requestPtr.p->m_nodes);
    for (list.first(nodePtr); !nodePtr.isNull(); list.next(nodePtr)) {
      jam();
      /* No skip needed — all nodes are prepared in the
       * initial prepare pass. CTE and main query nodes all
       * get their DIH fragment resolution done up front. */
      /**
       * Verify existence of all involved tables.
       * CTE nodes (subtree, lookup, scan) have m_tableOrIndexId=0
       * since they don't reference real NDB tables — skip them.
       */
      if (nodePtr.p->m_tableOrIndexId != 0) {
        err = checkTableError(nodePtr);
        if (unlikely(err)) {
          jam();
          break;
        }
      }
      if (nodePtr.p->m_bits & TreeNode::T_NEED_PREPARE) {
        jam();
        ndbassert(nodePtr.p->m_info != NULL);
        ndbassert(nodePtr.p->m_info->m_prepare != NULL);
        (this->*(nodePtr.p->m_info->m_prepare))(signal, requestPtr, nodePtr);
      }
    }

    /**
     * preferably RT_NEED_PREPARE should only be set if blocking
     * calls are used, in which case m_outstanding should have been increased
     */
    ndbassert(err || requestPtr.p->m_outstanding);
  }
  if (unlikely(err)) {
    jam();
    abort(signal, requestPtr, err);
    return;
  }
}

/**
 * Check if all outstanding 'prepare' work has completed.
 * After prepare completion, start the query itself.
 *
 * A prepare completion could also complete the entire request.
 * Thus, checkBatchComplete() is also checked as part of
 * prepare completion.
 */
void Dbspj::checkPrepareComplete(Signal *signal, Ptr<Request> requestPtr) {
  if (requestPtr.p->m_outstanding > 0) {
    return;
  }

  do  // To simplify error/exit handling, no real loop
  {
    jam();
    if (unlikely((requestPtr.p->m_state & Request::RS_ABORTING) != 0)) {
      jam();
      break;
    }

    Ptr<TreeNode> nodePtr;
    {
      Local_TreeNode_list list(m_treenode_pool, requestPtr.p->m_nodes);
      ndbrequire(list.first(nodePtr));
    }
    Uint32 err = 0;
    if (nodePtr.p->m_tableOrIndexId != 0) {
      err = checkTableError(nodePtr);
    }
    if (unlikely(err != 0)) {
      jam();
      abort(signal, requestPtr, err);
      break;
    }

    requestPtr.p->m_state = Request::RS_RUNNING;

    if (requestPtr.p->m_numCtes > 0 &&
        requestPtr.p->m_ctesReady < requestPtr.p->m_numCtes) {
      jam();
      /**
       * Compound CTE query: start CTE materialization scans for Phase 0.
       * Only enter this path when CTEs have NOT yet completed
       * (m_ctesReady < m_numCtes). After CTE_START_MAIN_REQ, all CTEs
       * are READY and we fall through to the normal root start path.
       */
      requestPtr.p->m_bits |= Request::RT_CTE_PHASE;
      DEB_CTE(("(%u) checkPrepareComplete: CTE DAG start, "
               "numCtes=%u",
               instance(), requestPtr.p->m_numCtes));

      // DAG scheduler: start every dependency-free CTE root (no
      // parent).  Dependent CTEs start from the per-CTE READY
      // broadcast (execCTE_PHASE_START_REQ) once their full depMask
      // is satisfied.  Child nodes (lookups) are started by
      // parent_row() when the root scan produces rows.
      //
      // RONDB-1124: the CTEs that start are all marked before the first
      // of them starts. The scans of a CTE body divide the request's
      // share of the parallel scans over the bodies it runs
      // (cteBodyParallelScansShare), and the first body started must
      // count the others too.
      Local_TreeNode_list list(m_treenode_pool, requestPtr.p->m_nodes);
      Ptr<TreeNode> treeNodePtr;
      Uint64 startMask = 0;
      for (list.first(treeNodePtr); !treeNodePtr.isNull();
           list.next(treeNodePtr)) {
        if (!(treeNodePtr.p->m_bits & TreeNode::T_CTE_SCAN)) continue;
        if (treeNodePtr.p->m_parentPtrI != RNIL) {
          DEB_CTE(("(%u) checkPrepareComplete: skip "
                   "child node %u (has parent)",
                   instance(), treeNodePtr.p->m_node_no));
          continue;
        }
        jam();
        // Find this node's CTE context and check its dependency mask
        for (Uint32 i = 0; i < requestPtr.p->m_numCtes; i++) {
          CteContext &cctx = requestPtr.p->m_cteContexts[i];
          if (cctx.m_cteId == treeNodePtr.p->m_cteId &&
              cctx.m_depMask == 0 &&
              cctx.m_state == CteContext::CTE_NOT_STARTED) {
            ndbrequire(cctx.m_cteId < 64);
            cctx.m_state = CteContext::CTE_MATERIALIZING;
            startMask |= (Uint64(1) << cctx.m_cteId);
            break;
          }
        }
      }
      for (list.first(treeNodePtr); !treeNodePtr.isNull();
           list.next(treeNodePtr)) {
        if (!(treeNodePtr.p->m_bits & TreeNode::T_CTE_SCAN)) continue;
        if (treeNodePtr.p->m_parentPtrI != RNIL) continue;
        const Uint32 startCteId = treeNodePtr.p->m_cteId;
        if (startCteId >= 64 ||
            (startMask & (Uint64(1) << startCteId)) == 0) {
          continue;
        }
        jam();
        /* One root for each CTE, as the search above found it */
        startMask &= ~(Uint64(1) << startCteId);
        DEB_CTE(("(%u) checkPrepareComplete: "
                 "START CTE root node %u "
                 "(cteId=%u, no deps)",
                 instance(),
                 treeNodePtr.p->m_node_no,
                 treeNodePtr.p->m_cteId));
        ndbrequire(treeNodePtr.p->m_info != 0 &&
                   treeNodePtr.p->m_info->m_start != 0);
        (this->*(treeNodePtr.p->m_info->m_start))(
            signal, requestPtr, treeNodePtr);
      }
    } else {
      jam();
      /* For CTE compound queries after CTE_START_MAIN_REQ, find
       * the main query root (first non-CTE node). For normal
       * queries, nodePtr is already the root (node 0). */
      if (requestPtr.p->m_numCtes > 0) {
        Local_TreeNode_list list(m_treenode_pool,
                                requestPtr.p->m_nodes);
        for (list.first(nodePtr); !nodePtr.isNull();
             list.next(nodePtr)) {
          if (!(nodePtr.p->m_bits & TreeNode::T_CTE_SCAN) &&
              nodePtr.p->m_info != &g_CteSubtreeOpInfo) {
            break;
          }
        }
        ndbrequire(!nodePtr.isNull());
      }
      ndbrequire(nodePtr.p->m_info != 0 && nodePtr.p->m_info->m_start != 0);
      (this->*(nodePtr.p->m_info->m_start))(signal, requestPtr, nodePtr);
    }
  } while (0);

  // Possibly completed (or failed) entire request.
  checkBatchComplete(signal, requestPtr);
}

/**
 * Check if all outstanding work for 'Request' has completed.
 *
 * All ::exec<FOO> methods handling replies related to query
 * execution, *must* call ::checkBatchComplete() before returning.
 */
void Dbspj::checkBatchComplete(Signal *signal, Ptr<Request> requestPtr) {
  DEB_CTE_PHASE_VERBOSE(
      ("(%u) checkBatchComplete: outstanding=%u cnt_active=%u "
       "CTE_PHASE=%d state=0x%x completed=0x%x active=0x%x suspended=0x%x",
       instance(), requestPtr.p->m_outstanding, requestPtr.p->m_cnt_active,
       !!(requestPtr.p->m_bits & Request::RT_CTE_PHASE),
       requestPtr.p->m_state,
       requestPtr.p->m_completed_tree_nodes.rep.data[0],
       requestPtr.p->m_active_tree_nodes.rep.data[0],
       requestPtr.p->m_suspended_tree_nodes.rep.data[0]));
  /* Unconditional counter trace: logged on EVERY reply handler's tail, so a
   * hang shows exactly which value m_outstanding sticks at (and which handler
   * stopped decrementing it).  The DEB_CTE below only fires once outstanding
   * already reached 0, which is useless when it never does. */
  DEB_CTE(("(%u) checkBatchComplete: outstanding=%u cnt_active=%u "
           "CTE_PHASE=%d state=0x%x completed=0x%x active=0x%x suspended=0x%x",
           instance(),
           requestPtr.p->m_outstanding,
           requestPtr.p->m_cnt_active,
           !!(requestPtr.p->m_bits & Request::RT_CTE_PHASE),
           requestPtr.p->m_state,
           requestPtr.p->m_completed_tree_nodes.rep.data[0],
           requestPtr.p->m_active_tree_nodes.rep.data[0],
           requestPtr.p->m_suspended_tree_nodes.rep.data[0]));
  if (unlikely(requestPtr.p->m_outstanding == 0)) {
    jam();
    DEB_CTE(("(%u) checkBatchComplete: outstanding=0, "
             "cnt_active=%u CTE_PHASE=%d completed_nodes=0x%x",
             instance(),
             requestPtr.p->m_cnt_active,
             !!(requestPtr.p->m_bits & Request::RT_CTE_PHASE),
             requestPtr.p->m_completed_tree_nodes.rep.data[0]));
    batchComplete(signal, requestPtr);
  }
}

/**
 * Request has completed all outstanding work.
 * Signal API about completion status and cleanup
 * resources if appropriate.
 *
 * NOTE: A Request might ::batchComplete() twice if
 * a completion phase is required. It will then be called
 * the last time from ::complete()
 */
void Dbspj::batchComplete(Signal *signal, Ptr<Request> requestPtr) {
  ndbrequire(requestPtr.p->m_outstanding ==
             0);  // "definition" of batchComplete

  /**
   * RONDB-1124: the outer-joined lookups below the CTE scans of an
   * aggregation are swept before the rows of the batch go
   * (handleAggCteScanBatchComplete), here also before a CTE body reports
   * that it is done.  When NULL rows went out, the request waits for
   * them: checkBatchComplete comes back here once they have answered,
   * and the sweep then sends nothing more.
   */
  if ((requestPtr.p->m_bits & Request::RT_AGG_ANCESTOR_MATCH) != 0 &&
      (requestPtr.p->m_state & Request::RS_ABORTING) == 0) {
    jam();
    const Uint32 err = handleAggCteScanBatchComplete(signal, requestPtr);
    if (unlikely(err != 0)) {
      jam();
      abort(signal, requestPtr, err);
    }
    if (requestPtr.p->m_outstanding != 0) {
      jam();
      return;
    }
  }

  /**
   * CTE phase: current phase's CTE scans completed on this DBSPJ instance.
   * Report to DBTC and wait for CTE_PHASE_START_REQ or CTE_START_MAIN_REQ.
   * Aborting requests must reach normal completion below so they
   * reply to TC and release their workers instead of waiting for READY.
   */
  if ((requestPtr.p->m_bits & Request::RT_CTE_PHASE) != 0 &&
      (requestPtr.p->m_state & Request::RS_ABORTING) == 0) {
    jam();
    /**
     * DAG scheduler (cte_dag_scheduler_plan.md): this is a request
     * quiescence point (m_outstanding == 0) during the CTE stage.
     * Several CTE materialization subtrees may run concurrently, so:
     *
     *  1. Sweep for PER-CTE local completion: a MATERIALIZING CTE with
     *     no TN_ACTIVE tree node left in its subtree is done on this
     *     worker (at quiescence nothing is outstanding anywhere, and
     *     lookup-type children track their work via m_outstanding
     *     only, so subtree inactivity is exactly the per-CTE
     *     projection of the old whole-phase m_cnt_active == 0 test).
     *     Report each such CTE to DBTC (CTE_PHASE_COMPLETE_REP with
     *     cteId) so it can be redistributed while independent CTEs
     *     keep scanning.
     *
     *  2. Restart the next batch of any still-active scans directly
     *     (multi-batch CTE scans reach m_outstanding == 0 at every
     *     batch boundary while their scan nodes stay TN_ACTIVE; rows
     *     feed the DBLQH aggregator, never the API, so there is no
     *     API round-trip to drive the next batch).
     */
    Uint64 activeCteMask = 0;
    {
      Local_TreeNode_list list(m_treenode_pool, requestPtr.p->m_nodes);
      Ptr<TreeNode> nodePtr;
      for (list.first(nodePtr); !nodePtr.isNull(); list.next(nodePtr)) {
        if (nodePtr.p->m_state == TreeNode::TN_ACTIVE &&
            nodePtr.p->m_cteId != RNIL) {
          ndbassert(nodePtr.p->m_cteId < 64);
          activeCteMask |= (Uint64(1) << nodePtr.p->m_cteId);
        }
      }
    }
    for (Uint32 i = 0; i < requestPtr.p->m_numCtes; i++) {
      CteContext &cctx = requestPtr.p->m_cteContexts[i];
      if (cctx.m_state == CteContext::CTE_MATERIALIZING &&
          (activeCteMask & (Uint64(1) << cctx.m_cteId)) == 0) {
        jam();
        cctx.m_state = CteContext::CTE_LOCAL_DONE;
        sendCteScanDoneRep(signal, requestPtr, cctx);
      }
    }
    if (requestPtr.p->m_cnt_active != 0) {
      jam();
      DEB_CTE_PHASE(("(%u) batchComplete: RT_CTE_PHASE next batch, "
                     "cnt_active=%u rows=%u completed=0x%x active=0x%x",
                     instance(),
                     requestPtr.p->m_cnt_active,
                     requestPtr.p->m_rows,
                     requestPtr.p->m_completed_tree_nodes.rep.data[0],
                     requestPtr.p->m_active_tree_nodes.rep.data[0]));
      DEB_CTE(("(%u) batchComplete: RT_CTE_PHASE more batches, "
               "cnt_active=%u rows=%u -> restart next batch in DBSPJ",
               instance(),
               requestPtr.p->m_cnt_active,
               requestPtr.p->m_rows));
      handleCtePhaseNextBatch(signal, requestPtr);
      return;
    }
    /* All local CTE work quiescent; every MATERIALIZING CTE has been
     * reported.  Wait for per-CTE READY broadcasts (which start
     * satisfied dependents) or CTE_START_MAIN_REQ. */
    DEB_CTE(("(%u) batchComplete: RT_CTE_PHASE idle, "
             "outstanding=%u cnt_active=%u rows=%u activeCteMask=0x%llx",
             instance(),
             requestPtr.p->m_outstanding,
             requestPtr.p->m_cnt_active,
             requestPtr.p->m_rows,
             (unsigned long long)activeCteMask));
    return;
  }

  bool is_complete = requestPtr.p->m_cnt_active == 0;
  bool need_complete_phase = requestPtr.p->m_bits & Request::RT_NEED_COMPLETE;

  if (requestPtr.p->isLookup()) {
    ndbassert(requestPtr.p->m_cnt_active == 0);
  }

  if (!is_complete || (is_complete && need_complete_phase == false)) {
    /**
     * one batch complete, and either
     *   - request not complete
     *   - or not complete_phase needed
     */
    jam();

    if ((requestPtr.p->m_state & Request::RS_ABORTING) != 0) {
      if (!is_complete) {
        jam();
        /*
         * During abort, no further work will be started.  Once all
         * outstanding signals have drained, remaining active nodes only
         * represent scan state that was stopped by abort handling.  Mark
         * them inactive so the request can send SCAN_FRAGREF and clean up.
         */
        Ptr<TreeNode> nodePtr;
        Local_TreeNode_list list(m_treenode_pool, requestPtr.p->m_nodes);
        for (list.first(nodePtr); !nodePtr.isNull(); list.next(nodePtr)) {
          if (nodePtr.p->m_state == TreeNode::TN_ACTIVE) {
            jam();
            DEC_CNT_ACTIVE(requestPtr.p, "batchComplete_abort_done",
                           nodePtr.p->m_node_no);
            nodePtr.p->m_state = TreeNode::TN_INACTIVE;
          }
        }
        ndbassert(requestPtr.p->m_cnt_active == 0);
        is_complete = true;
        if (need_complete_phase) {
          /**
           * Complete as any request that completed: the complete phase
           * reports the end of the DIH scans (R-5).
           */
          jam();
          complete(signal, requestPtr);
          return;
        }
      }
    }

    // Remember the active treeNodes the completed scan returned rows from
    const TreeNodeBitMask activated_tree_nodes(
        requestPtr.p->m_active_tree_nodes);
    prepareNextBatch(signal, requestPtr);

    /**
     * If we completed a T_SORTED_ORDER request, it would have fetched only a
     * single row from the ordered treeRoot, likely leaving lots of unused
     * batch buffers. Instead of waiting for the client to request a NEXTREQ,
     * we may initiate from here instead, iff:
     *  - Fragments scan is not complete and we had no errors
     *  - It is (still) the ORDERED rootTreeNode(==0) we expect results from.
     */
    if (!is_complete && requestPtr.p->m_errCode == 0 &&
        requestPtr.p->m_cnt_active == 1 &&
        requestPtr.p->m_active_tree_nodes.get(0) &&
        requestPtr.p->m_active_tree_nodes.equal(activated_tree_nodes) &&
        requestPtr.p->m_bits & Request::RT_MULTI_SCAN) {
      Local_TreeNode_list list(m_treenode_pool, requestPtr.p->m_nodes);
      Ptr<TreeNode> treeNodePtr;
      list.first(treeNodePtr);
      const Ptr<TreeNode> treeRootPtr(treeNodePtr);
      ndbassert(treeRootPtr.p->m_state == TreeNode::TN_ACTIVE);

      if (treeRootPtr.p->m_bits & TreeNode::T_SORTED_ORDER) {
        /**
         * Is an ORDERED treeNode and a candidate for fetching more.
         * Experiments has shown that it performanve wise is better to stop
         * filling the batch buffers while we could still return the entire
         * set of related child rows. ::estmMaxKeys() estimates how many
         * root-rows we can fetch and still fit the full set of child rows.
         * Note that this is only an optimization, a missed estimate is
         * not critical.
         */
        const double maxKeys = estmMaxKeys(requestPtr, treeRootPtr);
        if (maxKeys >= 2.0)  // Can Fit one more root-row (with margins)
        {
          jam();
          const ScanFragData &data = treeRootPtr.p->m_scanFrag_data;
          const ScanFragReq *org =
              reinterpret_cast<const ScanFragReq *>(data.m_scanFragReq);

          // Prepare to receive more rows from the NEXTREQ
          cleanupBatch(requestPtr, /*done=*/false);

          const Uint32 bs_rows = 1;
          const Uint32 bs_bytes = (org->batch_size_bytes - data.m_totalBytes);
          /**
           * A sorted-order root is never a MultiFrag bundle: the API
           * forces fragsPerWorker = 1 for ordered scans, and JoinAgg
           * queries (the only scans that may bundle > 1 root fragment
           * per request since fragsPerWorker became configurable) never
           * set T_SORTED_ORDER. Hence exactly one root fragment here.
           */
          ndbassert(requestPtr.p->m_rootFragCnt == 1);
          scanFrag_send_NEXTREQ(signal, requestPtr, treeRootPtr, 1, bs_bytes,
                                bs_rows);

          requestPtr.p->m_outstanding++;
          requestPtr.p->m_completed_tree_nodes.clear(treeRootPtr.p->m_node_no);
          return;  // More rows to be fetched -> no sendConf() yet
        }
      }
    }

    if (!is_complete && requestPtr.p->m_errCode == 0 &&
        !requestPtr.p->m_aggNodes.isclear() &&
        requestPtr.p->m_rows == 0) {
      jam();
      handleJoinAggNextBatch(signal, requestPtr);
      return;
    }
    sendConf(signal, requestPtr, is_complete);
  } else if (is_complete && need_complete_phase) {
    jam();
    /**
     * run complete-phase
     */
    complete(signal, requestPtr);
    return;
  }

  if (requestPtr.p->m_cnt_active == 0) {
    jam();
    /**
     * Entire Request completed
     */
    constexpr bool in_hash = true;
    cleanup(requestPtr, in_hash);
  } else {
    jam();
    /**
     * Cleanup the TreeNode branches getting another
     * batch of result rows.
     */
    cleanupBatch(requestPtr, /*done=*/true);
  }
}

/**
 * For JoinAgg queries, aggregate rows accumulate in DBLQH's aggregation
 * engine — no rows are sent to the API per batch unless eviction occurs.
 * When m_rows == 0 (no evicted groups sent to API), skip the
 * SCAN_FRAGCONF → DBTC → API → SCAN_NEXTREQ round-trip and fetch the
 * next batch directly from DBLQH.
 */
void
Dbspj::handleJoinAggNextBatch(Signal *signal, Ptr<Request> requestPtr) {
  /* The TEMPORARY "AGGT" timing line logged here for every batch is
   * removed (E-27). */
  /**
   * done: the rows of the batch went into the aggregation, none wait in
   * a batch at the API, so the child scans start their batch and
   * correlation counters over. Keeping them (done=false, as for a
   * sorted root that extends the batch the API will get) shrank the
   * child's batch size by the bytes of earlier batches until it
   * underflowed, and correlation ids grew past their 12 bits (E-2).
   */
  cleanupBatch(requestPtr, /*done=*/true);

  /**
   * Send heartbeat to DBTC to prevent scan fragment timeout.
   * DBTC's timer is only reset by SCAN_FRAGCONF or SCAN_HBREP.
   * Since we bypass SCAN_FRAGCONF, send SCAN_HBREP periodically.
   */
  {
    const NDB_TICKS now = getHighResTimer();
    if (NdbTick_Elapsed(requestPtr.p->m_lastHbrepTicks, now).milliSec()
            >= 20) {
      jam();
      Uint32 save[4];
      save[0] = signal->theData[0];
      save[1] = signal->theData[1];
      save[2] = signal->theData[2];
      save[3] = signal->getLength();

      signal->theData[0] = requestPtr.p->m_senderData;
      signal->theData[1] = requestPtr.p->m_transId[0];
      signal->theData[2] = requestPtr.p->m_transId[1];
      sendSignal(requestPtr.p->m_senderRef, GSN_SCAN_HBREP, signal, 3,
                 JBB);
      requestPtr.p->m_lastHbrepTicks = now;
      DEB_SCAN_HB_SEND(
          ("(%u)DBSPJ send SCAN_HBREP next-batch: senderRef=0x%x "
           "senderData=%u transid=(0x%x,0x%x) request=%u rows=%u",
           instance(), requestPtr.p->m_senderRef,
           requestPtr.p->m_senderData, requestPtr.p->m_transId[0],
           requestPtr.p->m_transId[1], requestPtr.i,
           requestPtr.p->m_rows));
      signal->theData[0] = save[0];
      signal->theData[1] = save[1];
      signal->theData[2] = save[2];
      signal->setLength(save[3]);
    }
  }

  Ptr<TreeNode> treeNodePtr;
  Local_TreeNodeCursor_list list(m_treenode_pool,
                                 requestPtr.p->m_cursor_nodes);
  for (list.first(treeNodePtr); !treeNodePtr.isNull();
       list.next(treeNodePtr)) {
    if (treeNodePtr.p->m_state == TreeNode::TN_ACTIVE) {
      jam();
      (this->*(treeNodePtr.p->m_info->m_execSCAN_NEXTREQ))(
          signal, requestPtr, treeNodePtr);
    }
  }
  if (unlikely(requestPtr.p->m_outstanding == 0)) {
    /**
     * Nothing was sent (a scan whose estimated row is larger than its
     * batch), and nothing would complete the request but DBTC's scan
     * time-out. Fail it now instead (S-4). The caller returns right
     * after this call, as the request may be released here.
     */
    jam();
    abortAndCheckBatchComplete(signal, requestPtr, DbspjErr::InternalError);
  }
}

/**
 * Restart the next batch of a multi-batch CTE materialisation scan directly
 * in DBSPJ (no DBTC / API round-trip).  Used from batchComplete() when a CTE
 * phase reaches m_outstanding==0 at a batch boundary while its scan node is
 * still TN_ACTIVE.
 *
 * Unlike the main-query path we must NOT use prepareNextBatch(): its
 * RT_REPEAT_SCAN_RESULT branch invokes scanFrag_parent_batch_repeat() on scan
 * nodes positioned after the active node, which ndbasserts m_parentPtrI !=
 * RNIL.  During a CTE phase the m_nodes list also holds *inactive* root scan
 * nodes belonging to other phases (the main-query root, sibling CTE
 * materialisation roots), so that assert fires.  Here we only need to continue
 * the currently-active scan node(s), so we register them as cursor nodes
 * directly — mirroring prepareNextBatch()'s non-REPEAT registration, which
 * never calls parent_batch_repeat — and then drive SCAN_NEXTREQ via
 * handleJoinAggNextBatch().
 */
void
Dbspj::handleCtePhaseNextBatch(Signal *signal, Ptr<Request> requestPtr) {
  ndbassert(requestPtr.p->m_suspended_tree_nodes.isclear());
  requestPtr.p->m_cursor_nodes.init();
  requestPtr.p->m_active_tree_nodes.clear();
  requestPtr.p->m_suspended_tree_nodes.clear();

  Ptr<TreeNode> nodePtr;
  Local_TreeNode_list list(m_treenode_pool, requestPtr.p->m_nodes);
  TreeNodeBitMask predecessors_of_active;
  for (list.last(nodePtr); !nodePtr.isNull(); list.prev(nodePtr)) {
    if (nodePtr.p->m_state == TreeNode::TN_ACTIVE &&
        !predecessors_of_active.get(nodePtr.p->m_node_no)) {
      jam();
      registerActiveCursor(requestPtr, nodePtr);
      predecessors_of_active.bitOR(nodePtr.p->m_predecessors);
    }
  }
  handleJoinAggNextBatch(signal, requestPtr);
}

/**
 * Locate next TreeNode(s) to retrieve more rows from.
 *
 *   Calculate set of the 'm_active_tree_nodes' we will receive from in NEXTREQ.
 *   Add these TreeNodes to the cursor list to be iterated.
 */
void Dbspj::prepareNextBatch(Signal *signal, Ptr<Request> requestPtr) {
  ndbassert(requestPtr.p->m_suspended_tree_nodes.isclear());
  requestPtr.p->m_cursor_nodes.init();
  requestPtr.p->m_active_tree_nodes.clear();
  requestPtr.p->m_suspended_tree_nodes.clear();

  if (requestPtr.p->m_cnt_active == 0) {
    jam();
    return;
  }

  DEBUG("prepareNextBatch, request: " << requestPtr.i);

  if (requestPtr.p->m_bits & Request::RT_REPEAT_SCAN_RESULT) {
    /**
     * If REPEAT_SCAN_RESULT we handle bushy scans by return more *new* rows
     * from only one of the active child scans. If there are multiple
     * bushy scans not being able to return their current result set in
     * a single batch, result sets from the other child scans are repeated
     * until all rows has been returned to the API client.
     *
     * Hence, the cross joined results from the bushy scans are partly
     * produced within the SPJ block on a 'batchsize granularity',
     * and partly is the responsibility of the API-client by iterating
     * the result rows within the current result batches.
     * (Opposed to non-REPEAT_SCAN_RESULT, the client only have to care about
     *  the current batched rows - no buffering is required)
     */
    jam();
    Ptr<TreeNode> nodePtr;
    Local_TreeNode_list list(m_treenode_pool, requestPtr.p->m_nodes);

    /**
     * Locate last 'TN_ACTIVE' TreeNode which is the only one chosen
     * to return more *new* rows.
     */
    for (list.last(nodePtr); !nodePtr.isNull(); list.prev(nodePtr)) {
      if (nodePtr.p->m_state == TreeNode::TN_ACTIVE) {
        jam();
        DEBUG("Will fetch more from 'active' m_node_no: "
              << nodePtr.p->m_node_no);
        /**
         * A later NEXTREQ will request a *new* batch of rows from this
         * TreeNode.
         */
        registerActiveCursor(requestPtr, nodePtr);
        break;
      }
    }

    /**
     *  Restart/repeat other (fragment scan) child batches which:
     *    - Being 'after' nodePtr located above.
     *    - Not being an ancestor of (depends on) any 'active' TreeNode.
     *      (As these scans are started when rows from these parent nodes
     *      arrives.)
     */
    if (!nodePtr.isNull()) {
      jam();
      DEBUG("Calculate 'active', w/ cursor on m_node_no: "
            << nodePtr.p->m_node_no);

      /* Restart any partial fragment-scans after this 'TN_ACTIVE' TreeNode */
      for (list.next(nodePtr); !nodePtr.isNull(); list.next(nodePtr)) {
        jam();
        if (!nodePtr.p->m_predecessors.overlaps(
                requestPtr.p->m_active_tree_nodes)) {
          jam();
          ndbrequire(nodePtr.p->m_state != TreeNode::TN_ACTIVE);
          ndbrequire(nodePtr.p->m_info != 0);
          if (nodePtr.p->m_info->m_parent_batch_repeat != 0) {
            jam();
            (this->*(nodePtr.p->m_info->m_parent_batch_repeat))(
                signal, requestPtr, nodePtr);
          }
        }
        /**
         * Adapt to SPJ-API protocol legacy:
         * 1)
         *   API always assumed that any node having an 'active' node as
         *   ancestor gets a new batch of result rows. So we didn't explicitly
         *   set the 'active' bit for these siblings, as it was implicit.
         *   In addition, we might now have (INNER-join) dependencies outside
         *   of the set of ancestor nodes. If such a dependent node, not being
         *   one of our ancestor, is 'active' it will also re-activate this
         *   TreeNode -> Has to inform the API about that.
         * 2)
         *   API expect that it is the 'internalOpNo' of the **table** which
         *   is used to address the 'active' nodes. In case of UNIQUE_INDEXs
         *   two TreeNodes are generated:
         *    - First a TreeNode::T_UNIQUE_INDEX_LOOKUP acessing the index.
         *    - Then another TreeNode accessing the table.
         *   Thus, if this node is an UNIQUE_INDEX, the node_no of the related
         *   *table* to be set as 'active' is node_no+1 !!
         */
        else if (!nodePtr.p->m_ancestors.overlaps(
                     requestPtr.p->m_active_tree_nodes)) {
          if (nodePtr.p->m_bits & TreeNode::T_UNIQUE_INDEX_LOOKUP)
            requestPtr.p->m_active_tree_nodes.set(nodePtr.p->m_node_no + 1);
          else
            requestPtr.p->m_active_tree_nodes.set(nodePtr.p->m_node_no);
        }
      }
    }     // if (!nodePtr.isNull()
  } else  // not 'RT_REPEAT_SCAN_RESULT'
  {
    /**
     * If not REPEAT_SCAN_RESULT multiple active TreeNodes may return their
     * remaining result simultaneously. In case of bushy-scans, these
     * concurrent result streams are cross joins of each other
     * in SQL terms. In order to produce the cross joined result, it is
     * the responsibility of the API-client to buffer these streams and
     * iterate them to produce the cross join.
     */
    jam();
    Ptr<TreeNode> nodePtr;
    Local_TreeNode_list list(m_treenode_pool, requestPtr.p->m_nodes);
    TreeNodeBitMask predecessors_of_active;

    for (list.last(nodePtr); !nodePtr.isNull(); list.prev(nodePtr)) {
      /**
       * If we are active (i.e not consumed all rows originating
       *   from parent rows) and we are not in the set of parents
       *   for any active child:
       *
       * Then, this is a position that execSCAN_NEXTREQ should continue
       */
      if (nodePtr.p->m_state == TreeNode::TN_ACTIVE &&
          !predecessors_of_active.get(nodePtr.p->m_node_no)) {
        jam();
        DEBUG("Add 'active' m_node_no: " << nodePtr.p->m_node_no);
        registerActiveCursor(requestPtr, nodePtr);
        predecessors_of_active.bitOR(nodePtr.p->m_predecessors);
      }
    }
  }  // if (RT_REPEAT_SCAN_RESULT)

  DEBUG("Calculated 'm_active_tree_nodes': "
        << requestPtr.p->m_active_tree_nodes.rep.data[0]);
}

void Dbspj::registerActiveCursor(Ptr<Request> requestPtr,
                                 Ptr<TreeNode> treeNodePtr) {
  Uint32 bit = treeNodePtr.p->m_node_no;
  ndbrequire(!requestPtr.p->m_active_tree_nodes.get(bit));
  requestPtr.p->m_active_tree_nodes.set(bit);

  Local_TreeNodeCursor_list list(m_treenode_pool, requestPtr.p->m_cursor_nodes);
#ifdef VM_TRACE
  {
    Ptr<TreeNode> nodePtr;
    for (list.first(nodePtr); !nodePtr.isNull(); list.next(nodePtr)) {
      ndbrequire(nodePtr.i != treeNodePtr.i);
    }
  }
#endif
  list.addFirst(treeNodePtr);
}

void Dbspj::sendConf(Signal *signal, Ptr<Request> requestPtr,
                     bool is_complete) {
  if (requestPtr.p->isScan()) {
    if (unlikely((requestPtr.p->m_state & Request::RS_WAITING) != 0)) {
      jam();
      /**
       * We aborted request ourselves (due to node-failure ?)
       *   but TC haven't contacted us...so we can't reply yet...
       */
      ndbrequire(is_complete);
      ndbrequire((requestPtr.p->m_state & Request::RS_ABORTING) != 0);
      return;
    }

    if (requestPtr.p->m_errCode == 0) {
      jam();
      ScanFragConf *conf =
          reinterpret_cast<ScanFragConf *>(signal->getDataPtrSend());
      conf->senderData = requestPtr.p->m_senderData;
      conf->transId1 = requestPtr.p->m_transId[0];
      conf->transId2 = requestPtr.p->m_transId[1];
      conf->completedOps = requestPtr.p->m_rows;
      conf->fragmentCompleted = is_complete ? 1 : 0;
      DEB_CTE(("(%u) sendConf: is_complete=%d completedOps=%u "
               "cnt_active=%u m_outstanding=%u",
               instance(), (int)is_complete, conf->completedOps,
               requestPtr.p->m_cnt_active,
               requestPtr.p->m_outstanding));

      /* Mask out CTE subtree nodes from active_tree_nodes — they
       * don't produce main query rows and must not set moreMask
       * in the SCAN_TABCONF, which would cause spurious SCAN_NEXTREQ. */
      {
        Uint32 activeNodes = requestPtr.p->m_active_tree_nodes.rep.data[0];
        Ptr<TreeNode> tn;
        Local_TreeNode_list tlist(m_treenode_pool, requestPtr.p->m_nodes);
        for (tlist.first(tn); !tn.isNull(); tlist.next(tn)) {
          if (tn.p->m_cteId != RNIL) {
            activeNodes &= ~(1 << tn.p->m_node_no);
          }
        }
        conf->total_len = activeNodes;
      }

      /**
       * Collect the map of nodes still having more rows to return.
       * Note that this 'activeMask' is returned as part of the
       * extended format of the ScanFragConf signal introduced in wl7636.
       * If returned to a TC node not yet upgraded, the extended part
       * of the ScanFragConf is simply ignored.
       */
      Uint32 activeMask = 0;
      Ptr<TreeNode> treeNodePtr;
      Local_TreeNode_list list(m_treenode_pool, requestPtr.p->m_nodes);

      for (list.first(treeNodePtr); !treeNodePtr.isNull();
           list.next(treeNodePtr)) {
        if (treeNodePtr.p->m_state == TreeNode::TN_ACTIVE &&
            treeNodePtr.p->m_cteId == RNIL) {
          ndbassert(treeNodePtr.p->m_node_no <= 31);
          activeMask |= (1 << treeNodePtr.p->m_node_no);
        }
#ifdef SPJ_TRACE_TIME
        if (is_complete) {
          /* Times in us from the request start, -1 for none */
          g_eventLogger->info("node[%u], #LQHKEYCONF: %u, #LQHKEYREF: %u,"
                              " #SCAN_FRAGCONF: %u, SCAN_FRAGCONF_len: %u,"
                              " first_send: %d, first_conf: %d,"
                              " last_conf: %d",
            treeNodePtr.p->m_node_no,
            treeNodePtr.p->m_lqhkeyconf_count,
            treeNodePtr.p->m_lqhkeyref_count,
            treeNodePtr.p->m_scan_fragconf_count,
            treeNodePtr.p->m_scan_fragconf_len,
            static_cast<int>(treeNodePtr.p->m_trace_first_send_us),
            static_cast<int>(treeNodePtr.p->m_trace_first_conf_us),
            static_cast<int>(treeNodePtr.p->m_trace_last_conf_us));
        }
#endif
      }
      conf->activeMask = activeMask;
      c_Counters.incr_counter(CI_SCAN_BATCHES_RETURNED, 1);
      c_Counters.incr_counter(CI_SCAN_ROWS_RETURNED, requestPtr.p->m_rows);

#ifdef SPJ_TRACE_TIME
      const NDB_TICKS now = NdbTick_getCurrentTicks();
      const NDB_TICKS then = requestPtr.p->m_save_time;
      const Uint64 diff = NdbTick_Elapsed(then, now).microSec();

      requestPtr.p->m_sum_rows += requestPtr.p->m_rows;
      requestPtr.p->m_sum_running += Uint32(diff);
      requestPtr.p->m_cnt_batches++;
      requestPtr.p->m_save_time = now;

      if (is_complete) {
        Uint32 cnt = requestPtr.p->m_cnt_batches;
        g_eventLogger->info(
            "batches: %u avg_rows: %u avg_running: %u avg_wait: %u"
            " total: %u",
            cnt,
            (requestPtr.p->m_sum_rows / cnt),
            (requestPtr.p->m_sum_running / cnt),
            cnt == 1 ? 0 : requestPtr.p->m_sum_waiting / (cnt - 1),
            Uint32(NdbTick_Elapsed(requestPtr.p->m_trace_start, now)
                       .microSec()));
      }
#endif

      /**
       * reset for next batch
       */
      requestPtr.p->m_rows = 0;
      if (!is_complete) {
        jam();
        requestPtr.p->m_state |= Request::RS_WAITING;
      }
#ifdef DEBUG_SCAN_FRAGREQ
      g_eventLogger->info("Dbspj::sendConf() sending SCAN_FRAGCONF ");
      printSCAN_FRAGCONF(stdout, signal->getDataPtrSend(), conf->total_len,
                         DBLQH);
#endif
      sendSignal(requestPtr.p->m_senderRef, GSN_SCAN_FRAGCONF, signal,
                 ScanFragConf::SignalLength_ext, JBB);
    } else {
      jam();
      ndbrequire(is_complete);
      ScanFragRef *ref =
          reinterpret_cast<ScanFragRef *>(signal->getDataPtrSend());
      ref->senderData = requestPtr.p->m_senderData;
      ref->transId1 = requestPtr.p->m_transId[0];
      ref->transId2 = requestPtr.p->m_transId[1];
      ref->errorCode = requestPtr.p->m_errCode;

      sendSignal(requestPtr.p->m_senderRef, GSN_SCAN_FRAGREF, signal,
                 ScanFragRef::SignalLength, JBB);
    }
  } else {
    ndbassert(is_complete);
    if (requestPtr.p->m_errCode) {
      jam();
      Uint32 resultRef = getResultRef(requestPtr);
      TcKeyRef *ref = (TcKeyRef *)signal->getDataPtr();
      ref->connectPtr = requestPtr.p->m_senderData;
      ref->transId[0] = requestPtr.p->m_transId[0];
      ref->transId[1] = requestPtr.p->m_transId[1];
      ref->errorCode = requestPtr.p->m_errCode;
      ref->errorData = 0;

      sendTCKEYREF(signal, resultRef, requestPtr.p->m_senderRef);
    }
  }

  if (ERROR_INSERTED(17531)) {
    /**
     * Takes effect for *next* 'long' SPJ signal which will fail
     * to alloc long mem section. Dbspj::execSIGNAL_DROPPED_REP()
     * will then be called, which is what we intend to test here.
     */
    jam();
    ErrorSignalReceive = DBSPJ;
    ErrorMaxSegmentsToSeize = 1;
  }
}

Uint32 Dbspj::getResultRef(Ptr<Request> requestPtr) {
  Ptr<TreeNode> nodePtr;
  Local_TreeNode_list list(m_treenode_pool, requestPtr.p->m_nodes);
  for (list.first(nodePtr); !nodePtr.isNull(); list.next(nodePtr)) {
    if (nodePtr.p->isLookup()) {
      jam();
      return nodePtr.p->m_lookup_data.m_api_resultRef;
    }
  }
  ndbabort();
  return 0;
}

/**
 * Cleanup resources allocated while fetching last batch, and prepare for more
 * rows to be returned from the still 'm_active_tree_nodes', or nodes having
 * them as parents. If not 'done' this batch was a sub-batch withing the current
 * REQuest - SPJ will request more batches before a sendConf() to the client.
 * When 'done' a SCAN_NEXTREQ is required to fetch a new batch of rows.
 */
void Dbspj::cleanupBatch(Ptr<Request> requestPtr, bool done) {
  /**
   * Needs to be at least 1 active otherwise we should have
   *   taken the Request cleanup "path" in batchComplete
   */
  ndbassert(requestPtr.p->m_cnt_active >= 1);

  Ptr<TreeNode> treeNodePtr;
  Local_TreeNode_list list(m_treenode_pool, requestPtr.p->m_nodes);

  /**
   * The match bits cleared below are those of the nodes that get more
   * rows.  The bit of an outer-joined scan above the aggregation
   * (T_AGGREGATE_ANCESTOR) is kept.  When such a scan has completed all
   * its fragments, handleAggAncestorComplete sends a NULL-extended row for
   * every parent row without the bit, and a parent row whose rows came in
   * an earlier batch of the scan must still have it then.  Cleared, a
   * scan of several batches gave such parent rows a NULL-extended row as
   * well: COUNT(*) too high by a number that changed from run to run
   * (RONDB-1124, testJoinAggScanBelowLookup C3).  The other readers of
   * the bit ask about a row of the scan that exists in the current batch,
   * for which the bit is set either way.  The rows that carry the bits
   * are released, bits and all, when their own node gets more rows.
   */
  TreeNodeBitMask clearMatches(requestPtr.p->m_active_tree_nodes);
  for (list.first(treeNodePtr); !treeNodePtr.isNull(); list.next(treeNodePtr)) {
    if (treeNodePtr.p->m_parentPtrI != RNIL && treeNodePtr.p->isScan() &&
        (treeNodePtr.p->m_bits & TreeNode::T_AGGREGATE_ANCESTOR) != 0 &&
        (treeNodePtr.p->m_bits & TreeNode::T_INNER_JOIN) == 0) {
      jam();
      clearMatches.clear(treeNodePtr.p->m_node_no);
    }
  }

  for (list.first(treeNodePtr); !treeNodePtr.isNull(); list.next(treeNodePtr)) {
    /**
     * Release and re-init row buffer structures for those treeNodes getting
     * more rows in the following NEXTREQ, including all its children.
     */
    if (requestPtr.p->m_active_tree_nodes.get(treeNodePtr.p->m_node_no) ||
        requestPtr.p->m_active_tree_nodes.overlaps(
            treeNodePtr.p->m_predecessors)) {
      // Release rowBuffers used by this TreeNode.
      jam();
      releasePages(treeNodePtr.p->m_rowBuffer);
      treeNodePtr.p->m_rows.init();
    }

    /* Clear parents 'm_matched' bit for all buffered rows: */
    if (treeNodePtr.p->m_bits & TreeNode::T_BUFFER_MATCH) {
      RowIterator iter;
      for (first(treeNodePtr.p->m_rows, iter); !iter.isNull(); next(iter)) {
        jam();
        RowPtr row;
        setupRowPtr(treeNodePtr, row, iter.m_base.m_row_ptr);

        row.m_matched->bitANDC(clearMatches);
      }
    }

    /**
     * Do further cleanup in treeNodes having predecessors getting more rows.
     * (Which excludes the restarted treeNode itself)
     */
    if (requestPtr.p->m_active_tree_nodes.overlaps(
            treeNodePtr.p->m_predecessors)) {
      jam();
      /**
       * Common TreeNode cleanup:
       * Deferred operations will have correlation ids which may refer
       * buffered rows released above. These are allocated in
       * the m_batchArena released below.
       * As an optimization we do not explicitly 'release()' these
       * correlation id's:
       *  - There could easily be some hundreds of them, released
       *    one by one in loop.
       *  - At the innermost level the release() is more or less a NOOP
       *    as Arena allocated memory can't be released for reuse.
       */
      m_arenaAllocator.release(treeNodePtr.p->m_batchArena);
      treeNodePtr.p->m_deferred.init();

      /**
       * TreeNode-type specific cleanup.
       */
      if (treeNodePtr.p->m_info->m_parent_batch_cleanup != 0) {
        jam();
        (this->*(treeNodePtr.p->m_info->m_parent_batch_cleanup))(
            requestPtr, treeNodePtr, done);
      }
    }
  }
}

/**
 * Handle that batch for this 'TreeNode' is complete.
 */
void Dbspj::handleTreeNodeComplete(Signal *signal, Ptr<Request> requestPtr,
                                   Ptr<TreeNode> treeNodePtr) {
  if ((requestPtr.p->m_state & Request::RS_ABORTING) == 0) {
    jam();
    ndbassert(
        requestPtr.p->m_completed_tree_nodes.get(treeNodePtr.p->m_node_no));

    /**
     * If all predecessors are complete, this has to be reported
     * as we might be waiting for this condition to start more
     * operations.
     */
    if (requestPtr.p->m_completed_tree_nodes.contains(
            treeNodePtr.p->m_predecessors) &&
        !requestPtr.p->m_suspended_tree_nodes.overlaps(
            treeNodePtr.p->m_predecessors)) {
      jam();
      reportAncestorsComplete(signal, requestPtr, treeNodePtr);
    }
  }
}

/**
 * Notify any TreeNode(s) to be executed after the completed
 * TreeNode that their predecessors has completed their batch.
 */
void Dbspj::reportAncestorsComplete(Signal *signal, Ptr<Request> requestPtr,
                                    Ptr<TreeNode> treeNodePtr) {
  DEBUG("reportAncestorsComplete: " << treeNodePtr.p->m_node_no);

  if (!requestPtr.p->m_suspended_tree_nodes.get(treeNodePtr.p->m_node_no)) {
    jam();
    LocalArenaPool<DataBufferSegment<14>> pool(requestPtr.p->m_arena,
                                               m_dependency_map_pool);
    Local_dependency_map nextExec(pool, treeNodePtr.p->m_next_nodes);
    Dependency_map::ConstDataBufferIterator it;

    for (nextExec.first(it); !it.isNull(); nextExec.next(it)) {
      jam();
      Ptr<TreeNode> nextTreeNodePtr;
      ndbrequire(m_treenode_pool.getPtr(nextTreeNodePtr, *it.data));

      /**
       * Notify all TreeNodes which depends on the completed predecessors.
       */
      if (requestPtr.p->m_completed_tree_nodes.contains(
              nextTreeNodePtr.p->m_predecessors)) {
        if (nextTreeNodePtr.p->m_resumeEvents & TreeNode::TN_RESUME_NODE) {
          jam();
          resumeBufferedNode(signal, requestPtr, nextTreeNodePtr);
        }

        /* Notify only TreeNodes which has requested a completion notify. */
        if (nextTreeNodePtr.p->m_bits &
            TreeNode::T_NEED_REPORT_BATCH_COMPLETED) {
          jam();
          ndbassert(nextTreeNodePtr.p->m_info != NULL);
          ndbassert(nextTreeNodePtr.p->m_info->m_parent_batch_complete != NULL);
          (this->*(nextTreeNodePtr.p->m_info->m_parent_batch_complete))(
              signal, requestPtr, nextTreeNodePtr);
        }
        /**
         * RONDB-1124: the NULL-row sweep of an outer-joined lookup in an
         * aggregation waits until the nodes run before it have answered
         * (handleAggAncestorComplete).  When they have and the lookup
         * itself has nothing outstanding, nothing else may come to run
         * it: run it here.  After the resume above, which starts the
         * lookup's buffered parent rows, so that it does not run before
         * them.  It sends a row's NULL row only once.
         */
        if ((requestPtr.p->m_state & Request::RS_ABORTING) == 0 &&
            nextTreeNodePtr.p->isLookup() &&
            (nextTreeNodePtr.p->m_bits & TreeNode::T_AGGREGATE_ANCESTOR) &&
            !(nextTreeNodePtr.p->m_bits & TreeNode::T_INNER_JOIN) &&
            nextTreeNodePtr.p->m_scanAncestorPtrI != RNIL &&
            requestPtr.p->m_completed_tree_nodes.get(
                nextTreeNodePtr.p->m_node_no)) {
          jam();
          const Uint32 err =
              handleAggAncestorComplete(signal, requestPtr, nextTreeNodePtr);
          if (unlikely(err != 0)) {
            jam();
            abort(signal, requestPtr, err);
            return;
          }
        }
        reportAncestorsComplete(signal, requestPtr, nextTreeNodePtr);
      }
    }
  }
}

/**
 * Abort the request, from an ::exec<FOO> method whose signal may have
 * been the last outstanding one: then the batch is complete, and the REF
 * is sent now.
 */
void Dbspj::abortAndCheckBatchComplete(Signal *signal, Ptr<Request> requestPtr,
                                       Uint32 errCode) {
  jam();
  abort(signal, requestPtr, errCode);
  checkBatchComplete(signal, requestPtr);
}

void Dbspj::errorInsertFired(Ptr<TreeNode> treeNodePtr, const char *what) {
  g_eventLogger->info("DBSPJ %u: error insert %u, %s (tree node %u)",
                      instance(), Uint32(ERROR_INSERT_VALUE), what,
                      treeNodePtr.p->m_node_no);
  CLEAR_ERROR_INSERT_VALUE;
}

/**
 * Set the Request to ABORTING state, and where appropriate,
 * inform any participating LDMs about the decision to
 * terminate the query.
 *
 * NOTE: No reply is yet sent to the API. This is taken care of by
 * the outermost ::exec<FOO> methods calling either ::checkPrepareComplete()
 * or ::checkBatchComplete(), which send a CONF/REF reply when all
 * 'outstanding' work is done.
 */
void Dbspj::abort(Signal *signal, Ptr<Request> requestPtr, Uint32 errCode) {
  jam();
  if ((requestPtr.p->m_state & Request::RS_ABORTING) != 0) {
    jam();
    return;
  }

  requestPtr.p->m_state |= Request::RS_ABORTING;
  requestPtr.p->m_errCode = errCode;
  requestPtr.p->m_suspended_tree_nodes.clear();

  {
    Ptr<TreeNode> nodePtr;
    Local_TreeNode_list list(m_treenode_pool, requestPtr.p->m_nodes);
    for (list.first(nodePtr); !nodePtr.isNull(); list.next(nodePtr)) {
      jam();
      ndbrequire(nodePtr.p->m_info != 0);
      if (nodePtr.p->m_info->m_abort != 0) {
        jam();
        (this->*(nodePtr.p->m_info->m_abort))(signal, requestPtr, nodePtr);
      }
    }
  }
}

Uint32 Dbspj::nodeFail(Signal *signal, Ptr<Request> requestPtr,
                       NdbNodeBitmask nodes) {
  Uint32 cnt = 0;
  Uint32 iter = 0;

  if (requestPtr.p->isScan() &&
      refToMain(requestPtr.p->m_senderRef) == DBTC &&
      nodes.get(refToNode(requestPtr.p->m_senderRef))) {
    jam();
    /**
     * The requesting TC died with its node: DBTC take-over does not
     * handle scans, so no SCAN_NEXTREQ will ever reach this request.
     * Always aborted below; cleanup() must then release it in full,
     * also when it was RS_WAITING (no RS_ABORTED tombstone).
     */
    requestPtr.p->m_bits |= Request::RT_REQUESTER_FAILED;
  }

  {
    Ptr<TreeNode> nodePtr;
    Local_TreeNode_list list(m_treenode_pool, requestPtr.p->m_nodes);
    for (list.first(nodePtr); !nodePtr.isNull(); list.next(nodePtr)) {
      jam();
      ndbrequire(nodePtr.p->m_info != 0);
      if (nodePtr.p->m_info->m_execNODE_FAILREP != 0) {
        jam();
        iter++;
        cnt += (this->*(nodePtr.p->m_info->m_execNODE_FAILREP))(
            signal, requestPtr, nodePtr, nodes);
      }
    }
  }

  if (cnt == 0) {
    jam();
    /**
     * None of the operations needed NodeFailRep "action"
     *   check if our TC has died...but...only needed in
     *   scan case...for lookup...not so...
     */
    if (requestPtr.p->isLookup()) {
      jam();
      return 0;  // Lookup: Don't care about TC still alive
    } else if (!nodes.get(refToNode(requestPtr.p->m_senderRef))) {
      jam();
      return 0;  // Scan: Requesting TC is still alive.
    }
  }

  jam();
  abort(signal, requestPtr, DbspjErr::NodeFailure);
  checkBatchComplete(signal, requestPtr);

  return cnt + iter;
}

void Dbspj::complete(Signal *signal, Ptr<Request> requestPtr) {
  /**
   * we need to run complete-phase before sending last SCAN_FRAGCONF
   */
  Uint32 flags =
      requestPtr.p->m_state & (Request::RS_ABORTING | Request::RS_WAITING);

  requestPtr.p->m_state = Request::RS_COMPLETING | flags;

  // clear bit so that next batchComplete()
  // will continue to cleanup
  ndbassert((requestPtr.p->m_bits & Request::RT_NEED_COMPLETE) != 0);
  requestPtr.p->m_bits &= ~(Uint32)Request::RT_NEED_COMPLETE;
  ndbassert(requestPtr.p->m_outstanding == 0);
  requestPtr.p->m_outstanding = 0;
  {
    Ptr<TreeNode> nodePtr;
    Local_TreeNode_list list(m_treenode_pool, requestPtr.p->m_nodes);
    for (list.first(nodePtr); !nodePtr.isNull(); list.next(nodePtr)) {
      jam();
      if (nodePtr.p->m_bits & TreeNode::T_NEED_COMPLETE) {
        jam();
        ndbassert(nodePtr.p->m_info != NULL);
        ndbassert(nodePtr.p->m_info->m_complete != NULL);
        (this->*(nodePtr.p->m_info->m_complete))(signal, requestPtr, nodePtr);
      }
    }
  }

  jam();
  checkBatchComplete(signal, requestPtr);
}

/**
 * Release as much as possible of sub objects owned by this Request,
 * including its TreeNodes.
 * The Request itself is *not* released yet as it may still be needed
 * to track the state of the request. (Set to include RS_DONE)
 */
void Dbspj::cleanup(Ptr<Request> requestPtr, bool in_hash) {
  ndbrequire(requestPtr.p->m_cnt_active == 0);
  {
    Ptr<TreeNode> nodePtr;
    Local_TreeNode_list list(m_treenode_pool, requestPtr.p->m_nodes);
    while (list.removeFirst(nodePtr)) {
      jam();
      ndbrequire(nodePtr.p->m_info != 0 && nodePtr.p->m_info->m_cleanup != 0);
      (this->*(nodePtr.p->m_info->m_cleanup))(requestPtr, nodePtr);

      removeGuardedPtr(nodePtr);
      m_treenode_pool.release(nodePtr);
    }
  }
  if (requestPtr.p->isScan()) {
    jam();

    /**
     * If a Request in state RS_WAITING is aborted (node failure?),
     * there is no ongoing client request we can reply to.
     * While its TC lives, set it to RS_ABORTED: the TC's next
     * SCAN_NEXTREQ (the API fetching more, or closing) finds the
     * RS_ABORTED request, REFs with the abort reason and completes
     * the cleaning up.
     *
     * When the TC's node failed (RT_REQUESTER_FAILED) no SCAN_NEXTREQ
     * can follow: DBTC take-over handles no scans, and DBLQH closes
     * only its own scans of the failed TC. A tombstone would leak the
     * Request, its arena and the join-aggregation / CTE arrays for
     * good (DUMP 2650 then stops the node), so release in full now.
     * A tombstone left by an earlier failure of another node is
     * aborted again when its TC fails and freed here.
     */
    if (unlikely((requestPtr.p->m_state & Request::RS_WAITING) != 0) &&
        (requestPtr.p->m_bits & Request::RT_REQUESTER_FAILED) == 0) {
      jam();
      ndbrequire(in_hash);
      requestPtr.p->m_state = Request::RS_ABORTED;
      return;
    }
    ndbrequire(in_hash ==
               m_scan_request_hash.remove(requestPtr, *requestPtr.p));
  } else {
    jam();
    ndbrequire(in_hash ==
               m_lookup_request_hash.remove(requestPtr, *requestPtr.p));
  }
  // Free dynamic per-node arrays (allocated as single block in do_init)
  if (requestPtr.p->m_aggStateKeys != nullptr) {
    lc_ndbd_pool_free(requestPtr.p->m_aggStateKeys);
    requestPtr.p->m_aggStateKeys = nullptr;
    requestPtr.p->m_lookup_node_data = nullptr;
  }
  if (requestPtr.p->m_cteAggStateKeys != nullptr) {
    lc_ndbd_pool_free(requestPtr.p->m_cteAggStateKeys);
    requestPtr.p->m_cteAggStateKeys = nullptr;
    requestPtr.p->m_cteAggOwnerInstances = nullptr;
    requestPtr.p->m_cteOwnerNodes = nullptr;
    requestPtr.p->m_cteOwnerCount = nullptr;
    requestPtr.p->m_numCteKeyBlocks = 0;
  }
  if (requestPtr.p->m_cteRootFragIds != nullptr) {
    lc_ndbd_pool_free(requestPtr.p->m_cteRootFragIds);
    requestPtr.p->m_cteRootFragIds = nullptr;
    requestPtr.p->m_cteRootFragCnt = 0;
  }
  if (requestPtr.p->m_cteContexts != nullptr) {
    /* Release any cached CTE probe-cache sections */
    for (Uint32 i = 0; i < requestPtr.p->m_numCtes; i++) {
      if (requestPtr.p->m_cteContexts[i].m_cachedRowPtrI != RNIL) {
        releaseSection(requestPtr.p->m_cteContexts[i].m_cachedRowPtrI);
        requestPtr.p->m_cteContexts[i].m_cachedRowPtrI = RNIL;
      }
      if (requestPtr.p->m_cteContexts[i].m_cachedKeyPtrI != RNIL) {
        releaseSection(requestPtr.p->m_cteContexts[i].m_cachedKeyPtrI);
        requestPtr.p->m_cteContexts[i].m_cachedKeyPtrI = RNIL;
      }
      if (requestPtr.p->m_cteContexts[i].m_scalarValuesPtrI != RNIL) {
        releaseSection(requestPtr.p->m_cteContexts[i].m_scalarValuesPtrI);
        requestPtr.p->m_cteContexts[i].m_scalarValuesPtrI = RNIL;
      }
    }
    lc_ndbd_pool_free(requestPtr.p->m_cteContexts);
    requestPtr.p->m_cteContexts = nullptr;
  }
  ArenaHead ah = requestPtr.p->m_arena;
  m_request_pool.release(requestPtr);
  m_arenaAllocator.release(ah);
}

void Dbspj::cleanup_common(Ptr<Request> requestPtr, Ptr<TreeNode> treeNodePtr) {
  jam();

  // Release TreeNode object allocated in the Request 'global' m_arena.
  // (Actually obsolete by entire Request::m_arena released later)
  LocalArenaPool<DataBufferSegment<14>> pool(requestPtr.p->m_arena,
                                             m_dependency_map_pool);
  {
    Local_dependency_map list(pool, treeNodePtr.p->m_child_nodes);
    list.release();
  }

  {
    Local_pattern_store pattern(pool, treeNodePtr.p->m_keyPattern);
    pattern.release();
  }

  {
    Local_pattern_store pattern(pool, treeNodePtr.p->m_attrParamPattern);
    pattern.release();
  }

  // Correlation ids for deferred operations are allocated in the batch specific
  // arena. It is sufficient to release entire memory arena.
  m_arenaAllocator.release(treeNodePtr.p->m_batchArena);

  if (treeNodePtr.p->m_send.m_keyInfoPtrI != RNIL) {
    jam();
    releaseSection(treeNodePtr.p->m_send.m_keyInfoPtrI);
  }

  if (treeNodePtr.p->m_send.m_attrInfoPtrI != RNIL) {
    jam();
    releaseSection(treeNodePtr.p->m_send.m_attrInfoPtrI);
  }

  if (treeNodePtr.p->m_agg_match_bitmask != nullptr) {
    jam();
    lc_ndbd_pool_free(treeNodePtr.p->m_agg_match_bitmask);
    treeNodePtr.p->m_agg_match_bitmask = nullptr;
  }

  /* m_scanFrag_data and m_cteScan_data share the same union slot.
   * Only ScanFrag-style scans have the m_agg_range_corrs field;
   * for CTE scans that memory is interpreted as m_cteScan_data and
   * must not be freed here. */
  if (treeNodePtr.p->m_info == &g_ScanFragOpInfo) {
    ScanFragData &data = treeNodePtr.p->m_scanFrag_data;
    if (data.m_agg_range_corrs != nullptr) {
      lc_ndbd_pool_free(data.m_agg_range_corrs);
      data.m_agg_range_corrs = nullptr;
    }
  } else if (treeNodePtr.p->m_info == &g_CteScanOpInfo) {
    CteScanData &data = treeNodePtr.p->m_cteScan_data;
    if (data.m_virtTypeInfo != nullptr) {
      lc_ndbd_pool_free(data.m_virtTypeInfo);
      data.m_virtTypeInfo = nullptr;
    }
  } else if (treeNodePtr.p->m_info == &g_CteLookupOpInfo) {
    CteLookupData &data = treeNodePtr.p->m_cteLookup_data;
    if (data.m_virtTypeInfo != nullptr) {
      lc_ndbd_pool_free(data.m_virtTypeInfo);
      data.m_virtTypeInfo = nullptr;
    }
  }

  releasePages(treeNodePtr.p->m_rowBuffer);
}

static bool spjCheckFailFunc(const char *predicate, const char *file,
                             const unsigned line, const Uint32 instance) {
  g_eventLogger->info(
      "DBSPJ %u : Failed spjCheck (%s) "
      "at line %u of %s.",
      instance, predicate, line, file);
  return false;
}

#define spjCheck(check) \
  ((check) ? true : spjCheckFailFunc(#check, __FILE__, __LINE__, instance()))

bool Dbspj::checkRequest(const Ptr<Request> requestPtr) {
  jam();

  /**
   * We check the request, with individual assertions
   * affecting the overall result code
   * We attempt to dump the request if there's a problem
   * Dumping is done last to avoid problems with iterating
   * lists concurrently + IntrusiveList.
   * So checks should record the problem type etc, but not
   * ndbabort() immediately.  See spjCheck() above.
   */

  bool result = true;

  {
    Ptr<TreeNode> treeNodePtr;
    Local_TreeNode_list list(m_treenode_pool, requestPtr.p->m_nodes);
    for (list.first(treeNodePtr); !treeNodePtr.isNull();
         list.next(treeNodePtr)) {
      jam();
      ndbrequire(treeNodePtr.p->m_info != NULL);
      if (treeNodePtr.p->m_info->m_checkNode != NULL) {
        jam();
        result &= (this->*(treeNodePtr.p->m_info->m_checkNode))(requestPtr,
                                                                treeNodePtr);
      }
    }
  }

  if (!result) {
    dumpRequest("failed checkRequest()", requestPtr);
    ndbabort();
  }

  return result;
}

/**
 * Processing of signals from LQH
 */
void Dbspj::execLQHKEYREF(Signal *signal) {
  jamEntry();

  const LqhKeyRef *ref =
      reinterpret_cast<const LqhKeyRef *>(signal->getDataPtr());

  Ptr<TreeNode> treeNodePtr;
  ndbrequire(getGuardedPtr(treeNodePtr, ref->connectPtr));

  Ptr<Request> requestPtr;
  ndbrequire(m_request_pool.getPtr(requestPtr, treeNodePtr.p->m_requestPtrI));
  ndbassert(
      !requestPtr.p->m_completed_tree_nodes.get(treeNodePtr.p->m_node_no));

  ndbassert(checkRequest(requestPtr));

  DEBUG("execLQHKEYREF"
        << ", node: " << treeNodePtr.p->m_node_no
        << ", request: " << requestPtr.i << ", errorCode: " << ref->errorCode);

#ifdef SPJ_TRACE_TIME
  treeNodePtr.p->m_lqhkeyref_count++;
#endif
  ndbrequire(treeNodePtr.p->m_info && treeNodePtr.p->m_info->m_execLQHKEYREF);
  (this->*(treeNodePtr.p->m_info->m_execLQHKEYREF))(signal, requestPtr,
                                                    treeNodePtr);
  jam();
  checkBatchComplete(signal, requestPtr);
}

void Dbspj::execLQHKEYCONF(Signal *signal) {
  jamEntry();

  const LqhKeyConf *conf =
      reinterpret_cast<const LqhKeyConf *>(signal->getDataPtr());
  Ptr<TreeNode> treeNodePtr;
  ndbrequire(getGuardedPtr(treeNodePtr, conf->opPtr));

  Ptr<Request> requestPtr;
  ndbrequire(m_request_pool.getPtr(requestPtr, treeNodePtr.p->m_requestPtrI));
  ndbassert(
      !requestPtr.p->m_completed_tree_nodes.get(treeNodePtr.p->m_node_no));

  DEBUG("execLQHKEYCONF"
        << ", node: " << treeNodePtr.p->m_node_no
        << ", request: " << requestPtr.i);

#ifdef SPJ_TRACE_TIME
  treeNodePtr.p->m_lqhkeyconf_count++;
  traceConf(requestPtr, treeNodePtr);
#endif
  ndbrequire(treeNodePtr.p->m_info && treeNodePtr.p->m_info->m_execLQHKEYCONF);
  (this->*(treeNodePtr.p->m_info->m_execLQHKEYCONF))(signal, requestPtr,
                                                     treeNodePtr);
  jam();
  checkBatchComplete(signal, requestPtr);
}

void Dbspj::execSCAN_FRAGREF(Signal *signal) {
  jamEntry();
  const ScanFragRef *ref =
      reinterpret_cast<const ScanFragRef *>(signal->getDataPtr());

  Ptr<ScanFragHandle> scanFragHandlePtr;
  ndbrequire(getGuardedPtr(scanFragHandlePtr, ref->senderData));
  Ptr<TreeNode> treeNodePtr;
  ndbrequire(
      m_treenode_pool.getPtr(treeNodePtr, scanFragHandlePtr.p->m_treeNodePtrI));
  Ptr<Request> requestPtr;
  ndbrequire(m_request_pool.getPtr(requestPtr, treeNodePtr.p->m_requestPtrI));
  ndbassert(
      !requestPtr.p->m_completed_tree_nodes.get(treeNodePtr.p->m_node_no));

  ndbassert(checkRequest(requestPtr));

  DEBUG("execSCAN_FRAGREF"
        << ", node: " << treeNodePtr.p->m_node_no
        << ", request: " << requestPtr.i << ", errorCode: " << ref->errorCode);

  Uint32 sig_len = signal->getLength();
  if (likely(sig_len == ScanFragRef::SignalLength_query)) {
    jam();
    scanFragHandlePtr.p->m_next_ref = ref->senderRef;
  }
  ndbrequire(treeNodePtr.p->m_info &&
             treeNodePtr.p->m_info->m_execSCAN_FRAGREF);
  (this->*(treeNodePtr.p->m_info->m_execSCAN_FRAGREF))(
      signal, requestPtr, treeNodePtr, scanFragHandlePtr);
  jam();
  checkBatchComplete(signal, requestPtr);
}

void Dbspj::execSCAN_HBREP(Signal *signal) {
  jamEntry();

  BlockReference senderRef = signal->senderBlockRef();
  Uint32 senderData = signal->theData[0];
  Uint32 transid1 = signal->theData[1];
  Uint32 transid2 = signal->theData[2];

  Ptr<ScanFragHandle> scanFragHandlePtr;
  ndbrequire(getGuardedPtr(scanFragHandlePtr, senderData));
  Ptr<TreeNode> treeNodePtr;
  ndbrequire(
      m_treenode_pool.getPtr(treeNodePtr, scanFragHandlePtr.p->m_treeNodePtrI));
  Ptr<Request> requestPtr;
  ndbrequire(m_request_pool.getPtr(requestPtr, treeNodePtr.p->m_requestPtrI));
  DEBUG("execSCAN_HBREP"
        << ", node: " << treeNodePtr.p->m_node_no
        << ", request: " << requestPtr.i);

  if (refToMain(scanFragHandlePtr.p->m_next_ref) == V_QUERY) {
    jam();
    /**
     * Since we will send signal below in send_close_scan we need to
     * save the signal data at signal reception since this is used to
     * send SCAN_HBREP to DBTC as well.
     */
    scanFragHandlePtr.p->m_next_ref = senderRef;
    if (scanFragHandlePtr.p->m_state ==
        ScanFragHandle::SFH_SCANNING_WAIT_CLOSE) {
      jam();
      send_close_scan(signal, scanFragHandlePtr, requestPtr);
    }
  }
  Uint32 ref = requestPtr.p->m_senderRef;
  signal->theData[0] = requestPtr.p->m_senderData;
  signal->theData[1] = transid1;
  signal->theData[2] = transid2;
  DEB_SCAN_HB_SEND(
      ("(%u)DBSPJ forward SCAN_HBREP: fromRef=0x%x fromSenderData=%u "
       "toRef=0x%x toSenderData=%u transid=(0x%x,0x%x) request=%u "
       "treeNode=%u scanFragHandle=%u",
       instance(), senderRef, senderData, ref, requestPtr.p->m_senderData,
       transid1, transid2, requestPtr.i, treeNodePtr.p->m_node_no,
       scanFragHandlePtr.i));
  sendSignal(ref, GSN_SCAN_HBREP, signal, 3, JBB);
}

void Dbspj::send_close_scan(Signal *signal, Ptr<ScanFragHandle> fragPtr,
                            Ptr<Request> requestPtr) {
  fragPtr.p->m_state = ScanFragHandle::SFH_WAIT_CLOSE;
  ScanFragNextReq *req = CAST_PTR(ScanFragNextReq, signal->getDataPtrSend());
  req->requestInfo = 0;
  ScanFragNextReq::setCloseFlag(req->requestInfo, 1);
  req->transId1 = requestPtr.p->m_transId[0];
  req->transId2 = requestPtr.p->m_transId[1];
  req->batch_size_rows = 0;
  req->batch_size_bytes = 0;
  req->senderData = fragPtr.i;
  ndbrequire(refToMain(fragPtr.p->m_next_ref) != V_QUERY);
  sendSignal(fragPtr.p->m_next_ref, GSN_SCAN_NEXTREQ, signal,
             ScanFragNextReq::SignalLength, JBB);
}

void Dbspj::execSCAN_FRAGCONF(Signal *signal) {
  jamEntry();

  const ScanFragConf *conf =
      reinterpret_cast<const ScanFragConf *>(signal->getDataPtr());

#ifdef DEBUG_SCAN_FRAGREQ
  g_eventLogger->info("Dbspj::execSCAN_FRAGCONF() receiving SCAN_FRAGCONF ");
  printSCAN_FRAGCONF(stdout, signal->getDataPtrSend(), conf->total_len, DBLQH);
#endif

  if (ERROR_INSERTED(17123)) {
    jam();
    g_eventLogger->info(
        "Dbspj %u : Error insert stalling SCAN_FRAGCONF for 0.5s", instance());
    sendSignalWithDelay(reference(), GSN_SCAN_FRAGCONF, signal, 500,
                        signal->getLength());
    return;
  }

  Ptr<ScanFragHandle> scanFragHandlePtr;
  ndbrequire(getGuardedPtr(scanFragHandlePtr, conf->senderData));
  Ptr<TreeNode> treeNodePtr;
  ndbrequire(
      m_treenode_pool.getPtr(treeNodePtr, scanFragHandlePtr.p->m_treeNodePtrI));
  Ptr<Request> requestPtr;
  ndbrequire(m_request_pool.getPtr(requestPtr, treeNodePtr.p->m_requestPtrI));

  ndbassert(checkRequest(requestPtr));

  DEB_MATCH(("(%u)DBSPJ execSCAN_FRAGCONF: senderData: %u, blockRef: 0x%x",
    instance(), conf->senderData, reference()));

  ndbassert(
      !requestPtr.p->m_completed_tree_nodes.get(treeNodePtr.p->m_node_no) ||
      requestPtr.p->m_state & Request::RS_ABORTING);

  DEB_CTE(("(%u) execSCAN_FRAGCONF: node=%u "
           "T_CTE_SCAN=%d completedRows=%u outstanding=%u",
           instance(), treeNodePtr.p->m_node_no,
           !!(treeNodePtr.p->m_bits & TreeNode::T_CTE_SCAN),
           conf->total_len,
           requestPtr.p->m_outstanding));
  DEBUG("execSCAN_FRAGCONF"
        << ", node: " << treeNodePtr.p->m_node_no
        << ", request: " << requestPtr.i);

  Uint32 sig_len = signal->getLength();
  /**
   * senderRef must be consumed from any length >= SignalLength_query:
   * senders supporting rowsExamined escalate the signal to
   * SignalLength_v2 (senderRef still at its fixed position), so an
   * exact-length match would skip the m_next_ref update and leave a
   * remote query-thread fragment pointing at the V_QUERY placeholder —
   * the next SCAN_NEXTREQ (or an abort in SFH_WAIT_NEXTREQ) then hits
   * ndbrequire(refToMain(m_next_ref) != V_QUERY).  Mirrors DBTC's
   * >= handling in execSCAN_FRAGCONF.
   */
  if (likely(sig_len >= ScanFragConf::SignalLength_query)) {
    jam();
    scanFragHandlePtr.p->m_next_ref = conf->senderRef;
  }
#ifdef SPJ_TRACE_TIME
  treeNodePtr.p->m_scan_fragconf_count++;
  treeNodePtr.p->m_scan_fragconf_len += conf->total_len;
  traceConf(requestPtr, treeNodePtr);
#endif
  ndbrequire(treeNodePtr.p->m_info &&
             treeNodePtr.p->m_info->m_execSCAN_FRAGCONF);
  (this->*(treeNodePtr.p->m_info->m_execSCAN_FRAGCONF))(
      signal, requestPtr, treeNodePtr, scanFragHandlePtr);
  jam();
  checkBatchComplete(signal, requestPtr);
}

void Dbspj::execSCAN_NEXTREQ(Signal *signal) {
  jamEntry();
  const ScanFragNextReq *req = (ScanFragNextReq *)&signal->theData[0];

#ifdef DEBUG_SCAN_FRAGREQ
  DEBUG("Incoming SCAN_NEXTREQ");
  printSCANFRAGNEXTREQ(stdout, &signal->theData[0],
                       ScanFragNextReq::SignalLength, DBLQH);
#endif

  Request key;
  key.m_transId[0] = req->transId1;
  key.m_transId[1] = req->transId2;
  key.m_senderData = req->senderData;

  Ptr<Request> requestPtr;
  if (unlikely(!m_scan_request_hash.find(requestPtr, key))) {
    jam();
    ndbrequire(ScanFragNextReq::getCloseFlag(req->requestInfo));
    return;
  }
  DEBUG("execSCAN_NEXTREQ, request: " << requestPtr.i);

#ifdef SPJ_TRACE_TIME
  const NDB_TICKS now = NdbTick_getCurrentTicks();
  const NDB_TICKS then = requestPtr.p->m_save_time;
  const Uint64 diff = NdbTick_Elapsed(then, now).microSec();
  requestPtr.p->m_sum_waiting += Uint32(diff);
  requestPtr.p->m_save_time = now;
#endif

  ndbassert(checkRequest(requestPtr));

  Uint32 state = requestPtr.p->m_state;
  requestPtr.p->m_state = state & ~Uint32(Request::RS_WAITING);

  do  // Not a loop, allows 'break' to common exit/error handling.
  {
    /**
     * A RS_ABORTED query is a 'toombstone' left behind when a
     * RS_WAITING query was aborted by the failure of another node
     * while its TC lives. This SCAN_NEXTREQ replies with the abort
     * reason and cleans up. (A request whose TC failed is released
     * at once, see cleanup(): no SCAN_NEXTREQ could reach it.)
     */
    if (unlikely(state == Request::RS_ABORTED)) {
      jam();
      break;
    }
    if (unlikely((state & Request::RS_ABORTING) != 0)) {
      /**
       * abort is already in progress...
       *   since RS_WAITING is cleared...it will end this request
       */
      jam();
      break;
    }
    if (ScanFragNextReq::getCloseFlag(
            req->requestInfo))  // Requested close scan
    {
      jam();
      if (ERROR_INSERTED(17533)) {
        jam();
        /* Test hook (NF-1): swallow ONE close from DBTC so that this
         * worker owes DBTC its close reply, which leaves DBTC in
         * CLOSING_SCAN with a reply owed by this node; the test then
         * kills the node. The request is left exactly as it was before
         * the close arrived (waiting for a SCAN_NEXTREQ), so the node
         * kill, or a later real close, cleans it up. */
        CLEAR_ERROR_INSERT_VALUE;
        requestPtr.p->m_state = state;
        g_eventLogger->info(
            "DBSPJ %u: error insert 17533 swallowed the close of request %u "
            "(transid 0x%x 0x%x)",
            instance(), requestPtr.i, req->transId1, req->transId2);
        return;
      }
      abort(signal, requestPtr, 0);  // Stop query, no error
      break;
    }

    ndbrequire((state & Request::RS_WAITING) != 0);
    ndbrequire(requestPtr.p->m_outstanding == 0);

    /**
     * Scroll all relevant cursors...
     */
    Ptr<TreeNode> treeNodePtr;
    Local_TreeNodeCursor_list list(m_treenode_pool,
                                   requestPtr.p->m_cursor_nodes);
    Uint32 cnt_active = 0;

    for (list.first(treeNodePtr); !treeNodePtr.isNull();
         list.next(treeNodePtr)) {
      if (treeNodePtr.p->m_state == TreeNode::TN_ACTIVE) {
        jam();
        DEBUG("SCAN_NEXTREQ on TreeNode: "
              << ", m_node_no: " << treeNodePtr.p->m_node_no
              << ", w/ m_parentPtrI: " << treeNodePtr.p->m_parentPtrI);

        ndbrequire(treeNodePtr.p->m_info != 0 &&
                   treeNodePtr.p->m_info->m_execSCAN_NEXTREQ != 0);
        (this->*(treeNodePtr.p->m_info->m_execSCAN_NEXTREQ))(signal, requestPtr,
                                                             treeNodePtr);
        cnt_active++;
      } else {
        /**
         * Restart any other scans not being 'TN_ACTIVE'
         * (Only effective if 'RT_REPEAT_SCAN_RESULT')
         */
        jam();
        ndbrequire(requestPtr.p->m_bits & Request::RT_REPEAT_SCAN_RESULT);
        DEBUG("Restart TreeNode "
              << ", m_node_no: " << treeNodePtr.p->m_node_no
              << ", w/ m_parentPtrI: " << treeNodePtr.p->m_parentPtrI);

        ndbrequire(treeNodePtr.p->m_info != 0 &&
                   treeNodePtr.p->m_info->m_parent_batch_complete != 0);
        (this->*(treeNodePtr.p->m_info->m_parent_batch_complete))(
            signal, requestPtr, treeNodePtr);
      }
      if (unlikely((requestPtr.p->m_state & Request::RS_ABORTING) != 0)) {
        jam();
        break;
      }
    }  // for all treeNodes in 'm_cursor_nodes'

    /* Expected only a single ACTIVE TreeNode among the cursors */
    ndbrequire(cnt_active == 1 ||
               !(requestPtr.p->m_bits & Request::RT_REPEAT_SCAN_RESULT));
  } while (0);

  // If nothing restarted, or failed, we have to handle completion
  jam();
  checkBatchComplete(signal, requestPtr);
}

void Dbspj::execTRANSID_AI(Signal *signal) {
  if (!assembleFragments(signal)) {
    jam();
    return;
  }
  jamEntry();
  TransIdAI *req = (TransIdAI *)signal->getDataPtr();
  Uint32 ptrI = req->connectPtr;

  Ptr<TreeNode> treeNodePtr;
  ndbrequire(getGuardedPtr(treeNodePtr, ptrI));
  Ptr<Request> requestPtr;
  ndbrequire(m_request_pool.getPtr(requestPtr, treeNodePtr.p->m_requestPtrI));

  ndbassert(checkRequest(requestPtr));
  if (unlikely(
          requestPtr.p->m_completed_tree_nodes.get(treeNodePtr.p->m_node_no))) {
    DEB_CTE(("(%u) execTRANSID_AI: COMPLETED node=%u "
             "completed_nodes=0x%x outstanding=%u state=%u "
             "T_CTE_SCAN=%d T_EXPECT_TRANSID_AI=%d senderRef=0x%x",
             instance(), treeNodePtr.p->m_node_no,
             requestPtr.p->m_completed_tree_nodes.rep.data[0],
             requestPtr.p->m_outstanding,
             requestPtr.p->m_state,
             !!(treeNodePtr.p->m_bits & TreeNode::T_CTE_SCAN),
             !!(treeNodePtr.p->m_bits & TreeNode::T_EXPECT_TRANSID_AI),
             signal->getSendersBlockRef()));
  }
  ndbassert(
      !requestPtr.p->m_completed_tree_nodes.get(treeNodePtr.p->m_node_no));

  /**
   * Unexpected TRANSID_AI: node didn't request any column reads.
   * This happens for dead sibling nodes in aggregation queries — nodes
   * not on the aggregation path with no children and no user projection.
   * DBLQH still sends TRANSID_AI for the lookup, but lookup_send()
   * didn't count it in m_outstanding. Consume without processing to
   * avoid m_outstanding underflow. LQHKEYCONF/SCAN_FRAGCONF handles
   * the expected count.
   */
  if (unlikely(
          !(treeNodePtr.p->m_bits & TreeNode::T_EXPECT_TRANSID_AI))) {
    jam();
    DEB_TRANSID_AI(("(%u) unexpected execTRANSID_AI node: %u, requestPtrI: %u"
                    ", bits: 0x%x",
      instance(),
      treeNodePtr.p->m_node_no,
      requestPtr.i,
      treeNodePtr.p->m_bits));
    if (signal->getNoOfSections() > 0) {
      SectionHandle handle(this, signal);
      releaseSections(handle);
    }
    return;
  }

  DEB_TRANSID_AI_DETAIL(("(%u) execTRANSID_AI node: %u, requestPtrI: %u",
    instance(), treeNodePtr.p->m_node_no, requestPtr.i));
  DEBUG("execTRANSID_AI"
        << ", node: " << treeNodePtr.p->m_node_no
        << ", request: " << requestPtr.i);

  /**
   * Copy the received row in SegmentedSection memory into Linear memory.
   */
  LinearSectionPtr linearPtr;
  if (signal->getNoOfSections() == 0)  // Short signal
  {
    jamDebug();
    ndbrequire(signal->getLength() >= TransIdAI::HeaderLength);
    memcpy(m_buffer1, &signal->theData[TransIdAI::HeaderLength],
           4 * (signal->getLength() - TransIdAI::HeaderLength));
    linearPtr.p = m_buffer1;
    linearPtr.sz = signal->getLength() - TransIdAI::HeaderLength;
  } else {
    jamDebug();
    SegmentedSectionPtr dataPtr;
    SectionHandle handle(this, signal);
    ndbrequire(handle.getSection(dataPtr, 0));

    // Use the Dbspj::m_buffer1[] as temporary Linear storage for row.
    static_assert(sizeof(m_buffer1) >=
                      4 * (MAX_ATTRIBUTES_IN_TABLE + MAX_TUPLE_SIZE_IN_WORDS),
                  "Dbspj::m_buffer1[] too small");
    copy(m_buffer1, dataPtr);
    linearPtr.p = m_buffer1;
    linearPtr.sz = dataPtr.sz;
    releaseSections(handle);
    DEB_TRANSID_AI_DETAIL(("(%u) Dbspj::TRANSID_AI: len: %u",
      instance(), dataPtr.sz));
  }
  jamDataDebug(linearPtr.sz);

#ifdef DEBUG_TRANSID_AI
  if (linearPtr.sz >= 4) {
    const Uint32 markerId = linearPtr.p[0] >> 16;
    if (markerId == AttributeHeader::AGG_RESULT ||
        markerId == AttributeHeader::AGG_CHAR_RESULT) {
      const Uint32 nGbCols = linearPtr.p[1] >> 16;
      const Uint32 nAggResults = linearPtr.p[1] & 0xFFFF;
      const Uint32 nRows = linearPtr.p[2];
      const Uint32 keyLen = linearPtr.p[3] >> 16;
      const Uint32 valLen = linearPtr.p[3] & 0xFFFF;
      const Uint32 keyWords = (keyLen + 3) >> 2;
      const Uint32 key0 =
          (keyWords > 0 && linearPtr.sz > 4) ? linearPtr.p[4] : 0;
      const Uint32 key1 =
          (keyWords > 1 && linearPtr.sz > 5) ? linearPtr.p[5] : 0;

      DEB_TRANSID_AI(("(%u) DBSPJ recv AGG TRANSID_AI: senderRef=0x%x "
                      "connectPtr=%u node=%u requestPtrI=%u marker=%u "
                      "nRows=%u nGbCols=%u nAggResults=%u keyLen=%u "
                      "valLen=%u keyWords=%u key[0]=0x%x key[1]=0x%x "
                      "state=%u outstanding=%u completed=0x%x bits=0x%x",
        instance(),
        signal->getSendersBlockRef(),
        ptrI,
        treeNodePtr.p->m_node_no,
        requestPtr.i,
        markerId,
        nRows,
        nGbCols,
        nAggResults,
        keyLen,
        valLen,
        keyWords,
        key0,
        key1,
        requestPtr.p->m_state,
        requestPtr.p->m_outstanding,
        requestPtr.p->m_completed_tree_nodes.rep.data[0],
        treeNodePtr.p->m_bits));
    }
  }
#endif

#if defined(DEBUG_LQHKEYREQ) || defined(DEBUG_SCAN_FRAGREQ)
  printf("execTRANSID_AI: ");
  for (Uint32 i = 0; i < linearPtr.sz; i++) printf("0x%.8x ", linearPtr.p[i]);
  printf("\n");
#endif

  /**
   * Register signal as arrived.
   */
  ndbassert(treeNodePtr.p->m_info && treeNodePtr.p->m_info->m_countSignal);
  (this->*(treeNodePtr.p->m_info->m_countSignal))(signal, requestPtr,
                                                  treeNodePtr, 1);

  handleReceivedRow(signal, requestPtr, treeNodePtr, linearPtr,
                    signal->getSendersBlockRef());

  /**
   * When TreeNode is completed we might have to reply, or
   * resume other parts of the request.
   */
  if (requestPtr.p->m_completed_tree_nodes.get(treeNodePtr.p->m_node_no)) {
    jam();
    // Inject null rows for unmatched parents of aggregate ancestor nodes
    if (treeNodePtr.p->isLookup()) {
      Uint32 err = handleAggAncestorComplete(
          signal, requestPtr, treeNodePtr);
      if (unlikely(err != 0)) {
        // This TRANSID_AI may have been the last outstanding signal (R-8)
        abortAndCheckBatchComplete(signal, requestPtr, err);
        return;
      }
    }
    handleTreeNodeComplete(signal, requestPtr, treeNodePtr);
    if ((treeNodePtr.p->m_bits & TreeNode::T_AGGREGATE_ANCESTOR) &&
        treeNodePtr.p->isScan()) {
      // The last row of a scan batch arrived after its SCAN_FRAGCONF (E-3)
      Uint32 err = handleAggScanBatchComplete(signal, requestPtr,
                                              treeNodePtr);
      if (unlikely(err != 0)) {
        abortAndCheckBatchComplete(signal, requestPtr, err);
        return;
      }
    }
  }

  jam();
  checkBatchComplete(signal, requestPtr);
}

/**
 * The per-row part of execTRANSID_AI (Dbspj.hpp).  The row is in linear
 * memory, m_buffer1, and its signal(s) are already counted, or, for the
 * rows of a batch reply (cte_lookup_batch_rows), will be counted once
 * after the last row.
 */
void Dbspj::handleReceivedRow(Signal *signal, Ptr<Request> requestPtr,
                              Ptr<TreeNode> treeNodePtr,
                              LinearSectionPtr linearPtr, Uint32 senderRef) {
  /**
   * build easy-access-array for row
   */
  Uint32 tmp[2 + MAX_ATTRIBUTES_IN_TABLE];
  RowPtr::Header *header = CAST_PTR(RowPtr::Header, &tmp[0]);

  Uint32 cnt = buildRowHeader(header, linearPtr, NDB_ARRAY_SIZE(tmp) - 1);

  struct RowPtr row;
  row.m_matched = nullptr;
  row.m_src_node_ptrI = treeNodePtr.i;
  row.m_row_data.m_header = header;
  row.m_row_data.m_data = linearPtr.p;

  jamDebug();
  jamDataDebug(cnt);
  getCorrelationData(row.m_row_data, cnt - 1, row.m_src_correlation);
  DEB_MATCH(("(%u)DBSPJ execTRANSID_AI: reqPtrI: %u, node=%u corr=0x%x"
             ",isScan=%u, data: len: %u, [0x%x,0x%x,0x%x,0x%x,0x%x]",
             instance(),
             requestPtr.i,
             treeNodePtr.p->m_node_no,
             row.m_src_correlation,
             treeNodePtr.p->isScan(),
             linearPtr.sz,
             linearPtr.p[0],
             linearPtr.p[1],
             linearPtr.p[2],
             linearPtr.p[3],
             linearPtr.p[4]));

  do  // Dummy loop to allow 'break' into error handling
  {
    if (unlikely(requestPtr.p->m_state & Request::RS_ABORTING)) {
      jam();
      break;
    }

    // Set 'matched' bit in previous scan ancestors
    if ((requestPtr.p->m_bits &
         (Request::RT_MULTI_SCAN | Request::RT_AGG_ANCESTOR_MATCH)) != 0) {
      RowPtr scanAncestorRow(row);
      Uint32 scanAncestorPtrI = treeNodePtr.p->m_scanAncestorPtrI;
      while (scanAncestorPtrI != RNIL)  // or 'break' below
      {
        jam();
        Ptr<TreeNode> scanAncestorPtr;
        ndbrequire(m_treenode_pool.getPtr(scanAncestorPtr, scanAncestorPtrI));
        if ((scanAncestorPtr.p->m_bits & TreeNode::T_BUFFER_MATCH) == 0) {
          jam();
          break;
        }

        DEB_MATCH(("(%u)DBSPJ execTRANSID_AI: set matched bit on "
                   "scanAncestor node=%u rowId=%u for node=%u",
                   instance(),
                   scanAncestorPtr.p->m_node_no,
                   (scanAncestorRow.m_src_correlation >> 16),
                   treeNodePtr.p->m_node_no));
        getBufferedRow(scanAncestorPtr,
                       (scanAncestorRow.m_src_correlation >> 16),
                       &scanAncestorRow);

        if (scanAncestorRow.m_matched->get(treeNodePtr.p->m_node_no)) {
          jam();
          break;
        }
        scanAncestorRow.m_matched->set(treeNodePtr.p->m_node_no);
        scanAncestorPtrI = scanAncestorPtr.p->m_scanAncestorPtrI;
      }  // while
    }    // RT_MULTI_SCAN

    const bool isCongested =
        treeNodePtr.p->m_bits & TreeNode::T_CHK_CONGESTION &&
        requestPtr.p->m_outstanding >= highlyCongestedLimit();

    /**
     * Buffer the row if either decided by execution plan, or needed by
     * congestion control logic.
     */
    if (treeNodePtr.p->m_bits & TreeNode::T_BUFFER_ANY || isCongested) {
      jam();
      DEBUG("Need to storeRow"
            << ", node: " << treeNodePtr.p->m_node_no);

      if (ERROR_INSERTED(17120) ||
          (ERROR_INSERTED(17121) && treeNodePtr.p->m_parentPtrI != RNIL) ||
          (ERROR_INSERTED(17122) && refToNode(senderRef) != getOwnNodeId())) {
        jam();
        CLEAR_ERROR_INSERT_VALUE;
        abort(signal, requestPtr, DbspjErr::OutOfRowMemory);
        break;
      }

      const Uint32 err = storeRow(treeNodePtr, row);
      if (unlikely(err != 0)) {
        jam();
        abort(signal, requestPtr, err);
        break;
      }
    }

    if (isCongested) {
      jam();
      DEBUG("Congested, store correlation-id for row"
            << ", node: " << treeNodePtr.p->m_node_no);

      /**
       * Append correlation values of congested operations being deferred
       * to a list / fifo. Upon resume, we will then be able to
       * relocate all BUFFER'ed rows for which to resume operations.
       */
      bool appended;
      {
        // Need an own scope for correlation_list, as ::lookup_abort() will
        // also construct such a list. Such nested usage is not allowed.
        LocalArenaPool<DataBufferSegment<14>> pool(treeNodePtr.p->m_batchArena,
                                                   m_dependency_map_pool);
        Local_correlation_list correlations(
            pool, treeNodePtr.p->m_deferred.m_correlations);
        appended = correlations.append(&row.m_src_correlation, 1);
      }
      if (unlikely(!appended)) {
        jam();
        abort(signal, requestPtr, DbspjErr::OutOfQueryMemory);
        break;
      }
      // Setting TreeNode as suspended will trigger later resumeCongestedNodes()
      requestPtr.p->m_suspended_tree_nodes.set(treeNodePtr.p->m_node_no);
      break;  // -> Don't startNextNodes()
    }

    // Submit operations to next-TreeNodes to be executed after 'this'
    startNextNodes(signal, requestPtr, treeNodePtr, row);
  } while (0);
}

/**
 * Store the row(if T_BUFFER_ROW), or possibly only its correlationId, together
 * with:
 *  - The RowPtr::Header, describing the row
 *  - The 'Match' bitmask, if 'T_BUFFER_MATCH'
 *
 *  ----------------------------------
 *  | 'Match'-mask (1xUint32)        |  (present if T_BUFFER_MATCH)
 *  +--------------------------------+
 *  | RowPtr::Header::m_len          |  Size of Header array
 *  | RowPtr::Header::m_offset[]     |  Variable size array
 *  | ... more offsets ...           |
 *  | ... m_offfset[len-1]           |  Last offset is always 'corrId offset'
 *  +--------------------------------+
 *  | The row, or only its corrId    |  Row as described by Header
 *  | .. variable sized....          |
 *  ----------------------------------
 */
Uint32 Dbspj::storeRow(Ptr<TreeNode> treeNodePtr, const RowPtr &row) {
  RowCollection &collection = treeNodePtr.p->m_rows;
  Uint32 datalen;
  const RowPtr::Header *headptr;
  Uint32 headlen;

  Uint32 tmpHeader[2];
  if (treeNodePtr.p->m_bits &
      (TreeNode::T_BUFFER_ROW | TreeNode::T_CHK_CONGESTION)) {
    headptr = row.m_row_data.m_header;
    headlen = 1 + headptr->m_len;
    datalen = headptr->m_offset[headptr->m_len - 1] + 2;
  } else {
    // Build a header for only the 1-word correlation
    RowPtr::Header *header = CAST_PTR(RowPtr::Header, &tmpHeader[0]);
    header->m_len = 1;
    header->m_offset[0] = 0;
    headptr = header;
    headlen = 2;  // sizeof(m_len + m_offset[0])

    // 2 words: AttributeHeader + CorrelationId
    datalen = 2;
  }

  /**
   * Rows might be stored at an offset within the collection.
   * Calculate size to allocate for buffer.
   */
  const Uint32 offset = collection.rowOffset();
  const Uint32 matchlen =
      (treeNodePtr.p->m_bits & TreeNode::T_BUFFER_MATCH) ? 1 : 0;
  const Uint32 totlen = offset + matchlen + headlen + datalen;

  RowRef ref;
  Uint32 *dstptr = stackAlloc(*collection.m_base.m_rowBuffer, ref, totlen);
  if (unlikely(dstptr == NULL)) {
    jam();
    return DbspjErr::OutOfRowMemory;
  }
  Uint32 *const saved_dstptr = dstptr;
  dstptr += offset;

  // Insert 'MATCH', Header and 'ROW'/correlationId as specified
  if (matchlen > 0) {
    TreeNodeBitMask matched(treeNodePtr.p->m_dependencies);
    matched.set(treeNodePtr.p->m_node_no);
    memcpy(dstptr, &matched, sizeof(matched));
    dstptr++;
  }

  memcpy(dstptr, headptr, 4 * headlen);
  dstptr += headlen;

  if (treeNodePtr.p->m_bits &
      (TreeNode::T_BUFFER_ROW | TreeNode::T_CHK_CONGESTION)) {
    // Store entire row, include correlationId (last column)
    memcpy(dstptr, row.m_row_data.m_data, 4 * datalen);
  } else {
    // Store only the correlation-id if not 'BUFFER_ROW':
    const RowPtr::Header *header = row.m_row_data.m_header;
    const Uint32 pos = header->m_offset[header->m_len - 1];
    memcpy(dstptr, row.m_row_data.m_data + pos, 4 * datalen);
  }

  /**
   * Register row in a list or a correlationId searchable 'map'
   * Note that add_to_xxx may relocate entire memory area which
   * 'dstptr' referred, so it is not safe to use 'dstptr' *after*
   * the add_to_* below.
   */
  if (collection.m_type == RowCollection::COLLECTION_LIST) {
    NullRowRef.copyto_link(saved_dstptr);  // Null terminate list...
    add_to_list(collection.m_list, ref);
  } else {
    Uint32 error = add_to_map(collection.m_map, row.m_src_correlation, ref);
    if (unlikely(error)) return error;
  }

  return 0;
}

void Dbspj::setupRowPtr(Ptr<TreeNode> treeNodePtr, RowPtr &row,
                        const Uint32 *src) {
  ndbassert(src != NULL);
  const Uint32 offset = treeNodePtr.p->m_rows.rowOffset();
  const Uint32 matchlen =
      (treeNodePtr.p->m_bits & TreeNode::T_BUFFER_MATCH) ? 1 : 0;
  const RowPtr::Header *headptr = (RowPtr::Header *)(src + offset + matchlen);
  const Uint32 headlen = 1 + headptr->m_len;

  // Setup row, containing either entire row or only the correlationId.
  row.m_row_data.m_header = headptr;
  row.m_row_data.m_data = (Uint32 *)headptr + headlen;

  if (treeNodePtr.p->m_bits & TreeNode::T_BUFFER_MATCH) {
    row.m_matched = (TreeNodeBitMask *)(src + offset);
  } else {
    row.m_matched = NULL;
  }
}

void Dbspj::add_to_list(SLFifoRowList &list, RowRef rowref) {
  if (list.isNull()) {
    jam();
    list.m_first_row_page_id = rowref.m_page_id;
    list.m_first_row_page_pos = rowref.m_page_pos;
  } else {
    jam();
    /**
     * add last to list
     */
    RowRef last;
    last.m_page_id = list.m_last_row_page_id;
    last.m_page_pos = list.m_last_row_page_pos;
    Uint32 *const rowptr = get_row_ptr(last);
    rowref.copyto_link(rowptr);
  }

  list.m_last_row_page_id = rowref.m_page_id;
  list.m_last_row_page_pos = rowref.m_page_pos;
}

Uint32 *Dbspj::get_row_ptr(RowRef pos) {
  Ptr<RowPage> ptr;
  ndbrequire(m_page_pool.getPtr(ptr, pos.m_page_id));
  return ptr.p->m_data + pos.m_page_pos;
}

inline bool Dbspj::first(const SLFifoRowList &list,
                         SLFifoRowListIterator &iter) {
  if (list.isNull()) {
    jam();
    iter.setNull();
    return false;
  }

  iter.m_ref.m_page_id = list.m_first_row_page_id;
  iter.m_ref.m_page_pos = list.m_first_row_page_pos;
  iter.m_row_ptr = get_row_ptr(iter.m_ref);
  return true;
}

inline bool Dbspj::next(SLFifoRowListIterator &iter) {
  iter.m_ref.assign_from_link(iter.m_row_ptr);
  if (iter.m_ref.isNull()) {
    jam();
    return false;
  }
  iter.m_row_ptr = get_row_ptr(iter.m_ref);
  return true;
}

Uint32 Dbspj::add_to_map(RowMap &map, Uint32 corrVal, RowRef rowref) {
  Uint32 *mapptr;
  if (unlikely(map.isNull())) {
    jam();
    ndbassert(map.m_size > 0);
    ndbassert(map.m_rowBuffer != NULL);

    Uint32 sz16 = RowMap::MAP_SIZE_PER_REF_16 * map.m_size;
    Uint32 sz32 = (sz16 + 1) / 2;
    RowRef ref;
    mapptr = stackAlloc(*map.m_rowBuffer, ref, sz32);
    if (unlikely(mapptr == nullptr)) {
      jam();
      return DbspjErr::OutOfRowMemory;
    }
    map.assign(ref);
    map.m_elements = 0;
    map.clear(mapptr);
  } else {
    RowRef ref;
    map.copyto(ref);
    mapptr = get_row_ptr(ref);
  }

  Uint32 pos = corrVal & 0xFFFF;
  ndbrequire(pos < map.m_size);
  ndbrequire(map.m_elements < map.m_size);

  if (false) {
    /**
     * Check that *pos* is empty
     */
    RowRef check;
    map.load(mapptr, pos, check);
    ndbrequire(check.m_page_pos == 0xFFFF);
  }

  map.store(mapptr, pos, rowref);
  return 0;
}

inline bool Dbspj::first(const RowMap &map, RowMapIterator &iter) {
  if (map.isNull()) {
    jam();
    iter.setNull();
    return false;
  }

  iter.m_map_ptr = get_row_ptr(map.m_map_ref);
  iter.m_size = map.m_size;

  Uint32 pos = 0;
  while (RowMap::isNull(iter.m_map_ptr, pos) && pos < iter.m_size) pos++;

  if (pos == iter.m_size) {
    jam();
    iter.setNull();
    return false;
  }
  RowMap::load(iter.m_map_ptr, pos, iter.m_ref);
  iter.m_element_no = pos;
  iter.m_row_ptr = get_row_ptr(iter.m_ref);
  return true;
}

inline bool Dbspj::next(RowMapIterator &iter) {
  Uint32 pos = iter.m_element_no + 1;
  while (RowMap::isNull(iter.m_map_ptr, pos) && pos < iter.m_size) pos++;

  if (pos == iter.m_size) {
    jam();
    iter.setNull();
    return false;
  }
  RowMap::load(iter.m_map_ptr, pos, iter.m_ref);
  iter.m_element_no = pos;
  iter.m_row_ptr = get_row_ptr(iter.m_ref);
  return true;
}

bool Dbspj::first(const RowCollection &collection, RowIterator &iter) {
  iter.m_type = collection.m_type;
  if (iter.m_type == RowCollection::COLLECTION_LIST) {
    jam();
    return first(collection.m_list, iter.m_list);
  } else {
    jam();
    ndbassert(iter.m_type == RowCollection::COLLECTION_MAP);
    return first(collection.m_map, iter.m_map);
  }
}

bool Dbspj::next(RowIterator &iter) {
  if (iter.m_type == RowCollection::COLLECTION_LIST) {
    jam();
    return next(iter.m_list);
  } else {
    jam();
    ndbassert(iter.m_type == RowCollection::COLLECTION_MAP);
    return next(iter.m_map);
  }
}

inline Uint32 *Dbspj::stackAlloc(RowBuffer &buffer, RowRef &dst, Uint32 sz) {
  Ptr<RowPage> ptr;
  Local_RowPage_fifo list(m_page_pool, buffer.m_page_list);

  Uint32 pos = buffer.m_stack_pos;
  static const Uint32 SIZE = RowPage::SIZE;
  if (unlikely(list.isEmpty() || (pos + sz) > SIZE)) {
    jam();
    bool ret = allocPage(ptr);
    if (unlikely(ret == false)) {
      jam();
      return 0;
    }

    pos = 0;
    list.addLast(ptr);
  } else {
    list.last(ptr);
  }

  dst.m_page_id = ptr.i;
  dst.m_page_pos = pos;
  buffer.m_stack_pos = pos + sz;
  return ptr.p->m_data + pos;
}

bool Dbspj::allocPage(Ptr<RowPage> &ptr) {
  if (m_free_page_list.isEmpty()) {
    jam();
    if (ERROR_INSERTED_CLEAR(17003)) {
      jam();
      g_eventLogger->info(
          "Injecting failed '::allocPage', error 17003 at line %d file %s",
          __LINE__, __FILE__);
      return false;
    }
    ptr.p = (RowPage *)m_ctx.m_mm.alloc_page(RT_SPJ_DATABUFFER, &ptr.i,
                                             Ndbd_mem_manager::NDB_ZONE_LE_32);
    if (unlikely(ptr.p == nullptr)) {
      jam();
      return false;
    }
    m_allocedPages++;
  } else {
    jam();
    Local_RowPage_list list(m_page_pool, m_free_page_list);
    const bool ret = list.removeFirst(ptr);
    ndbrequire(ret);
  }
  const Uint32 usedPages = getUsedPages();
  if (usedPages > m_maxUsedPages) m_maxUsedPages = usedPages;
  return true;
}

/* Release all pages allocated to this RowBuffer */
void Dbspj::releasePages(RowBuffer &rowBuffer) {
  Local_RowPage_list list(m_page_pool, m_free_page_list);
  list.prependList(rowBuffer.m_page_list);
  rowBuffer.reset();
}

void Dbspj::releaseGlobal(Signal *signal) {
  // Add to statistics the max number of pages used in last 10/100ms-periode
  if (signal->theData[1] == 0) {
    m_usedPagesStat.update(m_maxUsedPages);
    m_maxUsedPages = getUsedPages();
  }

  // Get the upper 95 percentile of max pages being used
  const double used_mean = m_usedPagesStat.getMean();
  const double used_upper95 = used_mean + 2 * m_usedPagesStat.getStdDev();

  // Free excess pages if any such held in the m_free_page_list
  int cnt = 0;
  Local_RowPage_list free_list(m_page_pool, m_free_page_list);
  while (m_allocedPages > used_upper95 && !free_list.isEmpty()) {
    if (++cnt > 16)  // Take realtime break
    {
      jam();
      signal->theData[0] = 0;  // 0 -> releaseGlobal()
      signal->theData[1] = 1;  // 1 -> Continue release without new sample
      sendSignal(reference(), GSN_CONTINUEB, signal, 2, JBB);
      return;
    }
    Ptr<RowPage> ptr;
    free_list.removeFirst(ptr);
    m_ctx.m_mm.release_page(RT_SPJ_DATABUFFER, ptr.i);
    m_allocedPages--;
  }

  // If there are many free_pages, we want the sample+release to happen faster
  const Uint32 delay = free_list.getCount() > 16 ? 10 : 100;
  signal->theData[0] = 0;  // 0 -> releaseGlobal()
  signal->theData[1] = 0;  // 0 -> Take new UsedPages sample after 'delay'
  sendSignalWithDelay(reference(), GSN_CONTINUEB, signal, delay, 2);
}

Uint32 Dbspj::checkTableError(Ptr<TreeNode> treeNodePtr) const {
  jam();
  if (treeNodePtr.p->m_tableOrIndexId >= c_tabrecFilesize) {
    jam();
    ndbassert(c_tabrecFilesize > 0);
    return DbspjErr::NoSuchTable;
  }

  TableRecordPtr tablePtr;
  tablePtr.i = treeNodePtr.p->m_tableOrIndexId;
  ptrAss(tablePtr, m_tableRecord);
  Uint32 err = tablePtr.p->checkTableError(treeNodePtr.p->m_schemaVersion);
  if (unlikely(err)) {
    DEBUG_DICT("Dbsp::checkTableError"
               << ", m_node_no: " << treeNodePtr.p->m_node_no
               << ", tableOrIndexId: " << treeNodePtr.p->m_tableOrIndexId
               << ", error: " << err);
  }
  if (ERROR_INSERTED(17520) || (ERROR_INSERTED(17521) && (rand() % 7) == 0)) {
    jam();
    CLEAR_ERROR_INSERT_VALUE;
    g_eventLogger->info(
        "::checkTableError, injecting NoSuchTable error at line %d file %s",
        __LINE__, __FILE__);
    return DbspjErr::NoSuchTable;
  }
  return err;
}

#ifdef SPJ_TRACE_TIME
/**
 * Request timeline for SPJ_TRACE_TIME: the microseconds since DBSPJ
 * received the request, and for each tree node when it first sent and
 * when it first and last received a CONF. Printed with the node's
 * counters when the request completes (sendConf).
 */
Uint32 Dbspj::traceElapsedUs(Ptr<Request> requestPtr) const {
  const NDB_TICKS now = NdbTick_getCurrentTicks();
  return Uint32(NdbTick_Elapsed(requestPtr.p->m_trace_start, now).microSec());
}

void Dbspj::traceSend(Ptr<Request> requestPtr, Ptr<TreeNode> treeNodePtr) {
  if (treeNodePtr.p->m_trace_first_send_us == ~Uint32(0)) {
    treeNodePtr.p->m_trace_first_send_us = traceElapsedUs(requestPtr);
  }
}

void Dbspj::traceConf(Ptr<Request> requestPtr, Ptr<TreeNode> treeNodePtr) {
  const Uint32 us = traceElapsedUs(requestPtr);
  if (treeNodePtr.p->m_trace_first_conf_us == ~Uint32(0)) {
    treeNodePtr.p->m_trace_first_conf_us = us;
  }
  treeNodePtr.p->m_trace_last_conf_us = us;
}
#endif

void Dbspj::dumpScanFragHandle(Ptr<ScanFragHandle> fragPtr) const {
  jam();

  g_eventLogger->info(
      "DBSPJ %u :         SFH fragid %u state %u ref 0x%x "
      "rangePtr 0x%x",
      instance(), fragPtr.p->m_fragId, fragPtr.p->m_state, fragPtr.p->m_ref,
      fragPtr.p->m_rangePtrI);
}

void Dbspj::dumpNodeCommon(const Ptr<TreeNode> treeNodePtr) const {
  jam();

  g_eventLogger->info(
      "DBSPJ %u :     TreeNode (%u) (0x%x:%p) state %u bits 0x%x "
      "tableid %u schVer 0x%x",
      instance(), treeNodePtr.p->m_node_no, treeNodePtr.i, treeNodePtr.p,
      treeNodePtr.p->m_state, treeNodePtr.p->m_bits,
      treeNodePtr.p->m_tableOrIndexId, treeNodePtr.p->m_schemaVersion);
  g_eventLogger->info(
      "DBSPJ %u :     TreeNode (%u) ptableId %u ref 0x%x "
      "correlation %u parentPtrI 0x%x",
      instance(), treeNodePtr.p->m_node_no, treeNodePtr.p->m_primaryTableId,
      treeNodePtr.p->m_send.m_ref, treeNodePtr.p->m_send.m_correlation,
      treeNodePtr.p->m_parentPtrI);
}

void Dbspj::dumpRequest(const char *reason, const Ptr<Request> requestPtr) {
  jam();

  /* TODO Add to DUMP_STATE_ORD */

  g_eventLogger->info("DBSPJ %u : Dumping request (0x%x:%p) due to %s.",
                      instance(), requestPtr.i, requestPtr.p, reason);

  g_eventLogger->info(
      "DBSPJ %u :   Request state %u bits 0x%x errCode %u "
      "senderRef 0x%x rootFragId %u",
      instance(), requestPtr.p->m_state, requestPtr.p->m_bits,
      requestPtr.p->m_errCode, requestPtr.p->m_senderRef,
      requestPtr.p->m_rootFragId);

  g_eventLogger->info(
      "DBSPJ %u :   Request transid (0x%x 0x%x) node_cnt %u "
      "active_cnt %u m_outstanding %u",
      instance(), requestPtr.p->m_transId[0], requestPtr.p->m_transId[1],
      requestPtr.p->m_node_cnt, requestPtr.p->m_cnt_active,
      requestPtr.p->m_outstanding);

  /* Iterate over request's nodes */
  {
    Ptr<TreeNode> treeNodePtr;
    Local_TreeNode_list list(m_treenode_pool, requestPtr.p->m_nodes);
    for (list.first(treeNodePtr); !treeNodePtr.isNull();
         list.next(treeNodePtr)) {
      jam();
      ndbrequire(treeNodePtr.p->m_info != NULL);

      dumpNodeCommon(treeNodePtr);

      if (treeNodePtr.p->m_info->m_dumpNode != NULL) {
        jam();
        (this->*(treeNodePtr.p->m_info->m_dumpNode))(requestPtr, treeNodePtr);
      }
    }
  }

  g_eventLogger->info("DBSPJ %u : Finished dumping request (%u:%p)", instance(),
                      requestPtr.i, requestPtr.p);
}

void Dbspj::getBufferedRow(const Ptr<TreeNode> treeNodePtr, Uint32 rowId,
                           RowPtr *row) {
  DEBUG("getBufferedRow, node no: " << treeNodePtr.p->m_node_no
                                    << ", rowId: " << rowId);
  ndbassert(treeNodePtr.p->m_bits & TreeNode::T_BUFFER_ANY);

  // Set up RowPtr & RowRef for this parent row
  RowRef ref;
  ndbassert(treeNodePtr.p->m_rows.m_type == RowCollection::COLLECTION_MAP);
  treeNodePtr.p->m_rows.m_map.copyto(ref);
  const Uint32 *const mapptr = get_row_ptr(ref);

  // Relocate parent row from correlation value.
  treeNodePtr.p->m_rows.m_map.load(mapptr, rowId, ref);
  const Uint32 *const rowptr = get_row_ptr(ref);

  RowPtr _row;
  _row.m_src_node_ptrI = treeNodePtr.i;
  setupRowPtr(treeNodePtr, _row, rowptr);

  getCorrelationData(_row.m_row_data, _row.m_row_data.m_header->m_len - 1,
                     _row.m_src_correlation);
  *row = _row;
}

/**
 * resumeBufferedNode() -  Resume the execution from the specified TreeNode
 *
 * All preceding node which we depends on, has completed their
 * batches. The returned result rows from our parent node has
 * been buffered, and the match-bitmap in our scanAncestor(s)
 * are set up.
 *
 * Iterate through all our buffered parent result rows, check their
 * 'match' vs the dependencies, and submit request for the
 * qualifying rows.
 */
void Dbspj::resumeBufferedNode(Signal *signal, Ptr<Request> requestPtr,
                               Ptr<TreeNode> treeNodePtr) {
  Ptr<TreeNode> parentPtr;
  ndbrequire(m_treenode_pool.getPtr(parentPtr, treeNodePtr.p->m_parentPtrI));
  ndbassert(treeNodePtr.p->m_resumeEvents & TreeNode::TN_RESUME_NODE);
  ndbassert(parentPtr.p->m_bits & TreeNode::T_BUFFER_ROW);

  int total = 0, skipped = 0;
  RowIterator iter;
  for (first(parentPtr.p->m_rows, iter); !iter.isNull(); next(iter)) {
    RowPtr parentRow;
    jam();
    total++;

    parentRow.m_src_node_ptrI = treeNodePtr.p->m_parentPtrI;
    setupRowPtr(parentPtr, parentRow, iter.m_base.m_row_ptr);

    getCorrelationData(parentRow.m_row_data,
                       parentRow.m_row_data.m_header->m_len - 1,
                       parentRow.m_src_correlation);

    // Need to consult the Scan-ancestor(s) to determine if
    // INNER_JOIN matches were found for all of our predecessors
    Ptr<TreeNode> scanAncestorPtr(parentPtr);
    RowPtr scanAncestorRow(parentRow);
    if (treeNodePtr.p->m_parentPtrI != treeNodePtr.p->m_scanAncestorPtrI) {
      jam();
      ndbrequire(m_treenode_pool.getPtr(scanAncestorPtr,
                                        treeNodePtr.p->m_scanAncestorPtrI));
      getBufferedRow(scanAncestorPtr, (parentRow.m_src_correlation >> 16),
                     &scanAncestorRow);
    }

    while (true) {
      TreeNodeBitMask required_matches(treeNodePtr.p->m_dependencies);
      required_matches.bitAND(scanAncestorPtr.p->m_coverage);

      if (!scanAncestorRow.m_matched->contains(required_matches)) {
        DEBUG("parentRow-join SKIPPED");
        skipped++;
        break;
      }

      if (scanAncestorPtr.p->m_coverage.contains(
              treeNodePtr.p->m_dependencies)) {
        jam();
        goto row_accepted;
      }

      // Has to consult grand-ancestors to verify their matches.
      ndbrequire(m_treenode_pool.getPtr(scanAncestorPtr,
                                        scanAncestorPtr.p->m_scanAncestorPtrI));

      if ((scanAncestorPtr.p->m_bits & TreeNode::T_BUFFER_MATCH) == 0) {
        jam();
        goto row_accepted;
      }

      getBufferedRow(scanAncestorPtr, (scanAncestorRow.m_src_correlation >> 16),
                     &scanAncestorRow);
    }
    continue;  // Row skipped, didn't 'match' dependent INNER-join -> next row

  row_accepted:
    ndbassert(treeNodePtr.p->m_info != NULL);
    ndbassert(treeNodePtr.p->m_info->m_parent_row != NULL);
    (this->*(treeNodePtr.p->m_info->m_parent_row))(signal, requestPtr,
                                                   treeNodePtr, parentRow);
  }

  DEBUG("resumeBufferedNode: #buffered rows: " << total
                                               << ", skipped: " << skipped);
}

/**
 * END - MODULE GENERIC
 */

void Dbspj::resumeCongestedNode(Signal *signal, Ptr<Request> requestPtr,
                                Ptr<TreeNode> scanAncestorPtr) {
  DEBUG("resumeCongestedNode, from scanAncestor: "
        << scanAncestorPtr.p->m_node_no);

  ndbassert(scanAncestorPtr.p->isScan());
  ndbassert(scanAncestorPtr.p->m_bits & TreeNode::T_CHK_CONGESTION);
  ndbassert(
      requestPtr.p->m_suspended_tree_nodes.get(scanAncestorPtr.p->m_node_no));

  if (scanAncestorPtr.p->m_deferred.m_it.isNull()) {
    LocalArenaPool<DataBufferSegment<14>> pool(scanAncestorPtr.p->m_batchArena,
                                               m_dependency_map_pool);
    Local_correlation_list correlations(
        pool, scanAncestorPtr.p->m_deferred.m_correlations);
    ndbassert(!correlations.isEmpty());
    correlations.first(scanAncestorPtr.p->m_deferred.m_it);
    ndbassert(!scanAncestorPtr.p->m_deferred.m_it.isNull());
  }

  Uint32 resumed = 0;
  while (!scanAncestorPtr.p->m_deferred.m_it.isNull()) {
    jam();

    // Break out if congested again
    if (requestPtr.p->m_outstanding >= highlyCongestedLimit()) {
      jam();
      DEBUG("resumeCongestedNode, congested again -> break"
            << ", node: " << scanAncestorPtr.p->m_node_no << ", resumed: "
            << resumed << ", outstanding: " << requestPtr.p->m_outstanding);
      return;  // -> will re-resumeCongestedNodes() later
    }

    if (resumed > ResumeCongestedQuota) {
      jam();
      DEBUG("resumeCongestedNode, RT-break"
            << ", node: " << scanAncestorPtr.p->m_node_no << ", resumed: "
            << resumed << ", outstanding: " << requestPtr.p->m_outstanding);
      return;  // -> will re-resume when below MildlyCongestedLimit again
    }

    const Uint32 corrVal = *scanAncestorPtr.p->m_deferred.m_it.data;

    // Set up RowPtr & RowRef for this parent row
    RowPtr row;
    row.m_src_node_ptrI = scanAncestorPtr.i;
    row.m_src_correlation = corrVal;

    ndbassert(scanAncestorPtr.p->m_rows.m_type ==
              RowCollection::COLLECTION_MAP);
    RowRef ref;
    scanAncestorPtr.p->m_rows.m_map.copyto(ref);
    const Uint32 *const mapptr = get_row_ptr(ref);

    // Relocate parent row from correlation value.
    const Uint32 rowId = (corrVal & 0xFFFF);
    scanAncestorPtr.p->m_rows.m_map.load(mapptr, rowId, ref);

    const Uint32 *const rowptr = get_row_ptr(ref);
    setupRowPtr(scanAncestorPtr, row, rowptr);

    startNextNodes(signal, requestPtr, scanAncestorPtr, row);
    resumed++;
    {
      LocalArenaPool<DataBufferSegment<14>> pool(
          scanAncestorPtr.p->m_batchArena, m_dependency_map_pool);
      Local_correlation_list correlations(
          pool, scanAncestorPtr.p->m_deferred.m_correlations);
      correlations.next(scanAncestorPtr.p->m_deferred.m_it);
    }
  }
  // All deferred operations has been resumed:
  DEBUG("resumeCongestedNode: #rows: " << resumed);

  // Not congested any more, clear m_suspended state
  requestPtr.p->m_suspended_tree_nodes.clear(scanAncestorPtr.p->m_node_no);

  // Reset / release the deferred operation containers
  m_arenaAllocator.release(scanAncestorPtr.p->m_batchArena);
  scanAncestorPtr.p->m_deferred.init();

  if (requestPtr.p->m_completed_tree_nodes.get(scanAncestorPtr.p->m_node_no)) {
    jam();
    // All rows from scanAncestorPtr in this batch has been received
    handleTreeNodeComplete(signal, requestPtr, scanAncestorPtr);
  }
}  // ::resumeCongestedNodes

void Dbspj::startNextNodes(Signal *signal, Ptr<Request> requestPtr,
                           Ptr<TreeNode> treeNodePtr, const RowPtr &rowRef) {
  LocalArenaPool<DataBufferSegment<14>> pool(requestPtr.p->m_arena,
                                             m_dependency_map_pool);
  Local_dependency_map nextExec(pool, treeNodePtr.p->m_next_nodes);
  Dependency_map::ConstDataBufferIterator it;

  DEB_CTE(("(%u) startNextNodes: node %u, "
           "nextCount=%u",
           instance(),
           treeNodePtr.p->m_node_no,
           nextExec.getSize()));

  /**
   * Activate 'next' operations to be executed, based on 'rowRef'.
   */
  for (nextExec.first(it); !it.isNull(); nextExec.next(it)) {
    Ptr<TreeNode> nextTreeNodePtr;
    ndbrequire(m_treenode_pool.getPtr(nextTreeNodePtr, *it.data));

    /**
     * Execution of 'next' TreeNode may have to be delayed as we
     * will like to see which INNER-joins which had matches first.
     * Will be resumed later by resumeBufferedNode()
     */
    if ((nextTreeNodePtr.p->m_resumeEvents & TreeNode::TN_EXEC_WAIT) == 0) {
      jam();

      /**
       * 'rowRef' is the ancestor row from the immediate ancestor in
       * the execution plan. In case this is different from the parent-treeNode
       * in the 'query', we have to find the 'real' parentRow from the
       * parent as defined in the 'query'
       */
      RowPtr parentRow(rowRef);
      if (unlikely(nextTreeNodePtr.p->m_parentPtrI != treeNodePtr.i)) {
        Ptr<TreeNode> parentPtr;
        const Uint32 parentRowId = (parentRow.m_src_correlation >> 16);
        ndbrequire(
            m_treenode_pool.getPtr(parentPtr, nextTreeNodePtr.p->m_parentPtrI));
        getBufferedRow(parentPtr, parentRowId, &parentRow);
      }

      ndbassert(nextTreeNodePtr.p->m_info != NULL);
      ndbassert(nextTreeNodePtr.p->m_info->m_parent_row != NULL);

      (this->*(nextTreeNodePtr.p->m_info->m_parent_row))(
          signal, requestPtr, nextTreeNodePtr, parentRow);

      /* Recheck RS_ABORTING as 'next' operation might have aborted */
      if (unlikely(requestPtr.p->m_state & Request::RS_ABORTING)) {
        jam();
        return;
      }
    }
  }
}

/**
 * MODULE LOOKUP
 */
const Dbspj::OpInfo Dbspj::g_LookupOpInfo = {
    &Dbspj::lookup_build,
    0,  // prepare
    &Dbspj::lookup_start,
    &Dbspj::lookup_countSignal,
    &Dbspj::lookup_execLQHKEYREF,
    &Dbspj::lookup_execLQHKEYCONF,
    0,  // execSCAN_FRAGREF
    0,  // execSCAN_FRAGCONF
    &Dbspj::lookup_parent_row,
    0,  // Dbspj::lookup_parent_batch_complete,
    0,  // Dbspj::lookup_parent_batch_repeat,
    0,  // Dbspj::lookup_parent_batch_cleanup,
    0,  // Dbspj::lookup_execSCAN_NEXTREQ
    0,  // Dbspj::lookup_complete
    &Dbspj::lookup_abort,
    &Dbspj::lookup_execNODE_FAILREP,
    &Dbspj::lookup_cleanup,
    &Dbspj::lookup_checkNode,
    &Dbspj::lookup_dumpNode};

/**
 * CTE Lookup OpInfo — looks up rows in a materialized CTE hash table.
 * Build phase parses the QN_CTE_LOOKUP node and key pattern.
 * Execution handlers are stubs until Step 5-6 implement CTE materialization
 * and the CTE_LOOKUP_REQ signal.
 */
const Dbspj::OpInfo Dbspj::g_CteLookupOpInfo = {
    &Dbspj::cte_lookup_build,
    0,                          // prepare
    &Dbspj::cte_lookup_start,
    &Dbspj::cte_lookup_countSignal,    // countSignal
    0,                          // execLQHKEYREF — not used for CTE lookups
    0,                          // execLQHKEYCONF — not used for CTE lookups
    0,                          // execSCAN_FRAGREF
    0,                          // execSCAN_FRAGCONF
    &Dbspj::cte_lookup_parent_row,
    &Dbspj::cte_lookup_parent_batch_complete,  // batched lookups only
    0,                          // parent_batch_repeat
    0,                          // parent_batch_cleanup
    0,                          // execSCAN_NEXTREQ
    0,                          // complete
    &Dbspj::cte_lookup_abort,
    &Dbspj::cte_lookup_execNODE_FAILREP,
    &Dbspj::cte_lookup_cleanup,
    &Dbspj::cte_lookup_checkNode,
    &Dbspj::cte_lookup_dumpNode};

Uint32 Dbspj::cte_lookup_build(Build_context &ctx, Ptr<Request> requestPtr,
                         const QueryNode *qn, const QueryNodeParameters *qp) {
  Uint32 err = 0;
  Ptr<TreeNode> treeNodePtr;
  const QN_CteLookupNode *node = (const QN_CteLookupNode *)qn;
  const QN_CteLookupParameters *param = (const QN_CteLookupParameters *)qp;

  DEB_CTE(("(%u) cte_lookup_build", instance()));
  do {
    jam();
    err = DbspjErr::InvalidTreeNodeSpecification;
    if (unlikely(node->len < QN_CteLookupNode::NodeSize)) {
      jam();
      break;
    }

    err = DbspjErr::InvalidTreeParametersSpecification;
    if (unlikely(param->len < QN_CteLookupParameters::NodeSize)) {
      jam();
      break;
    }

    err = createNode(ctx, requestPtr, treeNodePtr);
    if (unlikely(err != 0)) {
      jam();
      break;
    }

    treeNodePtr.p->m_tableOrIndexId = 0;  // No NDB table for CTE lookups
    treeNodePtr.p->m_primaryTableId = 0;
    treeNodePtr.p->m_schemaVersion = 0;
    treeNodePtr.p->m_info = &g_CteLookupOpInfo;
    /* cleanup_common() can run after any subsequent build failure. */
    treeNodePtr.p->m_cteLookup_data.m_virtTypeInfo = nullptr;
    /* cte_lookup_plan_batching decides batching after the build. */
    treeNodePtr.p->m_cteLookup_data.m_batching = false;
    treeNodePtr.p->m_cteLookup_data.m_batchRows = false;
    treeNodePtr.p->m_cteLookup_data.m_batchOpen.clear();
    // T_EXPECT_TRANSID_AI is set by parseDA if it adds CORR_FACTOR32
    // to the AttrInfo (depends on INNER_JOIN / linked attributes).
    // Do NOT set it unconditionally here.

    // Store CTE-specific data.  numResultCols packs the single-row
    // subset-key position count in bits 16-23 (QN_CteLookupNode).
    const Uint32 numResultCols =
        node->numResultCols & QN_CteLookupNode::NUM_RESULT_COLS_MASK;
    const Uint32 numKeyPositions =
        (node->numResultCols >> QN_CteLookupNode::KEY_POSITIONS_SHIFT) &
        QN_CteLookupNode::KEY_POSITIONS_MASK;
    if (unlikely(numKeyPositions > QN_CteLookupNode::MaxKeyPositions)) {
      jam();
      err = DbspjErr::InvalidTreeNodeSpecification;
      break;
    }
    treeNodePtr.p->m_cteLookup_data.m_cteId = node->cteId;
    treeNodePtr.p->m_cteLookup_data.m_numResultCols = numResultCols;
    treeNodePtr.p->m_cteLookup_data.m_outstanding = 0;
    treeNodePtr.p->m_cteLookup_data.m_pendingCount = 0;
    /* Same topology as cte_scan_build: the alive nodes plus this CTE's
     * owner set (DBTC's SETUP targets from the aggKeys section, indexed
     * by cteId), so both CTE nodes abort under identical failures.  A
     * CTE node without that section has no owners to route to. */
    if (unlikely(requestPtr.p->m_cteOwnerNodes == nullptr ||
                 node->cteId >= requestPtr.p->m_numCteKeyBlocks)) {
      jam();
      err = DbspjErr::InvalidTreeNodeSpecification;
      break;
    }
    treeNodePtr.p->m_cteLookup_data.m_nodes = c_alive_nodes;
    cteOwnerNodes(requestPtr.p, node->cteId,
                  treeNodePtr.p->m_cteLookup_data.m_nodes);
    memset(treeNodePtr.p->m_cteLookup_data.m_nodeOutstanding, 0,
           MAX_NDB_NODES * sizeof(Uint32));
    treeNodePtr.p->m_cteLookup_data.m_api_resultRef = ctx.m_resultRef;
    treeNodePtr.p->m_cteLookup_data.m_api_resultData = ctx.m_resultData;
    treeNodePtr.p->m_cteLookup_data.m_numKeyPositions = numKeyPositions;
    DEB_CTE(("(%u) cte_lookup_build: node=%u resultRef=0x%x resultData=0x%x "
             "rootResultData=0x%x",
             instance(), treeNodePtr.p->m_node_no,
             ctx.m_resultRef, ctx.m_resultData,
             requestPtr.p->m_rootResultData));

    // Register CteContext for this cteId (if not already registered)
    {
      const Uint32 cteId = node->cteId;
      bool found = false;
      for (Uint32 i = 0; i < requestPtr.p->m_numCtes; i++) {
        if (requestPtr.p->m_cteContexts[i].m_cteId == cteId) {
          found = true;
          break;
        }
      }
      if (!found) {
        if (unlikely(cteId != requestPtr.p->m_numCtes)) {
          jam();
          err = DbspjErr::InvalidTreeNodeSpecification;
          break;
        }
        if (unlikely(cteId >= 64)) {
          jam();
          err = DbspjErr::InvalidTreeNodeSpecification;
          break;
        }
        /* Grow CteContext array by one (N is small, realloc cost negligible) */
        const Uint32 newCount = requestPtr.p->m_numCtes + 1;
        CteContext *newArr = static_cast<CteContext *>(
            lc_ndbd_pool_malloc(newCount * sizeof(CteContext),
                                RG_QUERY_MEMORY, getThreadId(), true));
        if (unlikely(newArr == nullptr)) {
          jam();
          err = DbspjErr::OutOfQueryMemory;
          break;
        }
        if (requestPtr.p->m_cteContexts != nullptr) {
          memcpy(newArr, requestPtr.p->m_cteContexts,
                 requestPtr.p->m_numCtes * sizeof(CteContext));
          lc_ndbd_pool_free(requestPtr.p->m_cteContexts);
        }
        requestPtr.p->m_cteContexts = newArr;

        CteContext &cctx =
            requestPtr.p->m_cteContexts[requestPtr.p->m_numCtes];
        cctx.m_cteId = cteId;
        cctx.m_state = CteContext::CTE_NOT_STARTED;
        cctx.m_numResultCols = numResultCols;
        cctx.m_depMask = 0;  // Filled in later from aggKeys section
        cctx.m_flags = 0;
        cctx.m_cachedRowPtrI = RNIL;
        cctx.m_cachedRowLen = 0;
        cctx.m_cachedKeyPtrI = RNIL;
        cctx.m_cachedKeyLen = 0;
        cctx.m_cacheFillTreeNodeI = RNIL;
        cctx.m_cacheFillCorrelation = 0;
        cctx.m_cacheKind = CteContext::CACHE_NONE;
        cctx.m_scalarValuesPtrI = RNIL;
        requestPtr.p->m_numCtes++;
        DEB_CTE(("(%u) numCtes: %u, newCount: %u",
          instance(), requestPtr.p->m_numCtes, newCount));
      }
    }

    Uint32 treeBits = node->requestInfo;
    Uint32 paramBits = param->requestInfo;

    // Set resultData so parseDA's FLUSH_AI targets THIS operation's
    // receiver, not the root scan's. Same as lookup_build does.
    ctx.m_resultData = param->resultData;

    /* Per-column virt-column type info: 2 words per column, between
     * the fixed header and the parseDA optional region (see
     * appendCteVirtTypeInfo in NdbQueryBuilder.cpp).  Copy into a
     * pool-allocated buffer kept on the TreeNode for the request
     * lifetime; freed in cleanup_common.  Directly after it: the
     * single-row subset-key positions (numKeyPositions words).  Skip
     * past both in nodeDA before invoking parseDA. */
    const Uint32 typeInfoWords = numResultCols * 2;
    if (unlikely(node->len < QN_CteLookupNode::NodeSize + typeInfoWords +
                                 numKeyPositions)) {
      jam();
      err = DbspjErr::InvalidTreeNodeSpecification;
      break;
    }
    if (typeInfoWords > 0) {
      jam();
      void *mem = lc_ndbd_pool_malloc(typeInfoWords * sizeof(Uint32),
                                       RG_QUERY_MEMORY, getThreadId(), true);
      if (unlikely(mem == nullptr)) {
        jam();
        err = DbspjErr::OutOfQueryMemory;
        break;
      }
      memcpy(mem, node->optional, typeInfoWords * sizeof(Uint32));
      treeNodePtr.p->m_cteLookup_data.m_virtTypeInfo =
          static_cast<Uint32 *>(mem);
    }
    for (Uint32 i = 0; i < numKeyPositions; i++) {
      const Uint32 pos = node->optional[typeInfoWords + i];
      if (unlikely(pos >= numResultCols)) {
        jam();
        err = DbspjErr::InvalidTreeNodeSpecification;
        break;
      }
      treeNodePtr.p->m_cteLookup_data.m_keyPositions[i] = pos;
    }
    if (unlikely(err != 0)) {
      jam();
      break;
    }

    // Parse optional data (parent list, key pattern, etc.)
    struct DABuffer nodeDA, paramDA;
    nodeDA.ptr = node->optional + typeInfoWords + numKeyPositions;
    nodeDA.end = node->optional + (node->len - QN_CteLookupNode::NodeSize);
    paramDA.ptr = param->optional;
    paramDA.end = paramDA.ptr + (param->len - QN_CteLookupParameters::NodeSize);

    err = parseDA(ctx, requestPtr, treeNodePtr,
                  nodeDA, treeBits, paramDA, paramBits);
    if (unlikely(err != 0)) {
      jam();
      break;
    }

    /**
     * Validate CTE_LOOKUP key pattern: CTE hash table keys include
     * AttributeHeaders, so the key pattern must use P_ATTRINFO
     * (not P_COL which strips the header). Detect at build time
     * rather than getting silent GROUP_NOT_FOUND at runtime.
     */
    if (treeNodePtr.p->m_bits & TreeNode::T_KEYINFO_CONSTRUCTED) {
      jam();
      LocalArenaPool<DataBufferSegment<14>> pool(requestPtr.p->m_arena,
                                                 m_dependency_map_pool);
      Local_pattern_store pattern(pool, treeNodePtr.p->m_keyPattern);
      Local_pattern_store::ConstDataBufferIterator it;
      for (pattern.first(it); !it.isNull(); pattern.next(it)) {
        Uint32 info = *it.data;
        Uint32 type = QueryPattern::getType(info);
        if (unlikely(type == QueryPattern::P_COL)) {
          jam();
          g_eventLogger->info("(%u) cte_lookup_build: ERROR key pattern uses "
              "P_COL (must use P_ATTRINFO for CTE lookup keys)",
              instance());
          err = DbspjErr::InvalidTreeNodeSpecification;
          break;
        }
      }
      if (unlikely(err != 0)) {
        jam();
        break;
      }
    }

    /* When the lookupCte is the main query root (arrived via SCAN_FRAGREQ,
     * not LQHKEYREQ), consume m_start_signal so that child lookup nodes
     * built after this don't try to interpret the SCAN_FRAGREQ signal as
     * an LqhKeyReq. The lookupCte main root uses CTE_LOOKUP_REQ (not
     * LQHKEYREQ) so it doesn't need start_signal fields. */
    if (ctx.m_start_signal &&
        ctx.m_cteSubtreeRemaining == 0 &&
        treeNodePtr.p->m_parentPtrI == RNIL) {
      jam();
      DEB_CTE(("(%u) cte_lookup_build: main root node %u consuming m_start_signal",
               instance(), treeNodePtr.p->m_node_no));
      ctx.m_start_signal = NULL;
    }

    // Inherit batch_size from parent (same as lookup)
    if (treeNodePtr.p->m_parentPtrI != RNIL) {
      jam();
      Ptr<TreeNode> parentPtr;
      ndbrequire(m_treenode_pool.getPtr(parentPtr, treeNodePtr.p->m_parentPtrI));
      treeNodePtr.p->m_batch_size = parentPtr.p->m_batch_size;
    } else {
      treeNodePtr.p->m_batch_size = 1;
    }

    return 0;
  } while (0);

  return err;
}  // Dbspj::cte_lookup_build

void Dbspj::cte_lookup_start(Signal *signal, Ptr<Request> requestPtr,
                       Ptr<TreeNode> treeNodePtr) {
  jam();
  /* Three cases:
   *
   * (1) Driven from a parent row (the common case): the lookup
   *     fires from cte_lookup_parent_row(), not here.  In that case
   *     T_CTE_SCAN is NOT set AND the node has a parent, so we
   *     do nothing.
   *
   * (2) Constant-keyed lookupCte at a CTE subtree root (T12):
   *     the lookup is the materialization root for an enclosing
   *     CTE — it has no parent, and the build loop marked it
   *     T_CTE_SCAN so checkPrepareComplete found it here.
   *
   * (3) Constant-keyed lookupCte as the main query root (T11):
   *     the lookup has no parent and m_cteId == RNIL (not inside
   *     a CTE subtree). T_CTE_SCAN is NOT set (it's not a CTE
   *     materialization root). Called from execCTE_START_MAIN_REQ.
   *
   * For cases (2) and (3) we fire one CTE_LOOKUP_REQ with the
   * pre-built constant key by calling cte_lookup_send() with a
   * dummy RowPtr (the constant-key path doesn't read rowRef). */
  const bool isCteSubtreeRoot =
      (treeNodePtr.p->m_bits & TreeNode::T_CTE_SCAN) != 0;
  const bool isMainRoot =
      treeNodePtr.p->m_parentPtrI == RNIL &&
      treeNodePtr.p->m_cteId == RNIL;
  if (!isCteSubtreeRoot && !isMainRoot) {
    jam();
    return;  // Case (1): parent-driven lookup
  }

  jam();
  /* Constant-keyed root lookup: only rootFragId 0 actually fires the
   * lookup.  All other fragments complete immediately with no results,
   * since the same constant key would produce identical results and
   * we must not duplicate rows into the enclosing CTE's aggregator. */
  treeNodePtr.p->m_state = TreeNode::TN_ACTIVE;
  INC_CNT_ACTIVE(requestPtr.p, "cte_lookup_start", treeNodePtr.p->m_node_no);
  requestPtr.p->m_active_tree_nodes.set(treeNodePtr.p->m_node_no);
  requestPtr.p->m_completed_tree_nodes.clear(treeNodePtr.p->m_node_no);

  if (requestPtr.p->m_rootFragId != 0) {
    jam();
    DEB_CTE(("(%u) cte_lookup_start: skip non-zero rootFragId=%u node=%u",
             instance(), requestPtr.p->m_rootFragId,
             treeNodePtr.p->m_node_no));
    treeNodePtr.p->m_state = TreeNode::TN_INACTIVE;
    DEC_CNT_ACTIVE(requestPtr.p, "cte_lookup_start_skip",
                   treeNodePtr.p->m_node_no);
    requestPtr.p->m_completed_tree_nodes.set(treeNodePtr.p->m_node_no);
    if (treeNodePtr.p->m_bits & TreeNode::T_CTE_SCAN) {
      requestPtr.p->m_cteScansComplete++;
    }
    return;
  }

  /* Synthesize a zero correlation and fire the lookup.
   * cte_lookup_send only reads rowRef inside the
   * T_KEYINFO_CONSTRUCTED branch, which a constant-keyed root does
   * not take. */
  treeNodePtr.p->m_send.m_correlation = 0;
  RowPtr dummyRow;
  dummyRow.m_src_correlation = 0;
  dummyRow.m_src_node_ptrI = RNIL;
  dummyRow.m_matched = nullptr;
  dummyRow.m_row_data.m_header = nullptr;
  dummyRow.m_row_data.m_data = nullptr;
  cte_lookup_send(signal, requestPtr, treeNodePtr, dummyRow);
}

void Dbspj::cte_lookup_countSignal(Signal *signal, Ptr<Request> requestPtr,
                             Ptr<TreeNode> treeNodePtr, Uint32 cnt) {
  jam();
  DEB_CTE(("(%u) cte_lookup_countSignal: node=%u cnt=%u "
           "req_outstanding_before=%u node_outstanding_before=%u "
           "completed_nodes=0x%x",
           instance(), treeNodePtr.p->m_node_no, cnt,
           requestPtr.p->m_outstanding,
           treeNodePtr.p->m_cteLookup_data.m_outstanding,
           requestPtr.p->m_completed_tree_nodes.rep.data[0]));
  cte_lookup_countReplies(requestPtr, treeNodePtr,
                           refToNode(signal->getSendersBlockRef()), cnt);
  maybeResumeCongestedNodes(signal, requestPtr, treeNodePtr);
}

void Dbspj::cte_lookup_countReplies(Ptr<Request> requestPtr,
                                     Ptr<TreeNode> treeNodePtr,
                                     Uint32 nodeId, Uint32 cnt) {
  CteLookupData &data = treeNodePtr.p->m_cteLookup_data;
  ndbrequire(nodeId < MAX_NDB_NODES);
  const Uint32 outstanding = data.m_nodeOutstanding[nodeId];
  ndbrequire(outstanding >= cnt);
  ndbrequire(data.m_outstanding >= cnt);
  ndbrequire(requestPtr.p->m_outstanding >= cnt);
  data.m_nodeOutstanding[nodeId] = outstanding - cnt;
  data.m_outstanding -= cnt;
  requestPtr.p->m_outstanding -= cnt;
  cte_lookup_checkComplete(requestPtr, treeNodePtr);
}

void Dbspj::cte_lookup_checkComplete(Ptr<Request> requestPtr,
                                      Ptr<TreeNode> treeNodePtr) {
  if (treeNodePtr.p->m_cteLookup_data.m_outstanding != 0) return;
  requestPtr.p->m_completed_tree_nodes.set(treeNodePtr.p->m_node_no);
  if (treeNodePtr.p->m_state == TreeNode::TN_ACTIVE) {
    jam();
    treeNodePtr.p->m_state = TreeNode::TN_INACTIVE;
    ndbrequire(requestPtr.p->m_cnt_active > 0);
    DEC_CNT_ACTIVE(requestPtr.p, "cte_lookup_checkComplete",
                   treeNodePtr.p->m_node_no);
  }
}

void Dbspj::cte_lookup_abort(Signal *, Ptr<Request> requestPtr,
                               Ptr<TreeNode> treeNodePtr) {
  jam();
  CteLookupData &data = treeNodePtr.p->m_cteLookup_data;
  data.m_pendingCount = 0;
  /* A batch that is not sent yet gets no reply: release it and retire
   * the outstanding count it holds (cte_lookup_batch_plan.md). */
  Uint32 owner = 0;
  while ((owner = data.m_batchOpen.find(owner + 1)) !=
         NdbNodeBitmask::NotFound) {
    jam();
    cte_lookup_release_batch(treeNodePtr, owner);
    cte_lookup_countReplies(requestPtr, treeNodePtr, owner, 1);
  }
  // Replies from live nodes must still drain before completion.
  cte_lookup_checkComplete(requestPtr, treeNodePtr);
}

Uint32 Dbspj::cte_lookup_execNODE_FAILREP(Signal *,
                                          Ptr<Request> requestPtr,
                                          Ptr<TreeNode> treeNodePtr,
                                          NdbNodeBitmask mask) {
  CteLookupData &data = treeNodePtr.p->m_cteLookup_data;
  // Drain every failed node we charged, not only the build-time
  // topology: an owner that was connected but not yet included when
  // this node was built is absent from m_nodes yet may hold probes.
  Uint32 drained = 0;
  Uint32 node = 0;
  while ((node = mask.find(node + 1)) != NdbNodeBitmask::NotFound) {
    if (data.m_batchOpen.get(node)) {
      jam();
      /* A batch for the failed node that is not sent yet: release it.
       * Its outstanding count is in m_nodeOutstanding[node], drained
       * below with those of the sent ones. */
      cte_lookup_release_batch(treeNodePtr, node);
    }
    const Uint32 cnt = data.m_nodeOutstanding[node];
    if (cnt != 0) {
      jam();
      // NODE_FAILREP guarantees no further replies from this node.
      cte_lookup_countReplies(requestPtr, treeNodePtr, node, cnt);
      drained++;
    }
  }
  // Also abort between probes: the materialized CTE's ownership was
  // established before this failure and cannot be rehashed in place.
  // nodeFail() performs abort + checkBatchComplete after the callbacks.
  mask.bitAND(data.m_nodes);
  if (drained == 0 && mask.isclear()) return 0;
  jam();
  return 1;
}

void Dbspj::cte_lookup_parent_row(Signal *signal, Ptr<Request> requestPtr,
                            Ptr<TreeNode> treeNodePtr,
                            const RowPtr &rowRef) {
  jam();
  if (requestPtr.p->m_state & Request::RS_ABORTING) return;
  const Uint32 cteId = treeNodePtr.p->m_cteLookup_data.m_cteId;
  DEB_CTE(("(%u) cte_lookup_parent_row: node=%u cteId=%u",
           instance(), treeNodePtr.p->m_node_no, cteId));

  // Find CteContext for this cteId
  CteContext *cteCtx = nullptr;
  for (Uint32 i = 0; i < requestPtr.p->m_numCtes; i++) {
    if (requestPtr.p->m_cteContexts[i].m_cteId == cteId) {
      cteCtx = &requestPtr.p->m_cteContexts[i];
      break;
    }
  }
  ndbrequire(cteCtx != nullptr);
  DEB_CTE(("(%u) cte_lookup_parent_row: cteState=%u cachedRowPtrI=0x%x",
           instance(), cteCtx->m_state, cteCtx->m_cachedRowPtrI));

  switch (cteCtx->m_state) {
  case CteContext::CTE_READY:
  {
    jam();
    /* Set correlation from parent row — same pattern as
     * lookup_parent_row sets m_send.m_correlation.  Any probe-cache
     * serving (G2a cached misses) happens inside cte_lookup_send,
     * after the key is expanded and finalized. */
    Uint32 corrVal = rowRef.m_src_correlation;
    treeNodePtr.p->m_send.m_correlation =
        (corrVal << 16) | (corrVal & 0xFFFF);

    cte_lookup_send(signal, requestPtr,
                    treeNodePtr, rowRef);
    break;
  }

  case CteContext::CTE_MATERIALIZING:
  case CteContext::CTE_NOT_STARTED:
  case CteContext::CTE_LOCAL_DONE:
    jam();
    // CTE not ready — queue this lookup for later.
    // When the CTE transitions to READY, all pending lookups will be flushed.
    treeNodePtr.p->m_cteLookup_data.m_pendingCount++;
    // Hang diagnostic: parked rows must later be flushed (and turned into
    // outstanding lookups) when the CTE reaches READY.  If pendingCount keeps
    // climbing and is never drained, request m_outstanding never returns to 0
    // and checkBatchComplete never fires → hang.  Watch this vs the flush site.
    DEB_CTE(("(%u) cte_lookup_parent_row: PARKED (cte_state=%u) "
             "pendingCount=%u node_outstanding=%u req_outstanding=%u cnt_active=%u",
             instance(), cteCtx->m_state,
             treeNodePtr.p->m_cteLookup_data.m_pendingCount,
             treeNodePtr.p->m_cteLookup_data.m_outstanding,
             requestPtr.p->m_outstanding,
             requestPtr.p->m_cnt_active));
    break;

  case CteContext::CTE_FAILED:
    jam();
    abort(signal, requestPtr, DbspjErr::InvalidRequest);
    break;
  }
}

/* NOTE (G2a/G2b, cte_single_group_plan.md): a cte_lookup_serve_cached_row
 * helper existed here as never-populated skeleton code.  It was removed
 * when the G2a miss cache shipped: it replayed the cached bytes with the
 * ORIGINAL probe's correlation (a replayed row must carry the CURRENT
 * parent's correlation) and its async self-TRANSID_AI held no
 * outstanding count, racing batch completion.  The shipped G2b row
 * cache fixes both: CTE_LOOKUP_CACHE_FILL_FLAG makes DBLQH dual-ship
 * the API payload on the CONF (destination-prefixed section), and the
 * CACHE_ROW serve arm inside cte_lookup_send patches the correlation
 * per-probe and sends synchronously with CONF-equivalent m_rows
 * accounting. */

/* The key comes from the parent row by the key pattern of the API (its
 * P_DATA constants, or parent columns typed as the CTE's GROUP BY
 * columns).  get_var_length's result was ignored: a VARCHAR length byte
 * past its value, or a LONGVARCHAR value of one byte (the length then
 * unset), had strnxfrm_hash read up to 65535 bytes from past the key's
 * stack copy, and an entry that ran past the key was hashed past it.
 * Such a key is refused; DBLQH refuses it too, for the probes that it
 * hashes itself (JoinGBHashTable::checkKey). */
bool Dbspj::cte_lookup_hash_key(const JoinAggInterpreter *interp,
                                const char *key,
                                Uint32 keyLen,
                                Uint32 nGbCols,
                                Uint64 *hashOut) {
  const GBColTypeInfo *colTypes = interp->gb_types();
  if (colTypes == nullptr) {
    *hashOut = rondb_xxhash_std(key, keyLen);
    return true;
  }

  bool hasCharset = false;
  for (Uint32 i = 0; i < nGbCols; i++) {
    if (colTypes[i].cs != nullptr) {
      hasCharset = true;
      break;
    }
  }
  if (!hasCharset) {
    *hashOut = rondb_xxhash_std(key, keyLen);
    return true;
  }

  uchar *xfrmBuf = reinterpret_cast<uchar *>(m_buffer0);
  const Uint32 xfrmBufLen = sizeof(m_buffer0);
  Uint64 hash = 0;
  const Uint32 *p = reinterpret_cast<const Uint32 *>(key);
  const Uint32 *end = reinterpret_cast<const Uint32 *>(key + keyLen);
  for (Uint32 i = 0; i < nGbCols && p < end; i++) {
    AttributeHeader ah(*p);
    const Uint32 dataSize = ah.getDataSize();
    if (unlikely(1 + dataSize > Uint32(end - p))) {
      jam();
      return false;
    }
    if (colTypes[i].cs != nullptr && dataSize > 0) {
      const uchar *src = reinterpret_cast<const uchar *>(p + 1);
      const Uint32 byteSize = ah.getByteSize();
      Uint32 lb = 0;
      Uint32 srcLen = 0;
      if (unlikely(!NdbSqlUtil::get_var_length(colTypes[i].typeId, src,
                                               byteSize, lb, srcLen))) {
        jam();
        return false;
      }
      const Uint32 maxBytes = colTypes[i].maxBytes;
      ndbrequire(maxBytes >= lb);
      const Uint32 defLen = maxBytes - lb;
      ndbrequire(NdbSqlUtil::strnxfrm_hash_len(colTypes[i].cs, defLen) <=
                 xfrmBufLen);
      const int n = NdbSqlUtil::strnxfrm_hash(colTypes[i].cs,
                                              colTypes[i].typeId,
                                              xfrmBuf, xfrmBufLen,
                                              src + lb, srcLen, defLen);
      if (n > 0) {
        const Uint64 colHash =
            rondb_xxhash_std(reinterpret_cast<const char *>(xfrmBuf), n);
        hash ^= colHash + 0x9e3779b97f4a7c15ULL + (hash << 6) + (hash >> 2);
      }
    } else if (dataSize > 0) {
      const Uint32 byteSize = ah.getByteSize();
      const Uint64 colHash =
          rondb_xxhash_std(reinterpret_cast<const char *>(p + 1), byteSize);
      hash ^= colHash + 0x9e3779b97f4a7c15ULL + (hash << 6) + (hash >> 2);
    } else {
      const Uint64 colHash = 0xDEADBEEFDEADBEEFULL;
      hash ^= colHash + 0x9e3779b97f4a7c15ULL + (hash << 6) + (hash >> 2);
    }
    p += 1 + dataSize;
  }
  *hashOut = hash;
  return true;
}

/**
 * Build and send CTE_LOOKUP_REQ to DBLQH.
 *
 * Expands the key pattern from the parent row, finds the target node's
 * CTE aggStateKey, duplicates the pre-built AttrInfo section, and
 * sends the request.  DBLQH performs the hash table lookup and sends
 * result rows via TRANSID_AI (FLUSH_AI) followed by CTE_LOOKUP_CONF.
 */
void Dbspj::cte_lookup_send(Signal *signal, Ptr<Request> requestPtr,
                             Ptr<TreeNode> treeNodePtr,
                             const RowPtr &rowRef) {
  jam();
  if (requestPtr.p->m_state & Request::RS_ABORTING) return;
  NdbNodeBitmask failed = treeNodePtr.p->m_cteLookup_data.m_nodes;
  failed.bitANDC(c_alive_nodes);
  if (!failed.isclear()) {
    // The request sweep may not have reached us yet. Do not hash
    // against the rebuilt node list or serve a cached result.
    abort(signal, requestPtr, DbspjErr::NodeFailure);
    return;
  }
  DEB_CTE(("(%u) cte_lookup_send: node=%u cteId=%u",
           instance(), treeNodePtr.p->m_node_no,
           treeNodePtr.p->m_cteLookup_data.m_cteId));
  Uint32 err = 0;
  Uint32 keyInfoPtrI = RNIL;

  do {
    const Uint32 cteId = treeNodePtr.p->m_cteLookup_data.m_cteId;
    const Uint32 max_nodes = MAX_NDB_NODES;

    // Find CTE index
    Uint32 cteIdx = RNIL;
    for (Uint32 i = 0; i < requestPtr.p->m_numCtes; i++) {
      if (requestPtr.p->m_cteContexts[i].m_cteId == cteId) {
        cteIdx = i;
        break;
      }
    }
    ndbrequire(cteIdx != RNIL);
    /* This CTE's owner list: DBTC's SETUP target set, the list every
     * DBLQH hashes over (JoinAggSetupReq::setupNodes). */
    const Uint32 numOwners = cteOwnerCount(requestPtr.p, cteIdx);
    const bool singleRowCte =
        (requestPtr.p->m_cteContexts[cteIdx].m_flags &
         QN_CteSubtreeNode::CTE_SINGLE_ROW) != 0;
    const bool limitCte =
        (requestPtr.p->m_cteContexts[cteIdx].m_flags &
         QN_CteSubtreeNode::CTE_LIMIT) != 0;
    const bool singleGroupCte =
        (requestPtr.p->m_cteContexts[cteIdx].m_flags &
         QN_CteSubtreeNode::CTE_SINGLE_GROUP) != 0;
    bool keylessProbe = false;

    // Expand key from parent row using key pattern
    if (treeNodePtr.p->m_bits & TreeNode::T_KEYINFO_CONSTRUCTED) {
      jam();
      LocalArenaPool<DataBufferSegment<14>> pool(requestPtr.p->m_arena,
                                                 m_dependency_map_pool);
      Local_pattern_store pattern(pool, treeNodePtr.p->m_keyPattern);

      bool keyIsNull;
      err = expand(keyInfoPtrI, pattern, rowRef, keyIsNull);
      if (unlikely(err != 0)) {
        jam();
        break;
      }
      if (keyIsNull) {
        jam();
        /* NULL key: no group can match.  A pass-through parent row is
         * delivered anyway and the API NULL-fills the CTE columns, so
         * there is nothing to send.  An aggregating outer join must
         * still feed the NULL-extended parent row, as the readTuple
         * (lookup_send) and scanFrag (scanFrag_parent_row) arms do: the
         * leaf injects it through JOIN_AGG_NULL_ROW_REQ with its own
         * columns marked NULL (the CTE_LOOKUP_REF miss form), an
         * intermediate node propagates it down to the leaf.  Skipping
         * it dropped the row from COUNT(*) (RONDB-1120 finding F-5,
         * testCteNdbApiOuterJoin Test 7). */
        DEB_CTE(("(%u) cte_lookup_send: NULL key, no probe", instance()));
        releaseSection(keyInfoPtrI);
        keyInfoPtrI = RNIL;
        if ((treeNodePtr.p->m_bits & TreeNode::T_INNER_JOIN) == 0) {
          if (treeNodePtr.p->m_bits & TreeNode::T_AGGREGATE_LEAF) {
            jam();
            ndbassert(treeNodePtr.p->m_node_no < 64);
            const Uint64 nullNodes = 1ULL << treeNodePtr.p->m_node_no;
            err = sendJoinAggNullRow(signal, requestPtr, treeNodePtr,
                                     rowRef, /*parentLevelAdjust=*/0,
                                     nullNodes);
            if (unlikely(err != 0)) break;
          } else if (treeNodePtr.p->m_bits & TreeNode::T_AGGREGATE_ANCESTOR) {
            jam();
            err = propagateNullToAggLeaf(signal, requestPtr, treeNodePtr,
                                         rowRef);
            if (unlikely(err != 0)) break;
          }
        }
        return;
      }
    } else if (treeNodePtr.p->m_send.m_keyInfoPtrI != RNIL) {
      jam();
      // Pre-built key — duplicate for sending
      Uint32 tmp = RNIL;
      if (!dupSection(tmp, treeNodePtr.p->m_send.m_keyInfoPtrI)) {
        jam();
        err = DbspjErr::OutOfSectionMemory;
        break;
      }
      keyInfoPtrI = tmp;
    } else {
      /* Zero-key single-row existence probe
       * (cte_single_row_kernel_plan.md): no key operands at all — HIT
       * iff the materialized row exists.  The key section carries one
       * dummy word (the transporter dummy-word idiom) with
       * req->keyLen = 0; DBLQH keys the existence arm off keyLen. */
      jam();
      if (unlikely(!singleRowCte)) {
        jam();
        err = DbspjErr::InvalidTreeNodeSpecification;
        break;
      }
      Uint32 dummy = 0;
      if (unlikely(!appendToSection(keyInfoPtrI, &dummy, 1))) {
        jam();
        err = DbspjErr::OutOfSectionMemory;
        break;
      }
      keylessProbe = true;
    }

    /* Send CTE_LOOKUP_REQ directly to the owner DBLQH.  joinAggStateKey
     * is node-local, so routing through a different DBLQH after encoding
     * it can make the remote owner interpret the target key as its source
     * CTE state.  Use the local CTE result interpreter to compute the same
     * hash DBLQH uses for CTE redistribution and select both source and
     * target aggregation keys for that owner node. */
    ndbrequire(requestPtr.p->m_cteAggStateKeys != nullptr);

    // Compute key length in bytes (0 for the keyless existence probe —
    // its section holds only the dummy word)
    SegmentedSectionPtr keyPtr;
    getSection(keyPtr, keyInfoPtrI);
    const Uint32 keyLenBytes =
        keylessProbe ? 0 : keyPtr.sz * sizeof(Uint32);

    /* Subset-key positions are only meaningful against a single-row
     * CTE — on a grouped/scalar CTE they would be silently ignored
     * (full-key sequential normalization), so reject the malformed
     * definition instead. */
    if (unlikely(!singleRowCte &&
                 treeNodePtr.p->m_cteLookup_data.m_numKeyPositions > 0)) {
      jam();
      err = DbspjErr::InvalidRequest;
      break;
    }

    Uint32 targetNodeId = getOwnNodeId();
    bool hashRoute = false;  // owner = key hash % numOwners
    if (singleRowCte) {
      jam();
      /* Single-row CTE: the row lives at the constant DBTC-node owner
       * (the redistribute shipped it there —
       * cte_single_row_kernel_plan.md), so no key hash.  Stamp each
       * key AttributeHeader with the TRUE projected-column position
       * from the QueryTree subset-key list — replacing the sequential
       * GROUP BY normalization — and write the stamped buffer back so
       * DBLQH's compare arm reads the positions off the wire. */
      if (numOwners > 1) {
        jam();
        targetNodeId = refToNode(requestPtr.p->m_senderRef);
      }
      if (keyLenBytes > 0) {
        const CteLookupData &d = treeNodePtr.p->m_cteLookup_data;
        Uint32 keyBuf[MAX_KEY_SIZE_IN_WORDS + 1];
        if (unlikely(keyPtr.sz > MAX_KEY_SIZE_IN_WORDS)) {
          jam();
          err = DbspjErr::CteKeyTooLong;
          break;
        }
        copy(keyBuf, keyPtr);
        Uint32 kp = 0;
        Uint32 ki = 0;
        while (ki < d.m_numKeyPositions && kp < keyPtr.sz) {
          const Uint32 dataSize = AttributeHeader::getDataSize(keyBuf[kp]);
          keyBuf[kp] = (d.m_keyPositions[ki] << 16) |
                       (keyBuf[kp] & 0x0000FFFF);
          kp += 1 + dataSize;
          ki++;
        }
        /* Every key entry must be covered by a declared position and
         * vice versa — a mismatch means a malformed definition. */
        if (unlikely(kp != keyPtr.sz || ki != d.m_numKeyPositions)) {
          jam();
          err = DbspjErr::InvalidRequest;
          break;
        }
        writeToSection(keyInfoPtrI, 0, keyBuf, keyPtr.sz);
      }
    } else if (numOwners > 1) {
      jam();
      const Uint32 localCteAggKey =
          requestPtr.p->m_cteAggStateKeys[cteIdx * max_nodes + getOwnNodeId()];
      JoinAggregationState *localCteState = getJoinAggState(localCteAggKey);
      ndbrequire(localCteState != nullptr);
      JoinAggInterpreter *localCteInterp =
          (localCteState->m_strategy == JoinAggregationState::MUTEX_FREE)
          ? localCteState->m_per_thread_interpreters[0]
          : localCteState->m_agg_interpreter;
      ndbrequire(localCteInterp != nullptr);
      const Uint32 nGbCols = localCteInterp->n_gb_cols();
      if (nGbCols > 0) {
        Uint32 keyBuf[MAX_KEY_SIZE_IN_WORDS + 1];
        /* E-23: the key comes from the parent row, so its length is the
         * row's, not a protocol invariant.  No CTE group is wider (the
         * redistribution refuses such groups with the same error). */
        if (unlikely(keyPtr.sz > MAX_KEY_SIZE_IN_WORDS)) {
          jam();
          err = DbspjErr::CteKeyTooLong;
          break;
        }
        copy(keyBuf, keyPtr);
        Uint32 kp = 0;
        for (Uint32 i = 0; i < nGbCols && kp < keyPtr.sz; i++) {
          const Uint32 dataSize = AttributeHeader::getDataSize(keyBuf[kp]);
          keyBuf[kp] = (i << 16) | (keyBuf[kp] & 0x0000FFFF);
          kp += 1 + dataSize;
        }
        if (limitCte || singleGroupCte) {
          jam();
          /* ORDER BY / LIMIT CTE (cte_orderby_limit_plan.md) and
           * single-group CTE (cte_single_group_plan.md): every group
           * was redistributed to the constant DBTC-node owner (LIMIT
           * additionally truncates there), so the key hash is
           * meaningless for routing — non-owner states are empty, and
           * a dropped/absent group must MISS at the owner (not at
           * some hash-owner that never held it).  The key section
           * goes out un-normalized like the grouped hash path; DBLQH
           * normalizes positions on its side as for any grouped CTE
           * probe. */
          targetNodeId = refToNode(requestPtr.p->m_senderRef);
        } else {
          Uint64 h = 0;
          if (unlikely(!cte_lookup_hash_key(
                  localCteInterp, reinterpret_cast<const char *>(keyBuf),
                  keyLenBytes, nGbCols, &h))) {
            jam();
            err = DbspjErr::InvalidRequest;
            break;
          }
          const Uint32 ownerIdx = static_cast<Uint32>(h) % numOwners;
          targetNodeId = cteOwnerNode(requestPtr.p, cteIdx, ownerIdx);
          hashRoute = true;
        }
      } else {
        jam();
        /* D8: scalar CTE (no GROUP BY) cross-join child.  Its cluster-wide
         * merged m_agg_results lives ONLY at the redistribute owner, which
         * DBLQH continueJoinAggRedistribute sets to the coordinating DBTC node
         * (owner = refToNode(state->m_senderRef)); non-owner nodes keep only
         * their local partial.  Route the lookup to that same owner —
         * getOwnNodeId() would read this node's un-merged partial (e.g. a
         * per-fragment MIN), which is wrong on multi-node topologies. */
        targetNodeId = refToNode(requestPtr.p->m_senderRef);
      }
    }
    /* An owner this node cannot reach: abort the query rather than
     * route the probe elsewhere - no other node holds those groups. */
    if (unlikely(!getNodeInfo(targetNodeId).m_connected)) {
      jam();
      err = DbspjErr::NodeFailure;
      break;
    }

    /* Batched lookups (cte_lookup_batch_plan.md): the key of a grouped
     * CTE, routed by its hash (or to the only owner), goes to the open
     * buffer of its owner node.  The buffer is sent at the key cap or
     * when the parent batch is complete (cte_lookup_parent_batch_complete).
     * The rest of this function is the probe of a single key. */
    if (treeNodePtr.p->m_cteLookup_data.m_batching && !keylessProbe &&
        (hashRoute ||
         (numOwners <= 1 && !singleRowCte && !limitCte && !singleGroupCte &&
          cte_lookup_cte_grouped(requestPtr, cteIdx)))) {
      jam();
      bool appended = false;
      err = cte_lookup_append(signal, requestPtr, treeNodePtr, rowRef,
                              keyInfoPtrI, targetNodeId, appended);
      if (unlikely(err != 0)) {
        jam();
        break;
      }
      if (appended) {
        jam();
        releaseSection(keyInfoPtrI);
        return;
      }
      /* Too large for a batch: this key is probed alone. */
      jam();
    }

    Uint32 targetAggKey =
        requestPtr.p->m_cteAggStateKeys[cteIdx * max_nodes + targetNodeId];
    Uint32 targetOwnerInstance =
        requestPtr.p->m_cteAggOwnerInstances[cteIdx * max_nodes + targetNodeId];
    ndbrequire(targetOwnerInstance > 0);
    Uint32 lookupFlags = 0;

    /* Anti-join: parseDA sets T_FIRST_MATCH from NI_ANTI_JOIN, but
     * SEMI_JOIN (FirstMatch over INNER) sets both T_FIRST_MATCH and
     * T_INNER_JOIN.  Only ANTI_JOIN has T_FIRST_MATCH without
     * T_INNER_JOIN — see NdbQueryOperation.cpp:925-944.  Tell DBLQH
     * to suppress agg feed on matched rows so only the unmatched
     * NULL-injected rows reach the aggregator.
     */
    if ((treeNodePtr.p->m_bits & TreeNode::T_FIRST_MATCH) &&
        !(treeNodePtr.p->m_bits & TreeNode::T_INNER_JOIN)) {
      jam();
      lookupFlags |= CteLookupReq::CTE_LOOKUP_ANTI_JOIN_FLAG;
    }

    /* Outer-joined CTE_LOOKUP intermediate of an aggregating main
     * query: request the row-shaped outer protocol from DBLQH.  On a
     * miss the reply is a NULL-extended result row + CONF (instead of
     * REF), so the chained next op is still driven for the unmatched
     * parent row (LEFT JOIN semantics); combined with the ANTI flag
     * above, a found match REFs instead so the matched parent row is
     * dropped (anti-join semantics).  parseDA guaranteed at least a
     * CORR_FACTOR32 read + T_EXPECT_TRANSID_AI for these nodes.  Not
     * set for pass-through (non-aggregate) requests: those keep the
     * REF-on-miss protocol and the API's NULL-fill handling. */
    if ((requestPtr.p->m_bits & Request::RT_AGGREGATE) != 0 &&
        treeNodePtr.p->m_cteId == RNIL &&
        (treeNodePtr.p->m_bits &
         (TreeNode::T_AGGREGATE_LEAF | TreeNode::T_INNER_JOIN)) == 0) {
      jam();
      lookupFlags |= CteLookupReq::CTE_LOOKUP_OUTER_CHAIN_FLAG;
    }

    DEB_CTE(("(%u) cte_lookup_send: targetNodeId=%u "
             "cteIdx=%u targetAggKey=%u keyLenBytes=%u flags=0x%x",
             instance(), targetNodeId,
             cteIdx, targetAggKey, keyLenBytes, lookupFlags));

    /* G2a probe-outcome cache (cte_single_group_plan.md): for
     * single-row / single-group CTEs, serve a repeated byte-identical
     * MISSING key locally instead of round-tripping to the owner.
     * Eligibility mirrors the determinism argument: the post-READY
     * state is immutable and holds at most one group, so a probe's
     * outcome is a pure function of its key bytes — PROVIDED the
     * attrinfo is not per-row-constructed (a jump-table filter with
     * parent linked operands makes outcomes row-dependent), the
     * outer-chain protocol is not in play (its miss is a NULL row +
     * CONF, nothing cacheable in G2a), and the probing tree node owns
     * the slot (each node can carry a different constant filter). */
    CteContext &cacheCtx = requestPtr.p->m_cteContexts[cteIdx];
    const bool cacheEligible =
        (singleRowCte || singleGroupCte) &&
        !(treeNodePtr.p->m_bits & TreeNode::T_ATTRINFO_CONSTRUCTED) &&
        !(lookupFlags & CteLookupReq::CTE_LOOKUP_OUTER_CHAIN_FLAG) &&
        keyPtr.sz <= MAX_KEY_SIZE_IN_WORDS;
    if (cacheEligible &&
        (cacheCtx.m_cacheKind == CteContext::CACHE_MISS ||
         cacheCtx.m_cacheKind == CteContext::CACHE_ROW) &&
        cacheCtx.m_cacheFillTreeNodeI == treeNodePtr.i &&
        cacheCtx.m_cachedKeyLen == keyPtr.sz) {
      Uint32 probeKey[MAX_KEY_SIZE_IN_WORDS + 1];
      Uint32 cachedKey[MAX_KEY_SIZE_IN_WORDS + 1];
      copy(probeKey, keyPtr);
      SegmentedSectionPtr ckPtr;
      getSection(ckPtr, cacheCtx.m_cachedKeyPtrI);
      copy(cachedKey, ckPtr);
      if (memcmp(probeKey, cachedKey, keyPtr.sz * sizeof(Uint32)) == 0 &&
          cacheCtx.m_cacheKind == CteContext::CACHE_MISS) {
        jam();
        /* Served miss: nothing is sent, so no counter moves — the
         * probe never incremented outstanding.  Replicate the
         * GROUP_NOT_FOUND REF arm's only side effect: the outer-join
         * agg-feed NULL-row injection (inner joins drop the row;
         * direct-to-API outer joins NULL-fill by correlation absence
         * at the API). */
        DEB_CTE(("(%u) cte_lookup_send: cached MISS served, node=%u",
                 instance(), treeNodePtr.p->m_node_no));
        releaseSection(keyInfoPtrI);
        const bool missOuterJoin =
            (treeNodePtr.p->m_bits & TreeNode::T_INNER_JOIN) == 0;
        const bool missAggFeed =
            (treeNodePtr.p->m_bits & TreeNode::T_AGGREGATE_LEAF) != 0;
        /* Root probes (no scan ancestor) have no parent row to
         * NULL-extend — mirror the REF arm's root guard.  The parent
         * row is still in hand here: NULL-extend rowRef itself, as the
         * NULL-key arm above does. */
        if (missOuterJoin && missAggFeed &&
            treeNodePtr.p->m_scanAncestorPtrI != RNIL) {
          jam();
          ndbassert(treeNodePtr.p->m_node_no < 64);
          const Uint64 nullNodes = 1ULL << treeNodePtr.p->m_node_no;
          Uint32 nerr = sendJoinAggNullRow(signal, requestPtr, treeNodePtr,
                                           rowRef,
                                           /*parentLevelAdjust=*/0,
                                           nullNodes);
          if (unlikely(nerr != 0)) {
            jam();
            abort(signal, requestPtr, nerr);
          }
        }
        return;
      }
      if (memcmp(probeKey, cachedKey, keyPtr.sz * sizeof(Uint32)) == 0) {
        jam();
        /* G2b served row: impersonate DBLQH's API delivery from the
         * cached [fRef, fData, payload...] section.  The payload is
         * byte-identical to what DBLQH would flush for this key except
         * for the correlation words, which carry the FILL probe's
         * parent correlation — patch every CORR_FACTOR32/64 entry with
         * THIS probe's correlation so the API joins the row to the
         * right parent.  Nothing is sent to DBLQH, so no outstanding
         * moves; the API row is accounted exactly like the CONF arm's
         * m_rows++ (SCAN_FRAGCONF completedOps). */
        DEB_CTE(("(%u) cte_lookup_send: cached ROW served, node=%u len=%u",
                 instance(), treeNodePtr.p->m_node_no,
                 cacheCtx.m_cachedRowLen));
        releaseSection(keyInfoPtrI);
        /* Scratch: m_buffer0 is free here — its only probe-path use is
         * transient xfrm scratch inside cte_lookup_hash_key (m_buffer1
         * may hold the CALLER's linearized parent row — never touch). */
        ndbrequire(cacheCtx.m_cachedRowLen > 2 &&
                   cacheCtx.m_cachedRowLen <= NDB_ARRAY_SIZE(m_buffer0));
        SegmentedSectionPtr rowPtr;
        getSection(rowPtr, cacheCtx.m_cachedRowPtrI);
        ndbrequire(rowPtr.sz == cacheCtx.m_cachedRowLen);
        copy(m_buffer0, rowPtr);
        const Uint32 fRef = m_buffer0[0];
        const Uint32 fData = m_buffer0[1];
        Uint32 *payload = &m_buffer0[2];
        const Uint32 payloadLen = cacheCtx.m_cachedRowLen - 2;
        const Uint32 corrVal = treeNodePtr.p->m_send.m_correlation;
        Uint32 p = 0;
        while (p < payloadLen) {
          const Uint32 attrId = AttributeHeader::getAttributeId(payload[p]);
          const Uint32 dataSize = AttributeHeader::getDataSize(payload[p]);
          if (attrId == AttributeHeader::CORR_FACTOR32 && dataSize >= 1) {
            payload[p + 1] = corrVal;
          } else if (attrId == AttributeHeader::CORR_FACTOR64 &&
                     dataSize >= 2) {
            payload[p + 1] = corrVal;
            /* payload[p + 2] = root receiver id — unchanged. */
          }
          p += 1 + dataSize;
        }
        TransIdAI *transIdAI = (TransIdAI *)signal->getDataPtrSend();
        transIdAI->connectPtr = fData;
        transIdAI->transId[0] = requestPtr.p->m_transId[0];
        transIdAI->transId[1] = requestPtr.p->m_transId[1];
        LinearSectionPtr lsp[1];
        lsp[0].p = payload;
        lsp[0].sz = payloadLen;
        sendSignal(fRef, GSN_TRANSID_AI, signal,
                   TransIdAI::HeaderLength, JBB, lsp, 1);
        if (requestPtr.p->m_aggNodes.isclear() &&
            treeNodePtr.p->m_cteId == RNIL) {
          requestPtr.p->m_rows++;
        }
        return;
      }
    } else if (cacheEligible &&
               cacheCtx.m_cacheKind == CteContext::CACHE_NONE) {
      jam();
      /* First eligible probe: claim the slot.  A GROUP_NOT_FOUND REF
       * with this correlation turns it into a cached MISS; a CONF with
       * this correlation and a row section (the G2b dual-ship) turns
       * it into a cached ROW; a CONF without a section parks it as
       * ROW_EXISTS. */
      Uint32 dupKeyI = RNIL;
      if (dupSection(dupKeyI, keyInfoPtrI)) {
        cacheCtx.m_cachedKeyPtrI = dupKeyI;
        cacheCtx.m_cachedKeyLen = keyPtr.sz;
        cacheCtx.m_cacheFillTreeNodeI = treeNodePtr.i;
        cacheCtx.m_cacheFillCorrelation =
            treeNodePtr.p->m_send.m_correlation;
        cacheCtx.m_cacheKind = CteContext::CACHE_FILLING;
        /* G2b: when the probe is a row-delivery LEAF (result payload
         * flushed straight to the API, nothing consumed in DBSPJ),
         * ask DBLQH to dual-ship the API payload on the CONF so a
         * hit becomes servable from cache too. */
        if (treeNodePtr.p->isLeaf() &&
            !(treeNodePtr.p->m_bits & TreeNode::T_AGGREGATE_LEAF)) {
          jam();
          lookupFlags |= CteLookupReq::CTE_LOOKUP_CACHE_FILL_FLAG;
        }
      }
      /* dupSection failure: skip filling, probe proceeds normally. */
    }

    // Duplicate AttrInfo section (reused across lookups)
    Uint32 attrInfoPtrI = RNIL;
    if (treeNodePtr.p->m_send.m_attrInfoPtrI != RNIL) {
      jam();
      if (!dupSection(attrInfoPtrI, treeNodePtr.p->m_send.m_attrInfoPtrI)) {
        jam();
        err = DbspjErr::OutOfSectionMemory;
        break;
      }
    }

    // Count expected replies — same pattern as lookup_send:
    // CONF/REF + optional TRANSID_AI (residual CORR_FACTOR to DBSPJ).
    Uint32 cnt = 0;
    if (requestPtr.p->isScan() || !treeNodePtr.p->isLeaf())
      cnt++;
    if (treeNodePtr.p->m_bits & TreeNode::T_EXPECT_TRANSID_AI)
      cnt++;

    // Determine joinAggStateKey: when CTE_LOOKUP is an aggregate leaf,
    // the result feeds into a JoinAggInterpreter instead of going to API.
    const Uint32 joinAggStateKey =
        cte_lookup_join_agg_key(requestPtr, treeNodePtr, targetNodeId);

    // Build and send CTE_LOOKUP_REQ with correlation + result routing
    CteLookupReq *req =
        reinterpret_cast<CteLookupReq *>(signal->getDataPtrSend());
    req->senderRef = reference();
    req->senderData = treeNodePtr.i;
    req->aggStateKey = targetAggKey;
    req->keyLen = keyLenBytes;
    req->resultRef = treeNodePtr.p->m_cteLookup_data.m_api_resultRef;
    req->resultData = requestPtr.p->m_rootResultData;
    req->routeRef = requestPtr.p->m_senderRef;
    req->correlation = treeNodePtr.p->m_send.m_correlation;
    req->joinAggStateKey = joinAggStateKey;
    req->flags = lookupFlags;

    SectionHandle handle(this);
    getSection(handle.m_ptr[CteLookupReq::KeySectionNum], keyInfoPtrI);
    handle.m_cnt = 1;
    if ((treeNodePtr.p->m_bits & TreeNode::T_ATTRINFO_CONSTRUCTED) &&
        attrInfoPtrI != RNIL) {
      /* Linked parent columns present: expand m_attrParamPattern with
       * the parent row data (cte_lookup_expand_attrinfo). */
      jam();
      err = cte_lookup_expand_attrinfo(requestPtr, treeNodePtr, rowRef,
                                       attrInfoPtrI);
      if (unlikely(err != 0)) {
        jam();
        break;
      }
      getSection(handle.m_ptr[CteLookupReq::AttrInfoSectionNum], attrInfoPtrI);
      handle.m_cnt = 2;
    } else if (attrInfoPtrI != RNIL &&
               (joinAggStateKey == RNIL ||
                (treeNodePtr.p->m_bits & TreeNode::T_ATTR_INTERPRETED))) {
      /* No linked parent columns.  Non-agg path: send base AttrInfo
       * for FLUSH_AI formatting (and any attached filter program).
       * Agg-feed path with a setInterpretedCode() filter: forward the
       * base AttrInfo (5-word header + filter program) so the DBLQH
       * filter gate can execute it against the CTE group row before
       * the agg feed. */
      jam();
      getSection(handle.m_ptr[CteLookupReq::AttrInfoSectionNum], attrInfoPtrI);
      handle.m_cnt = 2;
    } else if (attrInfoPtrI != RNIL) {
      // Agg feed path without linked columns or filter — release
      releaseSection(attrInfoPtrI);
    }

    // Agg feed path: only CONF expected (no TRANSID_AI to DBSPJ)
    if (joinAggStateKey != RNIL) {
      cnt = 1;
    }

    /* CTE_LOOKUP_REQ may execute on any query worker: the source CTE
     * hash table is immutable once CTE_READY, the probe hashes in the
     * executing thread's xfrm scratch (D26), and an agg feed lands in
     * the executing thread's per-thread interpreter (MUTEX_FREE),
     * merged at the target's COMPLETE.  Distribute across the owner
     * LDM's round-robin group instead of serializing every probe on
     * the owner instance: local sends pick a worker via
     * get_lqhkeyreq_ref (as JOIN_AGG_NULL_ROW_REQ does), remote sends
     * address V_QUERY so the receiver's Trpman::distribute_signal
     * picks the worker (as LQHKEYREQ does).  Owner pinning remains
     * for the state-mutating signals (JOIN_AGG_COMPLETE /
     * REDISTRIBUTE / RELEASE). */
    Uint32 ref;
    if (targetNodeId == getOwnNodeId()) {
      jam();
      ref = get_lqhkeyreq_ref(&c_tc->m_distribution_handle,
                              targetOwnerInstance);
    } else {
      jam();
      ref = numberToRef(V_QUERY, targetOwnerInstance, targetNodeId);
    }
    DEB_CTE(("(%u) cte_lookup_send: SENDING CTE_LOOKUP_REQ to ref=0x%x "
             "aggStateKey=%u keyLen=%u corr=0x%x resultRef=0x%x "
             "resultData=0x%x rootResultData=0x%x cnt=%u joinAgg=%u",
             instance(), ref, targetAggKey, keyLenBytes,
             req->correlation, req->resultRef,
             req->resultData, requestPtr.p->m_rootResultData, cnt,
             joinAggStateKey));
    sendSignal(ref, GSN_CTE_LOOKUP_REQ, signal,
               CteLookupReq::SignalLength, JBB, &handle);

    // Mark node active and track outstanding (same as lookup_send)
    requestPtr.p->m_completed_tree_nodes.clear(treeNodePtr.p->m_node_no);
    requestPtr.p->m_outstanding += cnt;
    treeNodePtr.p->m_cteLookup_data.m_outstanding += cnt;
    treeNodePtr.p->m_cteLookup_data.m_nodeOutstanding[targetNodeId] += cnt;
    DEB_CTE(("(%u) cte_lookup_send: outstanding after: req=%u node=%u",
             instance(), requestPtr.p->m_outstanding,
             treeNodePtr.p->m_cteLookup_data.m_outstanding));
    return;
  } while (0);

  // Error handling
  DEB_CTE(("(%u) cte_lookup_send: ERROR err=%u", instance(), err));
  if (keyInfoPtrI != RNIL) {
    releaseSection(keyInfoPtrI);
  }
  if (err != 0) {
    jam();
    abort(signal, requestPtr, err);
  }
}

/**
 * The joinAggStateKey of a CTE lookup that is an aggregation leaf: the
 * state on owner node 'targetNodeId' of the aggregation the lookup
 * feeds (the main query's, or that of the CTE whose body holds the
 * lookup) and the lookup's leaf index.  RNIL for a lookup that is not a
 * leaf: its rows go to the API or to DBSPJ.
 */
Uint32 Dbspj::cte_lookup_join_agg_key(Ptr<Request> requestPtr,
                                      Ptr<TreeNode> treeNodePtr,
                                      Uint32 targetNodeId) {
  if ((treeNodePtr.p->m_bits & TreeNode::T_AGGREGATE_LEAF) == 0) {
    return RNIL;
  }
  jam();
  Uint32 baseKey;
  if (treeNodePtr.p->m_cteId != RNIL) {
    // Inside a CTE subtree: feed into enclosing CTE's aggregation
    Uint32 encCteIdx = RNIL;
    for (Uint32 i = 0; i < requestPtr.p->m_numCtes; i++) {
      if (requestPtr.p->m_cteContexts[i].m_cteId == treeNodePtr.p->m_cteId) {
        encCteIdx = i;
        break;
      }
    }
    ndbrequire(encCteIdx != RNIL);
    baseKey =
        requestPtr.p->m_cteAggStateKeys[encCteIdx * MAX_NDB_NODES +
                                        targetNodeId];
  } else {
    // Main query: feed into main aggregation
    baseKey = requestPtr.p->m_aggStateKeys[targetNodeId];
  }
  /* P2c: this path runs post-READY / post-START_MAIN, after the
   * P2b carriers installed real keys — RNIL here means a carrier
   * bug (encode would mangle it into a live-looking key). */
  ndbrequire(baseKey != RNIL);
  const Uint32 leafIdx = treeNodePtr.p->m_agg_leaf_index;
  return JoinAggregationState::encodeAggStateKey(baseKey, leafIdx);
}

/**
 * Linked parent columns present (T_ATTRINFO_CONSTRUCTED): expand
 * m_attrParamPattern with the parent row data into attrInfoPtrI, a copy
 * of the node's AttrInfo, same mechanism as lookup_parent_row.  The
 * expanded AttrInfo carries the parent's linked columns in the
 * interpreter subroutine section so DBLQH can prepend them to the CTE
 * result columns in linked_attr_data — consumed by cteLookupAggFeed on
 * the agg-feed path, and by runCteFilter / buildCteLinkedBuffer on the
 * non-agg (row emit) path too (cte_filter_phase_i26.md: real-column-vs-
 * CTE-output filter atoms reference parent linked columns; the row-emit
 * path previously never expanded, which was the single kernel gap).
 * A batched lookup carries one such AttrInfo per key.  On an error the
 * section is released and attrInfoPtrI is RNIL.
 */
Uint32 Dbspj::cte_lookup_expand_attrinfo(Ptr<Request> requestPtr,
                                         Ptr<TreeNode> treeNodePtr,
                                         const RowPtr &rowRef,
                                         Uint32 &attrInfoPtrI) {
  Uint32 org_size;
  {
    SegmentedSectionPtr ptr;
    getSection(ptr, attrInfoPtrI);
    org_size = ptr.sz;
  }
  Uint32 paramLen = 0;
  if (unlikely(!appendToSection(attrInfoPtrI, &paramLen, 1))) {
    jam();
    releaseSection(attrInfoPtrI);
    attrInfoPtrI = RNIL;
    return DbspjErr::OutOfSectionMemory;
  }
  bool hasNull;
  LocalArenaPool<DataBufferSegment<14>> pool(requestPtr.p->m_arena,
                                             m_dependency_map_pool);
  Local_pattern_store pattern(pool, treeNodePtr.p->m_attrParamPattern);
  const Uint32 err = expand(attrInfoPtrI, pattern, rowRef, hasNull,
                            true /* addTableMeta */);
  if (unlikely(err != 0)) {
    jam();
    releaseSection(attrInfoPtrI);
    attrInfoPtrI = RNIL;
    return err;
  }

  SegmentedSectionPtr ptr;
  getSection(ptr, attrInfoPtrI);
  const Uint32 new_size = ptr.sz;
  paramLen = new_size - org_size;
  writeToSection(attrInfoPtrI, org_size, &paramLen, 1);

  Uint32 *sectionptrs = ptr.p->theData;
  sectionptrs[4] = paramLen;

  DEB_CTE(("(%u) cte_lookup_send: expanded linked attrs: "
           "org_size=%u new_size=%u paramLen=%u",
           instance(), org_size, new_size, paramLen));
  return 0;
}

/**
 * MODULE CTE LOOKUP BATCH (cte_lookup_batch_plan.md)
 *
 * A CTE lookup that feeds an aggregation (T_AGGREGATE_LEAF) probes a
 * grouped CTE once per parent row.  Rather than a CTE_LOOKUP_REQ per
 * row, such a lookup appends the key of each parent row (and the row's
 * AttrInfo, when it carries parent columns) to an open buffer of the
 * owner node, and sends a buffer as one CTE_LOOKUP_BATCH_REQ when it
 * holds MaxKeys keys or MaxSectionWords words, and when the parent batch
 * is complete.  The owner probes every key, feeds the hits and, for a
 * LEFT JOIN, the NULL-extended rows of the misses itself, and answers
 * once per batch.
 *
 * A CTE lookup in the middle of an aggregation chain, whose rows drive
 * the next tree nodes, batches too (cte_lookup_batch_intermediate_plan.md,
 * CteLookupData::m_batchRows).  Each key entry carries the probe's
 * correlation; the owner builds the row a single probe sends in a
 * TRANSID_AI (or the NULL-extended row of an outer-chain miss) and sends
 * the rows of the batch in its CONF.  execCTE_LOOKUP_CONF runs each row
 * through handleReceivedRow, then counts the batch reply once; a reply of
 * more rows than a signal has time for goes on from a CONTINUEB
 * (cte_lookup_batch_runRows).
 *
 * Accounting: opening a buffer raises the request's, the node's and
 * m_nodeOutstanding[owner]'s outstanding count by one, and the reply of
 * its batch lowers them (cte_lookup_countReplies).  The node and the
 * request therefore cannot complete while a buffer is open, and a
 * buffer that will never be sent (abort, node failure) is released with
 * its count.
 */

/* The flags of a batch of this node: LEFT for an outer join, and how the
 * AttrInfo goes, as cte_lookup_send sends it on the aggregation path.  A
 * node in the middle of an aggregation chain (m_batchRows) asks for its
 * rows (ROWS_TO_SENDER), OUTER_CHAIN for an outer join as cte_lookup_send
 * sets CTE_LOOKUP_OUTER_CHAIN_FLAG, and always sends its AttrInfo, which
 * holds its final read, as cte_lookup_send does for a row-returning
 * probe. */
Uint32 Dbspj::cte_lookup_batch_flags(Ptr<TreeNode> treeNodePtr) const {
  const Uint32 bits = treeNodePtr.p->m_bits;
  const bool batchRows = treeNodePtr.p->m_cteLookup_data.m_batchRows;
  Uint32 flags = 0;
  if (batchRows) {
    flags |= CteLookupBatchReq::ROWS_TO_SENDER_FLAG;
    if ((bits & TreeNode::T_INNER_JOIN) == 0) {
      flags |= CteLookupBatchReq::OUTER_CHAIN_FLAG;
    }
  } else if ((bits & TreeNode::T_INNER_JOIN) == 0) {
    flags |= CteLookupBatchReq::LEFT_JOIN_FLAG;
  }
  if (treeNodePtr.p->m_send.m_attrInfoPtrI != RNIL) {
    if (bits & TreeNode::T_ATTRINFO_CONSTRUCTED) {
      flags |= CteLookupBatchReq::PER_KEY_ATTRINFO_FLAG;
    } else if (batchRows || (bits & TreeNode::T_ATTR_INTERPRETED)) {
      flags |= CteLookupBatchReq::SHARED_ATTRINFO_FLAG;
    }
  }
  return flags;
}

/**
 * Decide, once the request is built and the CTE flags are known, which
 * CTE lookups batch their probes (cte_lookup_batch_plan.md section 3).
 * All or nothing per request: no lookup batches unless every owner node
 * of every CTE supports CTE_LOOKUP_BATCH_REQ.  A lookup batches when
 * it is an aggregation leaf of the main query (a lookup in a CTE body,
 * feeding that CTE, stays per row in this first version: a later
 * step), with a parent row to probe for (a scan
 * ancestor), INNER (also a semi join) or LEFT, not anti, on a CTE
 * without a constant owner (single-row, LIMIT, single-group), with no
 * subset key positions and no rows of its own for DBSPJ; or when it is
 * an aggregation ancestor of the main query with those properties whose
 * rows go only to DBSPJ (m_batchRows,
 * cte_lookup_batch_intermediate_plan.md).  Whether the
 * CTE is grouped (not scalar) is only known from the CTE's state, so
 * cte_lookup_send checks that per probe.  Its parent batch completion
 * is reported to it (T_NEED_REPORT_BATCH_COMPLETED), to send its open
 * buffers.
 */
void Dbspj::cte_lookup_plan_batching(Ptr<Request> requestPtr) {
  if (!requestPtr.p->isScan() || requestPtr.p->m_numCtes == 0 ||
      requestPtr.p->m_cteOwnerCount == nullptr ||
      requestPtr.p->m_cteAggStateKeys == nullptr) {
    return;
  }
  for (Uint32 c = 0; c < requestPtr.p->m_numCteKeyBlocks; c++) {
    const Uint32 numOwners = cteOwnerCount(requestPtr.p, c);
    for (Uint32 k = 0; k < numOwners; k++) {
      const Uint32 nodeId = cteOwnerNode(requestPtr.p, c, k);
      if (!ndbd_support_cte_lookup_batch(getNodeInfo(nodeId).m_version)) {
        jam();
        DEB_CTE(("(%u) cte_lookup_plan_batching: node %u is too old",
                 instance(), nodeId));
        return;
      }
    }
  }

  /* The tree nodes that do not report the completion of each of their
   * batches.  A CTE scan sets its completed bit only when the whole scan
   * has ended (cte_scan_checkComplete), so a lookup after it would hear
   * of its parent batch only at the end of the scan: its open buffers
   * would hold the request's batch forever.  Such lookups stay per row.
   * Fragment scans and lookups report every batch (handleTreeNodeComplete
   * after their last row of the batch). */
  TreeNodeBitMask unreported;
  {
    Local_TreeNode_list list(m_treenode_pool, requestPtr.p->m_nodes);
    Ptr<TreeNode> nodePtr;
    for (list.first(nodePtr); !nodePtr.isNull(); list.next(nodePtr)) {
      if (nodePtr.p->m_info != &g_ScanFragOpInfo &&
          nodePtr.p->m_info != &g_LookupOpInfo &&
          nodePtr.p->m_info != &g_CteLookupOpInfo) {
        unreported.set(nodePtr.p->m_node_no);
      }
    }
  }

  Local_TreeNode_list list(m_treenode_pool, requestPtr.p->m_nodes);
  Ptr<TreeNode> treeNodePtr;
  for (list.first(treeNodePtr); !treeNodePtr.isNull(); list.next(treeNodePtr)) {
    if (treeNodePtr.p->m_info != &g_CteLookupOpInfo) {
      continue;
    }
    CteLookupData &data = treeNodePtr.p->m_cteLookup_data;
    const Uint32 bits = treeNodePtr.p->m_bits;
    Uint32 cteFlags = 0;
    bool cteFound = false;
    for (Uint32 i = 0; i < requestPtr.p->m_numCtes; i++) {
      if (requestPtr.p->m_cteContexts[i].m_cteId == data.m_cteId) {
        cteFlags = requestPtr.p->m_cteContexts[i].m_flags;
        cteFound = true;
        break;
      }
    }
    const bool antiJoin = (bits & TreeNode::T_FIRST_MATCH) != 0 &&
                          (bits & TreeNode::T_INNER_JOIN) == 0;
    const bool leftJoin = (bits & TreeNode::T_INNER_JOIN) == 0;
    const Uint32 constantOwner = QN_CteSubtreeNode::CTE_SINGLE_ROW |
                                 QN_CteSubtreeNode::CTE_LIMIT |
                                 QN_CteSubtreeNode::CTE_SINGLE_GROUP;
    /* What both kinds of batching lookup share: a main-query lookup on a
     * grouped CTE without a constant owner, with a parent row to probe
     * for (a scan ancestor), INNER or LEFT but not anti, and not under or
     * after a CTE scan. */
    if (!cteFound ||
        /* A lookup in a CTE body: per row in this first version */
        treeNodePtr.p->m_cteId != RNIL ||
        (bits & TreeNode::T_CTE_SCAN) != 0 ||
        antiJoin ||
        treeNodePtr.p->m_parentPtrI == RNIL ||
        treeNodePtr.p->m_scanAncestorPtrI == RNIL ||
        treeNodePtr.p->m_predecessors.overlaps(unreported) ||
        data.m_numKeyPositions != 0 ||
        (cteFlags & constantOwner) != 0) {
      continue;
    }
    if ((bits & TreeNode::T_AGGREGATE_LEAF) != 0) {
      /* An aggregation leaf (cte_lookup_batch_plan.md): the owner feeds
       * the hits and the NULL rows of a LEFT JOIN into the aggregation,
       * and only the CONF comes back. */
      if ((bits & TreeNode::T_EXPECT_TRANSID_AI) != 0 ||
          (leftJoin && data.m_numResultCols > 0 &&
           data.m_virtTypeInfo == nullptr)) {
        continue;
      }
      jam();
    } else {
      /* In the middle of an aggregation chain
       * (cte_lookup_batch_intermediate_plan.md): an aggregation ancestor
       * of the main query, whose rows go only to DBSPJ (parseDA's
       * suppressFlushAI holds: an aggregation request and not a leaf, so
       * no user projection and no FLUSH_AI), read by its own final read
       * (T_EXPECT_TRANSID_AI).  The rows come back in the CONF of each
       * batch, and drive the next tree nodes as a TRANSID_AI does. */
      if ((requestPtr.p->m_bits & Request::RT_AGGREGATE) == 0 ||
          (bits & TreeNode::T_AGGREGATE_ANCESTOR) == 0 ||
          (bits & TreeNode::T_EXPECT_TRANSID_AI) == 0 ||
          (bits & TreeNode::T_USER_PROJECTION) != 0 ||
          treeNodePtr.p->m_send.m_attrInfoPtrI == RNIL) {
        continue;
      }
      jam();
      data.m_batchRows = true;
    }
    data.m_batching = true;
    treeNodePtr.p->m_bits |= TreeNode::T_NEED_REPORT_BATCH_COMPLETED;
    DEB_CTE(("(%u) cte_lookup_plan_batching: node %u batches (cteId=%u "
             "%s%s)",
             instance(), treeNodePtr.p->m_node_no, data.m_cteId,
             leftJoin ? "LEFT" : "INNER",
             data.m_batchRows ? ", rows to DBSPJ" : ""));
  }
}

/* Whether CTE 'cteIdx' is grouped (not scalar), from its state on this
 * node.  False when this node has no state for it: the probe then goes
 * alone, as without batching. */
bool Dbspj::cte_lookup_cte_grouped(Ptr<Request> requestPtr, Uint32 cteIdx) {
  if (requestPtr.p->m_cteAggStateKeys == nullptr) {
    return false;
  }
  const Uint32 localCteAggKey =
      requestPtr.p->m_cteAggStateKeys[cteIdx * MAX_NDB_NODES + getOwnNodeId()];
  JoinAggregationState *localCteState = getJoinAggState(localCteAggKey);
  if (localCteState == nullptr) {
    jam();
    return false;
  }
  const JoinAggInterpreter *localCteInterp =
      (localCteState->m_strategy == JoinAggregationState::MUTEX_FREE)
          ? localCteState->m_per_thread_interpreters[0]
          : localCteState->m_agg_interpreter;
  return localCteInterp != nullptr && localCteInterp->n_gb_cols() > 0;
}

/**
 * Append the key of the parent row rowRef (keyInfoPtrI, kept by the
 * caller) to the open batch of owner node 'ownerNode', opening one when
 * there is none, and send the batch at the key cap.  With
 * T_ATTRINFO_CONSTRUCTED the key's AttrInfo goes with it, expanded from
 * the parent row as for a single probe.  'appended' stays false, with
 * no error, when this key's entry cannot fit in any batch: the caller
 * probes it alone.  On an error a buffer that is already open stays
 * open; the caller aborts the request, and cte_lookup_abort releases it.
 */
Uint32 Dbspj::cte_lookup_append(Signal *signal, Ptr<Request> requestPtr,
                                Ptr<TreeNode> treeNodePtr,
                                const RowPtr &rowRef, Uint32 keyInfoPtrI,
                                Uint32 ownerNode, bool &appended) {
  appended = false;
  CteLookupData &data = treeNodePtr.p->m_cteLookup_data;
  const Uint32 batchFlags = cte_lookup_batch_flags(treeNodePtr);

  /* The key entry: [keyLenBytes][key words], for a node whose rows come
   * back (ROWS_TO_SENDER) [correlation][keyLenBytes][key words]: the
   * correlation cte_lookup_parent_row set for this parent row, which a
   * single probe sends as CteLookupReq::correlation. */
  SegmentedSectionPtr keyPtr;
  getSection(keyPtr, keyInfoPtrI);
  if (unlikely(keyPtr.sz > MAX_KEY_SIZE_IN_WORDS)) {
    jam();
    return DbspjErr::CteKeyTooLong;
  }
  const Uint32 corrWords = CteLookupBatchReq::keyEntryCorrWords(batchFlags);
  Uint32 keyEntry[MAX_KEY_SIZE_IN_WORDS + 2];
  if (corrWords > 0) {
    keyEntry[0] = treeNodePtr.p->m_send.m_correlation;
  }
  keyEntry[corrWords] = keyPtr.sz * sizeof(Uint32);
  copy(&keyEntry[corrWords + 1], keyPtr);
  const Uint32 keyEntryWords = corrWords + 1 + keyPtr.sz;

  /* The AttrInfo entry: [lenWords][AttrInfo with the parent columns].
   * Built in m_buffer0: its only use on the probe path, the xfrm
   * scratch of cte_lookup_hash_key, is over. */
  Uint32 attrEntryWords = 0;
  if (batchFlags & CteLookupBatchReq::PER_KEY_ATTRINFO_FLAG) {
    jam();
    Uint32 attrInfoPtrI = RNIL;
    if (unlikely(!dupSection(attrInfoPtrI,
                             treeNodePtr.p->m_send.m_attrInfoPtrI))) {
      jam();
      return DbspjErr::OutOfSectionMemory;
    }
    const Uint32 err = cte_lookup_expand_attrinfo(requestPtr, treeNodePtr,
                                                  rowRef, attrInfoPtrI);
    if (unlikely(err != 0)) {
      jam();
      return err;
    }
    SegmentedSectionPtr attrPtr;
    getSection(attrPtr, attrInfoPtrI);
    if (unlikely(attrPtr.sz >= CteLookupBatchReq::MaxSectionWords)) {
      jam();
      releaseSection(attrInfoPtrI);
      return 0;  // Probed alone
    }
    m_buffer0[0] = attrPtr.sz;
    copy(&m_buffer0[1], attrPtr);
    attrEntryWords = 1 + attrPtr.sz;
    releaseSection(attrInfoPtrI);
  }

  /* The words of a batch besides its entries: a shared AttrInfo and the
   * NULL-row type words. */
  Uint32 fixedWords = 0;
  if (batchFlags & CteLookupBatchReq::SHARED_ATTRINFO_FLAG) {
    SegmentedSectionPtr sharedPtr;
    getSection(sharedPtr, treeNodePtr.p->m_send.m_attrInfoPtrI);
    fixedWords += sharedPtr.sz;
  }
  if (batchFlags & CteLookupBatchReq::LEFT_JOIN_FLAG) {
    fixedWords += 2 * data.m_numResultCols;
  }
  const Uint32 entryWords = keyEntryWords + attrEntryWords;
  if (unlikely(fixedWords + entryWords > CteLookupBatchReq::MaxSectionWords)) {
    jam();
    return 0;  // Probed alone
  }

  /* An entry that would overflow the open batch: send that first. */
  if (data.m_batchOpen.get(ownerNode)) {
    Uint32 usedWords = 0;
    SegmentedSectionPtr usedPtr;
    getSection(usedPtr, data.m_batchKeyPtrI[ownerNode]);
    usedWords += usedPtr.sz;
    if (data.m_batchAttrPtrI[ownerNode] != RNIL) {
      getSection(usedPtr, data.m_batchAttrPtrI[ownerNode]);
      usedWords += usedPtr.sz;
    }
    if (fixedWords + usedWords + entryWords >
        CteLookupBatchReq::MaxSectionWords) {
      jam();
      const Uint32 err =
          cte_lookup_flush(signal, requestPtr, treeNodePtr, ownerNode);
      if (unlikely(err != 0)) {
        jam();
        return err;
      }
    }
  }

  if (!data.m_batchOpen.get(ownerNode)) {
    jam();
    /* A new buffer: one outstanding count until its batch is answered,
     * so that neither this node nor the request completes before the
     * flush (handleTreeNodeComplete, handleJoinAggNextBatch). */
    data.m_batchOpen.set(ownerNode);
    data.m_batchKeyPtrI[ownerNode] = RNIL;
    data.m_batchAttrPtrI[ownerNode] = RNIL;
    data.m_batchKeyCount[ownerNode] = 0;
    requestPtr.p->m_completed_tree_nodes.clear(treeNodePtr.p->m_node_no);
    requestPtr.p->m_outstanding++;
    data.m_outstanding++;
    data.m_nodeOutstanding[ownerNode]++;
  }

  if (unlikely(!appendToSection(data.m_batchKeyPtrI[ownerNode], keyEntry,
                                keyEntryWords))) {
    jam();
    return DbspjErr::OutOfSectionMemory;
  }
  if (attrEntryWords > 0 &&
      unlikely(!appendToSection(data.m_batchAttrPtrI[ownerNode], m_buffer0,
                                attrEntryWords))) {
    jam();
    return DbspjErr::OutOfSectionMemory;
  }
  data.m_batchKeyCount[ownerNode]++;
  appended = true;

  const Uint32 maxKeys =
      ERROR_INSERTED(17543) ? Uint32(2) : CteLookupBatchReq::MaxKeys;
  if (data.m_batchKeyCount[ownerNode] >= maxKeys) {
    jam();
    return cte_lookup_flush(signal, requestPtr, treeNodePtr, ownerNode);
  }
  /* An open buffer drains only by its flush.  Once the request is near
   * congestion, send them all: otherwise the buffers of many owner
   * nodes could hold the request above MildlyCongestedLimit while the
   * parent scan is suspended, and nothing would resume it. */
  if (requestPtr.p->m_outstanding >= mildlyCongestedLimit()) {
    jam();
    return cte_lookup_flush_all(signal, requestPtr, treeNodePtr);
  }
  return 0;
}

/**
 * Send the open batch of owner node 'ownerNode' as one
 * CTE_LOOKUP_BATCH_REQ, to the owner's DBLQH as a single probe goes
 * (a local worker by get_lqhkeyreq_ref, V_QUERY remotely), so that
 * consecutive batches to one owner spread over its threads.  The
 * outstanding count the buffer holds is now the batch's.  On an error
 * the buffer is released and its count retired; the caller aborts.
 */
Uint32 Dbspj::cte_lookup_flush(Signal *signal, Ptr<Request> requestPtr,
                               Ptr<TreeNode> treeNodePtr, Uint32 ownerNode) {
  CteLookupData &data = treeNodePtr.p->m_cteLookup_data;
  ndbrequire(data.m_batchOpen.get(ownerNode));
  const Uint32 keyPtrI = data.m_batchKeyPtrI[ownerNode];
  const Uint32 attrPtrI = data.m_batchAttrPtrI[ownerNode];
  const Uint32 numKeys = data.m_batchKeyCount[ownerNode];
  /* The sections are this function's from here on. */
  data.m_batchOpen.clear(ownerNode);
  data.m_batchKeyPtrI[ownerNode] = RNIL;
  data.m_batchAttrPtrI[ownerNode] = RNIL;
  data.m_batchKeyCount[ownerNode] = 0;
  ndbrequire(numKeys > 0 && keyPtrI != RNIL);

  const Uint32 batchFlags = cte_lookup_batch_flags(treeNodePtr);
  Uint32 sharedPtrI = RNIL;
  Uint32 typePtrI = RNIL;
  Uint32 err = 0;
  do {
    Uint32 cteIdx = RNIL;
    for (Uint32 i = 0; i < requestPtr.p->m_numCtes; i++) {
      if (requestPtr.p->m_cteContexts[i].m_cteId == data.m_cteId) {
        cteIdx = i;
        break;
      }
    }
    ndbrequire(cteIdx != RNIL);
    /* The owner may have failed since the buffer was opened: as a single
     * probe, abort rather than send. */
    if (unlikely(!getNodeInfo(ownerNode).m_connected)) {
      jam();
      err = DbspjErr::NodeFailure;
      break;
    }
    if (batchFlags & CteLookupBatchReq::SHARED_ATTRINFO_FLAG) {
      jam();
      if (unlikely(!dupSection(sharedPtrI,
                               treeNodePtr.p->m_send.m_attrInfoPtrI))) {
        jam();
        err = DbspjErr::OutOfSectionMemory;
        break;
      }
    }
    const Uint32 nullCols = (batchFlags & CteLookupBatchReq::LEFT_JOIN_FLAG)
                                ? data.m_numResultCols
                                : 0;
    if (nullCols > 0) {
      jam();
      ndbrequire(data.m_virtTypeInfo != nullptr);
      if (unlikely(!appendToSection(typePtrI, data.m_virtTypeInfo,
                                    2 * nullCols))) {
        jam();
        err = DbspjErr::OutOfSectionMemory;
        break;
      }
    }

    const Uint32 targetAggKey =
        requestPtr.p->m_cteAggStateKeys[cteIdx * MAX_NDB_NODES + ownerNode];
    const Uint32 targetOwnerInstance =
        requestPtr.p->m_cteAggOwnerInstances[cteIdx * MAX_NDB_NODES +
                                             ownerNode];
    ndbrequire(targetOwnerInstance > 0);

    CteLookupBatchReq *req =
        reinterpret_cast<CteLookupBatchReq *>(signal->getDataPtrSend());
    req->senderRef = reference();
    req->senderData = treeNodePtr.i;
    req->aggStateKey = targetAggKey;
    req->joinAggStateKey =
        cte_lookup_join_agg_key(requestPtr, treeNodePtr, ownerNode);
    req->routeRef = requestPtr.p->m_senderRef;
    req->flags = batchFlags;
    req->numKeys = numKeys;
    req->numResultCols = data.m_numResultCols;

    SectionHandle handle(this);
    getSection(handle.m_ptr[CteLookupBatchReq::KeySectionNum], keyPtrI);
    handle.m_cnt = 1;
    const Uint32 attrSectionPtrI =
        (batchFlags & CteLookupBatchReq::PER_KEY_ATTRINFO_FLAG) ? attrPtrI
                                                                : sharedPtrI;
    if (attrSectionPtrI != RNIL) {
      getSection(handle.m_ptr[handle.m_cnt], attrSectionPtrI);
      handle.m_cnt++;
    }
    if (typePtrI != RNIL) {
      ndbassert(handle.m_cnt == CteLookupBatchReq::nullTypeSectionNum(
                                    batchFlags));
      getSection(handle.m_ptr[handle.m_cnt], typePtrI);
      handle.m_cnt++;
    }

    Uint32 ref;
    if (ownerNode == getOwnNodeId()) {
      jam();
      ref = get_lqhkeyreq_ref(&c_tc->m_distribution_handle,
                              targetOwnerInstance);
    } else {
      jam();
      ref = numberToRef(V_QUERY, targetOwnerInstance, ownerNode);
    }
    DEB_CTE(("(%u) cte_lookup_flush: node=%u owner=%u keys=%u flags=0x%x "
             "aggStateKey=%u joinAgg=%u ref=0x%x",
             instance(), treeNodePtr.p->m_node_no, ownerNode, numKeys,
             batchFlags, targetAggKey, req->joinAggStateKey, ref));
    sendSignal(ref, GSN_CTE_LOOKUP_BATCH_REQ, signal,
               CteLookupBatchReq::SignalLength, JBB, &handle);
    return 0;
  } while (0);

  releaseSection(keyPtrI);
  if (attrPtrI != RNIL) {
    releaseSection(attrPtrI);
  }
  if (sharedPtrI != RNIL) {
    releaseSection(sharedPtrI);
  }
  if (typePtrI != RNIL) {
    releaseSection(typePtrI);
  }
  // No reply will come for this batch
  cte_lookup_countReplies(requestPtr, treeNodePtr, ownerNode, 1);
  return err;
}

/* Send every open batch of the node.  Stops at the first error, which
 * the caller aborts the request with: cte_lookup_abort releases the
 * remaining buffers. */
Uint32 Dbspj::cte_lookup_flush_all(Signal *signal, Ptr<Request> requestPtr,
                                   Ptr<TreeNode> treeNodePtr) {
  CteLookupData &data = treeNodePtr.p->m_cteLookup_data;
  Uint32 owner = 0;
  while ((owner = data.m_batchOpen.find(owner + 1)) !=
         NdbNodeBitmask::NotFound) {
    jam();
    const Uint32 err = cte_lookup_flush(signal, requestPtr, treeNodePtr, owner);
    if (unlikely(err != 0)) {
      jam();
      return err;
    }
  }
  return 0;
}

/* Release the open buffer of owner node 'ownerNode' without sending it.
 * The caller retires its outstanding count. */
void Dbspj::cte_lookup_release_batch(Ptr<TreeNode> treeNodePtr,
                                     Uint32 ownerNode) {
  CteLookupData &data = treeNodePtr.p->m_cteLookup_data;
  ndbrequire(data.m_batchOpen.get(ownerNode));
  if (data.m_batchKeyPtrI[ownerNode] != RNIL) {
    releaseSection(data.m_batchKeyPtrI[ownerNode]);
  }
  if (data.m_batchAttrPtrI[ownerNode] != RNIL) {
    releaseSection(data.m_batchAttrPtrI[ownerNode]);
  }
  data.m_batchKeyPtrI[ownerNode] = RNIL;
  data.m_batchAttrPtrI[ownerNode] = RNIL;
  data.m_batchKeyCount[ownerNode] = 0;
  data.m_batchOpen.clear(ownerNode);
}

/**
 * The predecessors of a batched CTE lookup have completed their batch:
 * every parent row of it has been appended (rows deferred by congestion
 * control included, as a suspended predecessor does not report), so
 * send the open buffers.  Set up through T_NEED_REPORT_BATCH_COMPLETED
 * by cte_lookup_plan_batching, as scanFrag_parent_batch_complete is.  It
 * can be called more than once per parent batch; with no open buffer
 * it does nothing.
 */
void Dbspj::cte_lookup_parent_batch_complete(Signal *signal,
                                             Ptr<Request> requestPtr,
                                             Ptr<TreeNode> treeNodePtr) {
  jam();
  if (!treeNodePtr.p->m_cteLookup_data.m_batching ||
      (requestPtr.p->m_state & Request::RS_ABORTING) != 0) {
    return;
  }
  const Uint32 err = cte_lookup_flush_all(signal, requestPtr, treeNodePtr);
  if (unlikely(err != 0)) {
    jam();
    // The caller's ::exec<FOO> calls checkBatchComplete
    abort(signal, requestPtr, err);
  }
}

/**
 * CTE_LOOKUP_CONF — DBLQH found the group in the CTE hash table.
 * Result row was already sent to API via TRANSID_AI (FLUSH_AI).
 * Just decrement outstanding and check batch complete.  The CONF of a
 * batch of a node with m_batchRows carries the rows of the batch, which
 * are run first (cte_lookup_batch_rows).
 */
void Dbspj::execCTE_LOOKUP_CONF(Signal *signal) {
  /* The CONF of a batch with rows comes fragmented when the rows are
   * larger than one message (cte_lookup_batch_intermediate_plan.md). */
  if (unlikely(!assembleFragments(signal))) {
    jam();
    return;
  }
  jamEntry();
  /* Copied: the rows of a batch reply are run before anything else is
   * done here, and they send signals with 'signal'. */
  const CteLookupConf conf =
      *reinterpret_cast<const CteLookupConf *>(signal->getDataPtr());
  const Uint32 senderRef = signal->getSendersBlockRef();
  /* Optional section 0: the G2b dual-shipped API payload
   * ([fRef, fData, payload...]) — present only when the request
   * carried CTE_LOOKUP_CACHE_FILL_FLAG and capture succeeded; or the
   * rows of a batch of a node with m_batchRows. */
  SectionHandle handle(this, signal);

  Ptr<TreeNode> treeNodePtr;
  ndbrequire(m_treenode_pool.getPtr(treeNodePtr, conf.senderData));

  Ptr<Request> requestPtr;
  ndbrequire(m_request_pool.getPtr(requestPtr, treeNodePtr.p->m_requestPtrI));

  /* The CONF of a CTE_LOOKUP_BATCH_REQ (cte_lookup_batch_plan.md): every
   * key of the batch was fed into the aggregation; one outstanding count
   * for the batch, no cache, no row for the API. */
  const bool batchReply =
      conf.correlation == CteLookupBatchReq::BatchCorrelation;

  DEB_CTE(("(%u) execCTE_LOOKUP_CONF: node=%u outstanding=%u/%u batch=%u",
           instance(), treeNodePtr.p->m_node_no,
           treeNodePtr.p->m_cteLookup_data.m_outstanding,
           requestPtr.p->m_outstanding, Uint32(batchReply)));

  if (batchReply && treeNodePtr.p->m_cteLookup_data.m_batchRows) {
    /* A batch in the middle of an aggregation chain
     * (cte_lookup_batch_intermediate_plan.md): its rows first, then the
     * count of the reply.  Counted first, the reply could complete this
     * node, and the parent-batch hook of a batching child would send the
     * child's open buffers before the child had seen these rows.  The
     * sections are released (the rows are drained without running them
     * when the request is aborting). */
    jam();
    if (!cte_lookup_batch_rows(signal, requestPtr, treeNodePtr, handle,
                               senderRef)) {
      /* RONDB-1124: a real-time break before the last row.  The rest of
       * the rows, and then the count of the reply and what follows it
       * here, come from a CONTINUEB (cte_lookup_batch_rowsDone). */
      jam();
      return;
    }
  }

  cte_lookup_countReplies(requestPtr, treeNodePtr, refToNode(senderRef), 1);
  if (requestPtr.p->m_state & Request::RS_ABORTING) {
    releaseSections(handle);
    checkBatchComplete(signal, requestPtr);
    return;
  }

  /* G2a/G2b probe-outcome cache: attribute the CONF to the fill probe
   * via the echoed correlation.  With a dual-shipped row section the
   * slot becomes CACHE_ROW (key kept — later byte-identical keys are
   * served locally); without one it parks as ROW_EXISTS (terminal).
   * A CONF for a DIFFERENT probe leaves the fill in flight. */
  if (!batchReply) {
    const Uint32 cacheCteId = treeNodePtr.p->m_cteLookup_data.m_cteId;
    for (Uint32 i = 0; i < requestPtr.p->m_numCtes; i++) {
      CteContext &cctx = requestPtr.p->m_cteContexts[i];
      if (cctx.m_cteId == cacheCteId) {
        if (cctx.m_cacheKind == CteContext::CACHE_FILLING &&
            cctx.m_cacheFillTreeNodeI == treeNodePtr.i &&
            cctx.m_cacheFillCorrelation == conf.correlation) {
          SegmentedSectionPtr rowPtr;
          if (handle.getSection(rowPtr, CteLookupConf::RowSectionNum) &&
              rowPtr.sz > 2 && rowPtr.sz <= NDB_ARRAY_SIZE(m_buffer0)) {
            jam();
            /* Steal the section from the handle — owned by the cache
             * slot from here on (released with the request, or when
             * the CTE context resets). */
            cctx.m_cachedRowPtrI = rowPtr.i;
            cctx.m_cachedRowLen = rowPtr.sz;
            handle.clear();
            cctx.m_cacheKind = CteContext::CACHE_ROW;
          } else {
            jam();
            cctx.m_cacheKind = CteContext::CACHE_ROW_EXISTS;
            if (cctx.m_cachedKeyPtrI != RNIL) {
              releaseSection(cctx.m_cachedKeyPtrI);
              cctx.m_cachedKeyPtrI = RNIL;
              cctx.m_cachedKeyLen = 0;
            }
          }
        }
        break;
      }
    }
  }
  /* Release any section not stolen by the cache fill above. */
  releaseSections(handle);

  // Count FLUSH_AI result sent to API — same as lookup_countSignal does
  // for regular lookups (T_USER_PROJECTION → m_rows++). Without this,
  // SCAN_FRAGCONF::completedOps undercounts and the API asserts on
  // outstanding results mismatch.
  //
  // Skip for requests with a MAIN aggregation program.  A join with
  // non-clear m_aggNodes IS an aggregate join: m_aggNodes is populated
  // only from the main [nodeId, aggStateKey] pairs (aggregating CTE
  // bodies never set it), so it is non-clear exactly when the main
  // SELECT aggregates.  T_AGGREGATE_LEAF is the wrong test for that:
  // it only marks the aggregation FEED POINT — the one op carrying the
  // aggregation program — while an aggregate join can have tree nodes
  // that are not T_AGGREGATE_LEAF, e.g. an internal CTE_LOOKUP whose
  // columns reach the leaf's feed via linked projections.  Rows of
  // such nodes never reach the API either, so counting them here
  // (the old !T_AGGREGATE_LEAF check did) inflates m_rows with rows
  // the API will never see.
  //
  // In an aggregate join the API receives nothing per batch, and the
  // same m_aggNodes rule is applied in scanFrag_execSCAN_FRAGCONF.  A
  // non-zero m_rows would defeat the handleJoinAggNextBatch()
  // self-continue in batchComplete() and emit a mid-fragment
  // SCAN_FRAGCONF that DBTC must not act on — the API never gets an
  // intermediate SCAN_TABCONF for such scans, so DBTC would park the
  // fragment in DELIVERED with no possible continuation (query hang).
  //
  // Also skip for nodes inside CTE subtrees (result feeds the
  // enclosing CTE's aggregator, not the API).
  if (!batchReply && requestPtr.p->m_aggNodes.isclear() &&
      treeNodePtr.p->m_cteId == RNIL) {
    requestPtr.p->m_rows++;
  }

  DEB_CTE(("(%u) execCTE_LOOKUP_CONF: after decrement req_outstanding=%u "
           "node_outstanding=%u completed_nodes=0x%x m_rows=%u",
           instance(), requestPtr.p->m_outstanding,
           treeNodePtr.p->m_cteLookup_data.m_outstanding,
           requestPtr.p->m_completed_tree_nodes.rep.data[0],
           requestPtr.p->m_rows));

  if (treeNodePtr.p->m_cteLookup_data.m_outstanding == 0) {
    /**
     * This reply completed the TreeNode. As for every other lookup, the
     * TreeNodes sequenced after it are told; without it a scan placed
     * after this node by planSequentialExec() was never started when
     * this was the last reply of the batch, and its rows were missing
     * from the result (S-5).
     */
    jam();
    handleTreeNodeComplete(signal, requestPtr, treeNodePtr);
  }
  maybeResumeCongestedNodes(signal, requestPtr, treeNodePtr);
  checkBatchComplete(signal, requestPtr);
}

/**
 * The rows of the CONF of a batch of a CTE lookup in the middle of an
 * aggregation chain (cte_lookup_batch_intermediate_plan.md): section 0
 * is [numRows] and then [rowWords][row] per row (CteLookupConf).  Each
 * row is copied to m_buffer1 and run through handleReceivedRow, as
 * execTRANSID_AI runs the row of a single probe; the reply is counted
 * once, after the last row.  The section comes from another data node:
 * when its framing or a row is malformed the request is aborted with
 * InvalidRequest (rows already run are discarded with it).  While the
 * request is aborting the rows are drained without running them.
 *
 * Returns true when the reply is done, its section released: the caller
 * counts it.  Returns false when the rows took a real-time break
 * (cte_lookup_batch_runRows): the handle is then empty, and the count
 * comes with the last row.
 */
bool Dbspj::cte_lookup_batch_rows(Signal *signal, Ptr<Request> requestPtr,
                                  Ptr<TreeNode> treeNodePtr,
                                  SectionHandle &handle, Uint32 senderRef) {
  if ((requestPtr.p->m_state & Request::RS_ABORTING) != 0) {
    jam();
    releaseSections(handle);
    return true;
  }
  SegmentedSectionPtr rowsPtr;
  if (unlikely(handle.m_cnt != 1 ||
               !handle.getSection(rowsPtr, CteLookupConf::RowSectionNum))) {
    jam();
    releaseSections(handle);
    abort(signal, requestPtr, DbspjErr::InvalidRequest);
    return true;
  }
  /* The section is the rows' from here on. */
  handle.clear();
  return cte_lookup_batch_runRows(signal, requestPtr, treeNodePtr, rowsPtr.i,
                                  0, 0, senderRef, true);
}

/**
 * Run the rows of a batch reply from row 'rowsDone', which starts at
 * word 'pos' of the section 'rowsPtrI' (0, 0: from the first row).
 *
 * RONDB-1124: a reply is up to CteLookupBatchReq::MaxKeys rows and all
 * were run by the signal that brought them.  Now a signal runs
 * CteBatchRowsPerSignal rows and the rest goes on from a CONTINUEB (test
 * hook 17544: one row a signal).  The framing of each row is checked as
 * the row is reached, where it was checked for the whole section first:
 * a malformed section still aborts the request, now after its rows
 * before the fault have run, which the abort discards.
 *
 * The count of the reply is retired with the last row.  Until then the
 * owner node could fail, and cte_lookup_execNODE_FAILREP retires every
 * count the tree node holds for a failed node, as no reply will come:
 * this reply has come, so at the first break ('first') its count moves
 * to the own node, where cte_lookup_batch_rowsDone retires it.
 *
 * Returns true when the reply is done and its section released, false
 * when a CONTINUEB has it.
 */
bool Dbspj::cte_lookup_batch_runRows(Signal *signal, Ptr<Request> requestPtr,
                                     Ptr<TreeNode> treeNodePtr,
                                     Uint32 rowsPtrI, Uint32 rowsDone,
                                     Uint32 pos, Uint32 senderRef,
                                     bool first) {
  /* Measures the signal that brought the reply from here; a CONTINUEB is
   * measured from its dispatch. */
  SIGNAL_LOOP_TIME(&t_cteBatchRowsStat, signal);
  if ((requestPtr.p->m_state & Request::RS_ABORTING) != 0) {
    jam();
    releaseSection(rowsPtrI);
    return true;
  }
  SegmentedSectionPtr rowsPtr;
  getSection(rowsPtr, rowsPtrI);
  SectionReader reader(rowsPtr, getSectionSegmentPool());
  /* [numRows].  getWord, not step(1): step() fails when it reaches the
   * end, which a reply with no rows ([0]) does. */
  Uint32 numRows = 0;
  bool ok = reader.getWord(&numRows) &&
            numRows <= CteLookupBatchReq::MaxKeys && rowsDone <= numRows;
  if (ok && pos == 0) {
    pos = 1;
  } else if (ok && pos > 1) {
    /* Where the break left the rows: a row follows, so the step does not
     * land on the end of the section (where step() fails). */
    ok = (pos < rowsPtr.sz) && reader.step(pos - 1);
  }
  DEB_CTE(("(%u) cte_lookup_batch_runRows: node=%u rows=%u from=%u words=%u",
           instance(), treeNodePtr.p->m_node_no, numRows, rowsDone,
           rowsPtr.sz));

  const Uint32 maxRows =
      ERROR_INSERTED(17544) ? Uint32(1) : CteBatchRowsPerSignal;
  Uint32 ran = 0;
  while (ok && rowsDone < numRows) {
    if (unlikely((requestPtr.p->m_state & Request::RS_ABORTING) != 0)) {
      jam();  // A row before aborted the request: drain the rest
      break;
    }
    if (ran >= maxRows) {
      /* Real-time break */
      jam();
      if (first) {
        jam();
        CteLookupData &data = treeNodePtr.p->m_cteLookup_data;
        const Uint32 ownerNode = refToNode(senderRef);
        ndbrequire(ownerNode < MAX_NDB_NODES &&
                   data.m_nodeOutstanding[ownerNode] > 0);
        data.m_nodeOutstanding[ownerNode]--;
        data.m_nodeOutstanding[getOwnNodeId()]++;
      }
      signal->theData[0] = 4;
      signal->theData[1] = treeNodePtr.i;
      signal->theData[2] = rowsPtrI;
      signal->theData[3] = rowsDone;
      signal->theData[4] = pos;
      signal->theData[5] = senderRef;
      sendSignal(reference(), GSN_CONTINUEB, signal, 6, JBB);
      SIGNAL_LOOP_TIME_ADD(ran, 0);
      return false;
    }
    /* The row at 'pos': [rowWords][row], of at least a correlation, no
     * wider than m_buffer1, inside the section. */
    Uint32 rowWords = 0;
    if (unlikely(pos >= rowsPtr.sz || !reader.getWord(&rowWords) ||
                 rowWords < 2 || rowWords > NDB_ARRAY_SIZE(m_buffer1) ||
                 rowWords > rowsPtr.sz - pos - 1 ||
                 !reader.getWords(m_buffer1, rowWords))) {
      jam();
      ok = false;
      break;
    }
    pos += 1 + rowWords;
    LinearSectionPtr linearPtr;
    linearPtr.p = m_buffer1;
    linearPtr.sz = rowWords;
    if (unlikely(!cte_lookup_row_well_formed(linearPtr))) {
      jam();
      ok = false;
      break;
    }
    jamDebug();
    handleReceivedRow(signal, requestPtr, treeNodePtr, linearPtr, senderRef);
    rowsDone++;
    ran++;
  }
  SIGNAL_LOOP_TIME_ADD(ran, 0);
  if ((requestPtr.p->m_state & Request::RS_ABORTING) == 0 &&
      unlikely(!ok || pos != rowsPtr.sz)) {
    /* numRows rows that fill the section, or the reply is malformed. */
    jam();
    DEB_CTE(("(%u) cte_lookup_batch_runRows: node=%u malformed rows section "
             "(words=%u rows=%u)",
             instance(), treeNodePtr.p->m_node_no, rowsPtr.sz, numRows));
    abort(signal, requestPtr, DbspjErr::InvalidRequest);
  }
  releaseSection(rowsPtrI);
  return true;
}

/**
 * RONDB-1124: the last row of a batch reply was run from a CONTINUEB
 * (cte_lookup_batch_runRows).  Count the reply, whose count is with the
 * own node, and do what execCTE_LOOKUP_CONF does after the count of a
 * batch reply.
 */
void Dbspj::cte_lookup_batch_rowsDone(Signal *signal, Ptr<Request> requestPtr,
                                      Ptr<TreeNode> treeNodePtr) {
  cte_lookup_countReplies(requestPtr, treeNodePtr, getOwnNodeId(), 1);
  if (requestPtr.p->m_state & Request::RS_ABORTING) {
    jam();
    checkBatchComplete(signal, requestPtr);
    return;
  }
  if (treeNodePtr.p->m_cteLookup_data.m_outstanding == 0) {
    jam();
    handleTreeNodeComplete(signal, requestPtr, treeNodePtr);
  }
  maybeResumeCongestedNodes(signal, requestPtr, treeNodePtr);
  checkBatchComplete(signal, requestPtr);
}

/* A row of a batch reply comes from another data node, where a
 * TRANSID_AI row comes from a block that read it: its columns must lie
 * inside it, be no more than the row header of handleReceivedRow holds,
 * and end with the CORR_FACTOR32 that getCorrelationData requires. */
bool Dbspj::cte_lookup_row_well_formed(LinearSectionPtr row) {
  Uint32 cnt = 0;
  Uint32 offset = 0;
  Uint32 last = 0;
  while (offset < row.sz) {
    if (++cnt > MAX_ATTRIBUTES_IN_TABLE + 1) {
      return false;
    }
    last = offset;
    const Uint32 dataSize = AttributeHeader::getDataSize(row.p[offset]);
    if (dataSize >= row.sz - offset) {
      return false;  // 1 + dataSize words do not fit
    }
    offset += 1 + dataSize;
  }
  return cnt > 0 &&
         AttributeHeader::getAttributeId(row.p[last]) ==
             AttributeHeader::CORR_FACTOR32 &&
         AttributeHeader::getDataSize(row.p[last]) == 1;
}

/**
 * CTE_LOOKUP_REF — lookup failed.
 *
 * GROUP_NOT_FOUND: no matching group in the CTE hash table (or the filter
 * rejected the group — DBLQH maps filter-reject to GROUP_NOT_FOUND too).
 * Handling by mode: see the body.
 * Other errors abort the request.
 */
void Dbspj::execCTE_LOOKUP_REF(Signal *signal) {
  jamEntry();
  const CteLookupRef *ref =
      reinterpret_cast<const CteLookupRef *>(signal->getDataPtr());
  const Uint32 refCorrelation = ref->correlation;

  Ptr<TreeNode> treeNodePtr;
  ndbrequire(m_treenode_pool.getPtr(treeNodePtr, ref->senderData));

  Ptr<Request> requestPtr;
  ndbrequire(m_request_pool.getPtr(requestPtr, treeNodePtr.p->m_requestPtrI));

  const Uint32 errorCode = ref->errorCode;

  /* The REF of a CTE_LOOKUP_BATCH_REQ (cte_lookup_batch_plan.md): one
   * outstanding count for the batch, and never GROUP_NOT_FOUND, as the
   * owner fed the NULL rows of the misses itself — any error aborts. */
  const bool batchReply =
      refCorrelation == CteLookupBatchReq::BatchCorrelation;

  // A REF means no TRANSID_AI will follow — account for both the
  // REF and the non-arriving TRANSID_AI, same as lookup_execLQHKEYREF.
  const Uint32 cnt =
      (!batchReply &&
       (treeNodePtr.p->m_bits & TreeNode::T_EXPECT_TRANSID_AI)) ? 2 : 1;

  DEB_CTE(("(%u) execCTE_LOOKUP_REF: node=%u errorCode=%u outstanding=%u/%u "
           "cnt=%u innerJoin=%u aggFeed=%u corr=0x%x",
           instance(), treeNodePtr.p->m_node_no, errorCode,
           treeNodePtr.p->m_cteLookup_data.m_outstanding,
           requestPtr.p->m_outstanding, cnt,
           (treeNodePtr.p->m_bits & TreeNode::T_INNER_JOIN) != 0,
           (treeNodePtr.p->m_bits & TreeNode::T_AGGREGATE_LEAF) != 0,
           refCorrelation));

  cte_lookup_countReplies(requestPtr, treeNodePtr,
                           refToNode(signal->getSendersBlockRef()), cnt);

  if (batchReply || errorCode != CteLookupRef::GROUP_NOT_FOUND ||
      (requestPtr.p->m_state & Request::RS_ABORTING)) {
    jam();
    // Drain live-node replies during abort without injecting NULL rows.
    abort(signal, requestPtr, errorCode);
    checkBatchComplete(signal, requestPtr);
    return;
  }

  // GROUP_NOT_FOUND path.
  //   Inner join (T_INNER_JOIN set): parent row is dropped — counters
  //     have already accounted for the missing TRANSID_AI, nothing
  //     further to do.
  //   Outer join + direct-to-API: no emit needed. The API's
  //     NdbResultStream auto-fills NULL for parents whose correlation
  //     had no matching child TRANSID_AI (isOuterJoin() path in
  //     NdbQueryOperation), same as lookup_execLQHKEYREF for scan-root
  //     regular outer joins.
  //   Outer join + agg-feed (T_AGGREGATE_LEAF): inject a NULL row into
  //     the enclosing CTE's aggregator so the parent row still
  //     contributes. Parent row is resolved by the correlation echoed
  //     back in CteLookupRef; build-plan ensures T_BUFFER_ROW +
  //     T_BUFFER_MAP on the direct parent so getBufferedRow works here.
  ndbassert(refCorrelation != ~Uint32(0));  // DBLQH echoed something

  /* G2a probe-outcome cache: a GROUP_NOT_FOUND for the fill probe
   * turns the slot into a served MISS for byte-identical keys. */
  {
    const Uint32 cacheCteId = treeNodePtr.p->m_cteLookup_data.m_cteId;
    for (Uint32 i = 0; i < requestPtr.p->m_numCtes; i++) {
      CteContext &cctx = requestPtr.p->m_cteContexts[i];
      if (cctx.m_cteId == cacheCteId) {
        if (cctx.m_cacheKind == CteContext::CACHE_FILLING &&
            cctx.m_cacheFillTreeNodeI == treeNodePtr.i &&
            cctx.m_cacheFillCorrelation == refCorrelation) {
          jam();
          cctx.m_cacheKind = CteContext::CACHE_MISS;
        }
        break;
      }
    }
  }

  const bool isOuterJoin =
      (treeNodePtr.p->m_bits & TreeNode::T_INNER_JOIN) == 0;
  const bool isAggFeed =
      (treeNodePtr.p->m_bits & TreeNode::T_AGGREGATE_LEAF) != 0;

  /* A ROOT CTE_LOOKUP (G4: single-group CTE as FROM root with the
   * main aggregator attached) has no scan ancestor and no parent row
   * to NULL-extend — a miss simply feeds ZERO rows to the aggregation
   * and the Init-prepared per-node agg results (COUNT=0, others NULL)
   * deliver the empty-input semantics, identical to scanning an empty
   * CTE.  Found by sg-11 on first record: the injection arm fired for
   * the root and died on getPtr(RNIL). */
  if (isOuterJoin && isAggFeed &&
      treeNodePtr.p->m_scanAncestorPtrI != RNIL) {
    jam();
    /* The probe was driven by a row of the DIRECT parent and its
     * attrParamPattern is relative to that node, so resolve that row:
     * the probe correlation is (parentCorr << 16) | (parentCorr &
     * 0xFFFF) and the parent's map is keyed by parentCorr & 0xFFFF.
     * When the parent is not the scan ancestor (a chain of outer
     * CTE_LOOKUPs), expanding from the scan ancestor's row walked
     * P_PARENT past the root (F15). */
    Ptr<TreeNode> parentPtr;
    ndbrequire(m_treenode_pool.getPtr(parentPtr,
                                       treeNodePtr.p->m_parentPtrI));
    ndbassert(parentPtr.p->m_bits & TreeNode::T_BUFFER_ROW);
    ndbassert(parentPtr.p->m_bits & TreeNode::T_BUFFER_MAP);

    RowPtr parentRow;
    getBufferedRow(parentPtr, (refCorrelation >> 16), &parentRow);

    /* Mark this CTE_LOOKUP node's own columns as NULL in the expanded
     * linked-attr payload — there is no lookup result row to pull them
     * from.  Parent linked columns come from parentRow as usual. */
    ndbassert(treeNodePtr.p->m_node_no < 64);
    const Uint64 nullNodes = 1ULL << treeNodePtr.p->m_node_no;
    Uint32 err = sendJoinAggNullRow(signal, requestPtr, treeNodePtr,
                                     parentRow, /*parentLevelAdjust=*/0,
                                     nullNodes);
    if (unlikely(err != 0)) {
      jam();
      abort(signal, requestPtr, err);
      // This REF may have been the last outstanding reply.
      checkBatchComplete(signal, requestPtr);
      return;
    }
  }

  if (treeNodePtr.p->m_cteLookup_data.m_outstanding == 0) {
    jam();  // As in execCTE_LOOKUP_CONF (S-5)
    handleTreeNodeComplete(signal, requestPtr, treeNodePtr);
  }
  maybeResumeCongestedNodes(signal, requestPtr, treeNodePtr);
  checkBatchComplete(signal, requestPtr);
}

void Dbspj::cte_lookup_cleanup(Ptr<Request> requestPtr,
                         Ptr<TreeNode> treeNodePtr) {
  jam();
  /* Every batch was sent or released by an abort before the request
   * completed; release what may remain all the same. */
  CteLookupData &data = treeNodePtr.p->m_cteLookup_data;
  Uint32 owner = 0;
  while ((owner = data.m_batchOpen.find(owner + 1)) !=
         NdbNodeBitmask::NotFound) {
    jam();
    cte_lookup_release_batch(treeNodePtr, owner);
  }
  // Release any key/attr sections that were constructed during build
  cleanup_common(requestPtr, treeNodePtr);
}

bool Dbspj::cte_lookup_checkNode(const Ptr<Request> requestPtr,
                           const Ptr<TreeNode> treeNodePtr) {
  return true;
}

void Dbspj::cte_lookup_dumpNode(const Ptr<Request> requestPtr,
                          const Ptr<TreeNode> treeNodePtr) {
  g_eventLogger->info("CTE_LOOKUP: cteId=%u numResultCols=%u",
                      treeNodePtr.p->m_cteLookup_data.m_cteId,
                      treeNodePtr.p->m_cteLookup_data.m_numResultCols);
}

/**
 * CTE Subtree OpInfo — lightweight container for CTE materialization sub-tree.
 * The container itself does no scanning; it records the CTE identity and
 * tells the build loop that the next numNodes tree nodes belong to this CTE.
 * The actual scan work is done by the embedded QN_SCAN_FRAG node(s) which
 * are marked with T_CTE_SCAN by the build loop.
 */
const Dbspj::OpInfo Dbspj::g_CteSubtreeOpInfo = {
    &Dbspj::cte_subtree_build,
    0,                              // prepare
    &Dbspj::cte_subtree_start,
    0,                              // countSignal
    0,                              // execLQHKEYREF
    0,                              // execLQHKEYCONF
    0,                              // execSCAN_FRAGREF
    0,                              // execSCAN_FRAGCONF
    0,                              // parent_row
    0,                              // parent_batch_complete
    0,                              // parent_batch_repeat
    0,                              // parent_batch_cleanup
    0,                              // execSCAN_NEXTREQ
    0,                              // complete
    0,                              // abort
    0,                              // execNODE_FAILREP
    &Dbspj::cte_subtree_cleanup,
    &Dbspj::cte_subtree_checkNode,
    &Dbspj::cte_subtree_dumpNode};

Uint32 Dbspj::cte_subtree_build(Build_context &ctx, Ptr<Request> requestPtr,
                                 const QueryNode *qn,
                                 const QueryNodeParameters *qp) {
  Uint32 err = 0;
  Ptr<TreeNode> treeNodePtr;
  const QN_CteSubtreeNode *node = (const QN_CteSubtreeNode *)qn;

  DEB_CTE(("(%u) cte_subtree_build", instance()));
  do {
    jam();
    err = DbspjErr::InvalidTreeNodeSpecification;
    if (unlikely(node->len < QN_CteSubtreeNode::NodeSize)) {
      jam();
      break;
    }
    if (unlikely(node->numNodes == 0)) {
      jam();
      break;
    }

    err = createNode(ctx, requestPtr, treeNodePtr);
    if (unlikely(err != 0)) {
      jam();
      break;
    }

    treeNodePtr.p->m_tableOrIndexId = 0;
    treeNodePtr.p->m_primaryTableId = 0;
    treeNodePtr.p->m_schemaVersion = 0;
    treeNodePtr.p->m_info = &g_CteSubtreeOpInfo;

    // Store CTE subtree data
    treeNodePtr.p->m_cteSubtree_data.m_cteId = node->cteId;
    treeNodePtr.p->m_cteSubtree_data.m_numNodes = node->numNodes;
    treeNodePtr.p->m_cteId = node->cteId;

    // Register CteContext for this cteId
    {
      if (unlikely(node->cteId != requestPtr.p->m_numCtes)) {
        jam();
        err = DbspjErr::InvalidTreeNodeSpecification;
        break;
      }
      /**
       * The embedded scans and lookups send with the CTE's aggStateKeys,
       * as the CTE readers do (cte_lookup_build, cte_scan_build). Without
       * the CTE keys block from DBTC they stopped the node at the first
       * send (P-13).
       */
      if (unlikely(requestPtr.p->m_cteOwnerNodes == nullptr ||
                   node->cteId >= requestPtr.p->m_numCteKeyBlocks)) {
        jam();
        err = flagMaliciousTreeNode(ctx, VT_SPJ_MALFORMED_REQUEST,
                                    DbspjErr::InvalidTreeNodeSpecification);
        break;
      }
      if (unlikely(node->cteId >= 64)) {
        jam();
        err = DbspjErr::InvalidTreeNodeSpecification;
        break;
      }
      const Uint32 newCount = requestPtr.p->m_numCtes + 1;
      CteContext *newArr = static_cast<CteContext *>(
          lc_ndbd_pool_malloc(newCount * sizeof(CteContext),
                              RG_QUERY_MEMORY, getThreadId(), true));
      if (unlikely(newArr == nullptr)) {
        jam();
        err = DbspjErr::OutOfQueryMemory;
        break;
      }
      if (requestPtr.p->m_cteContexts != nullptr) {
        memcpy(newArr, requestPtr.p->m_cteContexts,
               requestPtr.p->m_numCtes * sizeof(CteContext));
        lc_ndbd_pool_free(requestPtr.p->m_cteContexts);
      }
      requestPtr.p->m_cteContexts = newArr;

      CteContext &cctx =
          requestPtr.p->m_cteContexts[requestPtr.p->m_numCtes];
      cctx.m_cteId = node->cteId;
      cctx.m_state = CteContext::CTE_NOT_STARTED;
      cctx.m_numResultCols = 0;
      cctx.m_scanTreeNodeNo = RNIL;
      cctx.m_depMask = 0;
      cctx.m_flags = 0;
      cctx.m_cachedRowPtrI = RNIL;
      cctx.m_cachedRowLen = 0;
      cctx.m_cachedKeyPtrI = RNIL;
      cctx.m_cachedKeyLen = 0;
      cctx.m_cacheFillTreeNodeI = RNIL;
      cctx.m_cacheFillCorrelation = 0;
      cctx.m_cacheKind = CteContext::CACHE_NONE;
      cctx.m_scalarValuesPtrI = RNIL;
      requestPtr.p->m_numCtes++;
      DEB_CTE(("(%u) numCtes: %u, newCount: %u",
        instance(), requestPtr.p->m_numCtes, newCount));
    }

    // Tell the build loop that the next numNodes nodes belong to this CTE.
    ctx.m_cteSubtreeRemaining = node->numNodes;
    ctx.m_cteSubtreeCteId = node->cteId;

    return 0;
  } while (0);

  return err;
}  // Dbspj::cte_subtree_build

void Dbspj::cte_subtree_start(Signal *signal, Ptr<Request> requestPtr,
                               Ptr<TreeNode> treeNodePtr) {
  jam();
  // The CTE subtree container itself does not start any scans.
  // The embedded CTE scan nodes (T_CTE_SCAN) are started by
  // checkPrepareComplete() → startCteScans path.
  // Mark the container as inactive immediately.
  treeNodePtr.p->m_state = TreeNode::TN_INACTIVE;
}

void Dbspj::cte_subtree_cleanup(Ptr<Request> requestPtr,
                                 Ptr<TreeNode> treeNodePtr) {
  jam();
  cleanup_common(requestPtr, treeNodePtr);
}

bool Dbspj::cte_subtree_checkNode(const Ptr<Request> requestPtr,
                                   const Ptr<TreeNode> treeNodePtr) {
  return true;
}

void Dbspj::cte_subtree_dumpNode(const Ptr<Request> requestPtr,
                                  const Ptr<TreeNode> treeNodePtr) {
  g_eventLogger->info("CTE_SUBTREE: cteId=%u numNodes=%u",
                      treeNodePtr.p->m_cteSubtree_data.m_cteId,
                      treeNodePtr.p->m_cteSubtree_data.m_numNodes);
}

/* ------------------------------------------------------------------ */
/* QN_CTE_SCAN — scan all groups from a materialized CTE hash table   */
/* ------------------------------------------------------------------ */

const Dbspj::OpInfo Dbspj::g_CteScanOpInfo = {
    &Dbspj::cte_scan_build,
    0,                              // prepare
    &Dbspj::cte_scan_start,
    &Dbspj::cte_scan_countSignal,
    0,                              // execLQHKEYREF
    0,                              // execLQHKEYCONF
    0,                              // execSCAN_FRAGREF
    0,                              // execSCAN_FRAGCONF
    0,                              // parent_row (root scan, no parent)
    0,                              // parent_batch_complete
    0,                              // parent_batch_repeat
    0,                              // parent_batch_cleanup
    &Dbspj::cte_scan_execSCAN_NEXTREQ,
    0,                              // complete
    &Dbspj::cte_scan_abort,
    &Dbspj::cte_scan_execNODE_FAILREP,
    &Dbspj::cte_scan_cleanup,
    &Dbspj::cte_scan_checkNode,
    &Dbspj::cte_scan_dumpNode};

Uint32 Dbspj::cte_scan_build(Build_context &ctx, Ptr<Request> requestPtr,
                              const QueryNode *qn,
                              const QueryNodeParameters *qp) {
  Uint32 err = 0;
  Ptr<TreeNode> treeNodePtr;
  const QN_CteScanNode *node = (const QN_CteScanNode *)qn;
  const QN_CteScanParameters *param = (const QN_CteScanParameters *)qp;

  DEB_CTE(("(%u) cte_scan_build", instance()));
  do {
    jam();
    err = DbspjErr::InvalidTreeNodeSpecification;
    if (unlikely(node->len < QN_CteScanNode::NodeSize)) {
      jam();
      break;
    }

    err = DbspjErr::InvalidTreeParametersSpecification;
    if (unlikely(param->len < QN_CteScanParameters::NodeSize)) {
      jam();
      break;
    }

    err = createNode(ctx, requestPtr, treeNodePtr);
    if (unlikely(err != 0)) {
      jam();
      break;
    }

    treeNodePtr.p->m_tableOrIndexId = 0;
    treeNodePtr.p->m_primaryTableId = 0;
    treeNodePtr.p->m_schemaVersion = 0;
    treeNodePtr.p->m_info = &g_CteScanOpInfo;
    /* cleanup_common() can run after any subsequent build failure. */
    treeNodePtr.p->m_cteScan_data.m_virtTypeInfo = nullptr;
    treeNodePtr.p->m_bits |= TreeNode::T_ATTR_INTERPRETED;
    treeNodePtr.p->m_bits |= TreeNode::T_ONE_SHOT;

    ctx.m_resultData = param->resultData;
    ctx.m_scan_cnt++;
    ctx.m_scans.set(treeNodePtr.p->m_node_no);

    /* Initialize CTE scan data */
    CteScanData &data = treeNodePtr.p->m_cteScan_data;
    data.m_cteId = node->cteId;
    /* RONDB-1124: numResultCols has the column count and one flag. */
    if (unlikely((node->numResultCols &
                  ~(QN_CteScanNode::NUM_RESULT_COLS_MASK |
                    QN_CteScanNode::LINKED_CTE_FLAG)) != 0)) {
      jam();
      err = DbspjErr::InvalidTreeNodeSpecification;
      break;
    }
    const Uint32 numResultCols =
        node->numResultCols & QN_CteScanNode::NUM_RESULT_COLS_MASK;
    const bool linkedCte =
        (node->numResultCols & QN_CteScanNode::LINKED_CTE_FLAG) != 0;
    data.m_numResultCols = numResultCols;
    data.m_linkedCteId = RNIL;  /* Set below, after the type info */
    data.m_linkedCteAppended = false;
    data.m_aggStateKey = RNIL;  /* Resolved at start from m_cteAggStateKeys */
    data.m_outstanding = 0;
    data.m_numNodeSlots = 0;
    /* Alive nodes plus this CTE's owner set (see cte_lookup_build). */
    if (unlikely(requestPtr.p->m_cteOwnerNodes == nullptr ||
                 node->cteId >= requestPtr.p->m_numCteKeyBlocks)) {
      jam();
      err = DbspjErr::InvalidTreeNodeSpecification;
      break;
    }
    data.m_nodes = c_alive_nodes;
    cteOwnerNodes(requestPtr.p, node->cteId, data.m_nodes);
    /* Derive batch size from the originating SCAN_FRAGREQ's
     * batch_size_rows so SCAN_NEXTREQ-driven resumption in
     * cte_scan_execSCAN_NEXTREQ honours the API-requested pacing.
     * Capped at 256 groups/batch as a safety ceiling (same as the
     * old hard-coded value).  QN_CteScanParameters has no
     * batch_size_rows field, so we read it from ctx.m_start_signal
     * — same pattern as the QN_SCAN_FRAG_v1 conversion above.
     *
     * This is the batch of a scan whose rows go to the API.  When they
     * stay in the data node, setLocalBatchSizes sets it once the tree is
     * built (RONDB-1124). */
    {
      /* The start signal is gone once the main root is built; a CTE
       * scan after it gets the ceiling (P-15). */
      Signal *startSignal = ctx.m_start_signal;
      Uint32 batch = CteScanBatchNoBreak;
      if (likely(startSignal != nullptr)) {
        const ScanFragReq *fragReq =
            reinterpret_cast<const ScanFragReq *>(startSignal->getDataPtr());
        batch = fragReq->batch_size_rows;
      }
      if (batch == 0 || batch > CteScanBatchNoBreak) {
        batch = CteScanBatchNoBreak;
      }
      data.m_batchSize = batch;
    }
    /**
     * The parts of the CTE that this request reads follow from its
     * fragments of the routing table (cte_scan_start, cteScanHoldsPart).
     * They are in the start signal, which is here for a scanCte that is
     * the root of a CTE subtree or of the main query: CTE subtrees are
     * built before the main-query root, which consumes it.
     */
    if (ctx.m_start_signal != NULL && requestPtr.p->isScan()) {
      jam();
      err = cteRootShareInit(requestPtr, ctx.m_start_signal);
      if (unlikely(err != 0)) {
        jam();
        break;
      }
    }
    /* Consume m_start_signal when CTE_SCAN is the main-query root so that
     * child lookups built after this don't mistake the SCAN_FRAGREQ for
     * an LqhKeyReq and set T_ONE_SHOT on themselves.  CTE scans as
     * CTE-subtree internal roots leave it alone — they aren't the main
     * query's root, and ctx.m_cteSubtreeRemaining is still > 0 in that
     * case.  Matches cte_lookup_build's guard. */
    if (ctx.m_start_signal &&
        ctx.m_cteSubtreeRemaining == 0 &&
        treeNodePtr.p->m_parentPtrI == RNIL) {
      jam();
      DEB_CTE(("(%u) cte_scan_build: main root node %u consuming "
               "m_start_signal", instance(), treeNodePtr.p->m_node_no));
      if (requestPtr.p->isScan()) {
        /**
         * Count the request as scanFrag_build counts one whose main query
         * starts with the scan of a table, so that the scans received
         * tell the requests of a query also when it starts with a CTE.
         */
        jam();
        const ScanFragReq *startReq = reinterpret_cast<const ScanFragReq *>(
            ctx.m_start_signal->getDataPtr());
        if (ScanFragReq::getRangeScanFlag(startReq->requestInfo)) {
          c_Counters.incr_counter(CI_RANGE_SCANS_RECEIVED, 1);
        } else {
          c_Counters.incr_counter(CI_TABLE_SCANS_RECEIVED, 1);
        }
      }
      ctx.m_start_signal = NULL;
    }
    data.m_endOfData = false;
    /* Save the per-fragment API block ref now — ctx.m_resultRef is set
     * from the SCAN_FRAGREQ at execSCAN_FRAGREQ time, so each request
     * for a different fragment captures its own API ref here. */
    data.m_api_resultRef = ctx.m_resultRef;
    data.m_joinAggStateKey = RNIL;  /* Computed at start when T_AGG_LEAF */

    treeNodePtr.p->m_batch_size = data.m_batchSize;

    /* Per-column virt-column type info: 2 words per column, between
     * the fixed header and the parseDA optional region.  Copy into a
     * pool-allocated buffer kept on the TreeNode for the request
     * lifetime; freed in cleanup_common.  Skip past in nodeDA before
     * invoking parseDA. */
    // numResultCols is checked before doubling it, which could wrap (P-15)
    if (unlikely(numResultCols >
                 (node->len - QN_CteScanNode::NodeSize) / 2)) {
      jam();
      err = DbspjErr::InvalidTreeNodeSpecification;
      break;
    }
    const Uint32 typeInfoWords = numResultCols * 2;
    /* RONDB-1124: the id of the scalar CTE that the filter reads follows
     * the type info, in a word of its own. */
    Uint32 linkedCteWords = 0;
    if (linkedCte) {
      jam();
      if (unlikely(node->len - QN_CteScanNode::NodeSize - typeInfoWords <
                   1)) {
        jam();
        err = DbspjErr::InvalidTreeNodeSpecification;
        break;
      }
      const Uint32 linkedCteId = node->optional[typeInfoWords];
      /* Not the scanned CTE itself, and one that DBTC sets up. */
      if (unlikely(linkedCteId == node->cteId ||
                   linkedCteId >= requestPtr.p->m_numCteKeyBlocks)) {
        jam();
        err = DbspjErr::InvalidTreeNodeSpecification;
        break;
      }
      data.m_linkedCteId = linkedCteId;
      linkedCteWords = 1;
    }
    if (typeInfoWords > 0) {
      jam();
      void *mem = lc_ndbd_pool_malloc(typeInfoWords * sizeof(Uint32),
                                       RG_QUERY_MEMORY, getThreadId(), true);
      if (unlikely(mem == nullptr)) {
        jam();
        err = DbspjErr::OutOfQueryMemory;
        break;
      }
      memcpy(mem, node->optional, typeInfoWords * sizeof(Uint32));
      data.m_virtTypeInfo = static_cast<Uint32 *>(mem);
    }

    /* Parse optional DA (NI_LINKED_ATTR etc.) */
    Uint32 treeBits = node->requestInfo;
    Uint32 paramBits = param->requestInfo;
    struct DABuffer nodeDA, paramDA;
    nodeDA.ptr = node->optional + typeInfoWords + linkedCteWords;
    nodeDA.end = node->optional + (node->len - QN_CteScanNode::NodeSize);
    paramDA.ptr = param->optional;
    paramDA.end = paramDA.ptr + (param->len - QN_CteScanParameters::NodeSize);

    err = parseDA(ctx, requestPtr, treeNodePtr,
                  nodeDA, treeBits, paramDA, paramBits);
    if (unlikely(err != 0)) {
      jam();
      break;
    }
    if (unlikely(treeNodePtr.p->m_parentPtrI != RNIL)) {
      /* A CTE scan is always a root: it has no parent_row (P-15). */
      jam();
      err = flagMaliciousTreeNode(ctx, VT_SPJ_MALFORMED_REQUEST,
                                  DbspjErr::InvalidTreeNodeSpecification);
      break;
    }

    /* A CTE scan ALWAYS delivers its rows to DBSPJ via TRANSID_AI:
     * CteScanReq carries no joinAggStateKey (unlike SCAN_FRAGREQ),
     * so DBLQH's hash-walk path can only emit TRANSID_AI back to
     * the requesting DBSPJ, never feed into a remote aggregator.
     * Set T_EXPECT_TRANSID_AI unconditionally so execTRANSID_AI
     * does not discard those rows as "unexpected" when the node
     * has no NI_LINKED_ATTR / T_INNER_JOIN to otherwise set the
     * flag (e.g. a plain scanCte root with user projection). */
    treeNodePtr.p->m_bits |= TreeNode::T_EXPECT_TRANSID_AI;

    return 0;
  } while (0);

  return err;
}

Dbspj::CteScanData::NodeSlot *
Dbspj::cte_scan_findNodeSlot(CteScanData &data, Uint32 sourceNodeId) {
  for (Uint32 i = 0; i < data.m_numNodeSlots; i++) {
    if (data.m_nodeSlots[i].m_sourceNodeId == sourceNodeId) {
      return &data.m_nodeSlots[i];
    }
  }
  return nullptr;
}

Dbspj::CteScanData::NodeSlot *
Dbspj::cte_scan_findOrAddNodeSlot(CteScanData &data, Uint32 sourceNodeId) {
  CteScanData::NodeSlot *slot = cte_scan_findNodeSlot(data, sourceNodeId);
  if (slot != nullptr) return slot;
  if (unlikely(data.m_numNodeSlots >= CteScanData::MAX_CTE_SCAN_NODE_SLOTS)) {
    return nullptr;
  }
  slot = &data.m_nodeSlots[data.m_numNodeSlots++];
  ndbrequire(sourceNodeId < MAX_NDB_NODES);
  slot->m_sourceNodeId = sourceNodeId;
  slot->m_ownerInstance = 1;
  slot->m_scanIterI = RNIL;
  slot->m_endOfData = false;
  slot->m_close_pending = false;
  slot->m_rowsOutstanding = 0;
  slot->m_confPending = false;
  slot->m_batchPending = false;
  return slot;
}

void Dbspj::cte_scan_sendReq(Signal *signal, Ptr<Request> requestPtr,
                              Ptr<TreeNode> treeNodePtr,
                              Uint32 sourceNodeId, Uint32 aggStateKey,
                              Uint32 ownerInstance,
                              Uint32 joinAggStateKey, Uint32 scanIterI) {
  CteScanData &data = treeNodePtr.p->m_cteScan_data;
  if (requestPtr.p->m_state & Request::RS_ABORTING) return;
  if (unlikely(!getNodeInfo(sourceNodeId).m_connected)) {
    jam();
    abort(signal, requestPtr, DbspjErr::NodeFailure);
    return;
  }
  CteScanData::NodeSlot *slot = cte_scan_findNodeSlot(data, sourceNodeId);
  ndbrequire(slot != nullptr && !slot->m_batchPending);
  ndbrequire(slot->m_rowsOutstanding == 0 && !slot->m_confPending);

  CteScanReq *req =
      reinterpret_cast<CteScanReq *>(signal->getDataPtrSend());
  req->senderRef = reference();
  req->senderData = treeNodePtr.i;
  req->aggStateKey = aggStateKey;
  req->transId1 = requestPtr.p->m_transId[0];
  req->transId2 = requestPtr.p->m_transId[1];
  /* A DBLQH without the real-time break of a CTE scan sends all rows of
   * a batch from one signal: it gets no more than before (RONDB-1124).
   * The rows it returns are checked against m_batchSize, which is more. */
  Uint32 batchSize = data.m_batchSize;
  if (batchSize > CteScanBatchNoBreak &&
      !ndbd_support_cte_scan_rt_break(getNodeInfo(sourceNodeId).m_version)) {
    jam();
    batchSize = CteScanBatchNoBreak;
  }
  req->batchSize = batchSize;
  /* Per-fragment FLUSH_AI target: each DBSPJ request's
   * m_rootResultData is the per-fragment receiverId from its
   * SCAN_FRAGREQ.  DBLQH uses these for CORR_FACTOR64's
   * rootReceiverId so the API routes the row to the right
   * NdbWorker. */
  req->resultRef = data.m_api_resultRef;
  req->resultData = requestPtr.p->m_rootResultData;
  req->joinAggStateKey = joinAggStateKey;
  req->coordinatorRef = requestPtr.p->m_senderRef;
  req->scanIterI = scanIterI;

  /* Attach AttrInfo section (with FLUSH_AI + user projection) when
   * present — this tells DBLQH how to format each group into a
   * TRANSID_AI and where to route it (API vs DBSPJ).  Every REQ
   * carries the section because DBLQH reads it per call. */
  SectionHandle handle(this);
  Uint32 cnt = 0;
  if (treeNodePtr.p->m_send.m_attrInfoPtrI != RNIL) {
    jam();
    Uint32 attrInfoPtrI = RNIL;
    if (!dupSection(attrInfoPtrI,
                    treeNodePtr.p->m_send.m_attrInfoPtrI)) {
      jam();
      abort(signal, requestPtr, DbspjErr::OutOfSectionMemory);
      return;
    }
    getSection(handle.m_ptr[CteScanReq::AttrInfoSectionNum], attrInfoPtrI);
    cnt = 1;
  }
  handle.m_cnt = cnt;

  const Uint32 length =
      (scanIterI == RNIL) ? CteScanReq::SignalLength
                          : CteScanReq::SignalLengthContinue;
  if (scanIterI != RNIL) {
    /* Test hook: the requester dies as it asks for its second batch,
     * leaving every source paused with a live iterator token. */
    CRASH_INSERTION(17532);
  }
  ndbrequire(ownerInstance > 0);
  Uint32 ref = numberToRef(DBLQH, ownerInstance, sourceNodeId);
  sendSignal(ref, GSN_CTE_SCAN_REQ, signal, length, JBB,
             cnt > 0 ? &handle : nullptr);

  slot->m_confPending = true;
  slot->m_batchPending = true;
  data.m_outstanding++;
  // Retain this obligation until CONF/REF AND all declared rows arrive.
  requestPtr.p->m_outstanding++;
}

/**
 * RONDB-1124: the filter of this CTE scan reads the result of a scalar
 * CTE as linked columns (QN_CteScanNode::LINKED_CTE_FLAG).  The result
 * came with a READY signal (parseCteScalarValuesSection), as the linked
 * entries a filter reads.  Append it to the node's AttrInfo as the
 * subroutine region, [paramLen][entries], and set the region's length
 * in the fifth word of the header: the layout that
 * cte_lookup_expand_attrinfo gives a CTE lookup for the columns of its
 * parent row.  DBLQH's runCteFilter puts the region in front of the
 * scanned group's own columns; the rows that the scan sends and an
 * aggregation that it feeds do not see it.
 *
 * Once for a node, before its first CTE_SCAN_REQ: every request of the
 * scan sends a copy of the AttrInfo (cte_scan_sendReq).  Returns 0, or
 * the error to abort the request with.
 */
Uint32 Dbspj::cte_scan_appendLinkedCte(Ptr<Request> requestPtr,
                                       Ptr<TreeNode> treeNodePtr) {
  CteScanData &data = treeNodePtr.p->m_cteScan_data;
  Uint32 valuesPtrI = RNIL;
  for (Uint32 i = 0; i < requestPtr.p->m_numCtes; i++) {
    if (requestPtr.p->m_cteContexts[i].m_cteId == data.m_linkedCteId) {
      valuesPtrI = requestPtr.p->m_cteContexts[i].m_scalarValuesPtrI;
      break;
    }
  }
  if (unlikely(valuesPtrI == RNIL)) {
    jam();
    return DbspjErr::CteScalarResultMissing;
  }
  if (unlikely(treeNodePtr.p->m_send.m_attrInfoPtrI == RNIL)) {
    /* No filter to read the result. */
    jam();
    return DbspjErr::InvalidTreeNodeSpecification;
  }
  Uint32 orgSize = 0;
  {
    SegmentedSectionPtr attrPtr;
    getSection(attrPtr, treeNodePtr.p->m_send.m_attrInfoPtrI);
    /* An interpreted AttrInfo without a subroutine region of its own. */
    if (unlikely(attrPtr.sz < 5 || attrPtr.p->theData[4] != 0)) {
      jam();
      return DbspjErr::InvalidTreeNodeSpecification;
    }
    orgSize = attrPtr.sz;
  }

  SegmentedSectionPtr valuesPtr;
  getSection(valuesPtr, valuesPtrI);
  /* paramLen counts itself, as the region's length does. */
  const Uint32 paramLen = 1 + valuesPtr.sz;
  if (unlikely(!appendToSection(treeNodePtr.p->m_send.m_attrInfoPtrI,
                                &paramLen, 1))) {
    jam();
    return DbspjErr::OutOfSectionMemory;
  }
  SectionReader reader(valuesPtr, getSectionSegmentPool());
  Uint32 left = valuesPtr.sz;
  while (left > 0) {
    Uint32 buf[32];
    const Uint32 n = (left < 32) ? left : 32;
    ndbrequire(reader.getWords(buf, n));
    if (unlikely(!appendToSection(treeNodePtr.p->m_send.m_attrInfoPtrI,
                                  buf, n))) {
      /* The request is aborted: the AttrInfo, with its header unchanged
       * and a part of the region after it, is not sent. */
      jam();
      return DbspjErr::OutOfSectionMemory;
    }
    left -= n;
  }

  SegmentedSectionPtr attrPtr;
  getSection(attrPtr, treeNodePtr.p->m_send.m_attrInfoPtrI);
  ndbrequire(attrPtr.sz == orgSize + paramLen);
  attrPtr.p->theData[4] = paramLen;
  data.m_linkedCteAppended = true;
  return 0;
}

void Dbspj::cte_scan_start(Signal *signal, Ptr<Request> requestPtr,
                            Ptr<TreeNode> treeNodePtr) {
  jam();
  DEB_CTE(("(%u) cte_scan_start: node=%u cteId=%u rootFragId=%u "
           "RT_CTE_PHASE=%d m_cteId=%u",
           instance(), treeNodePtr.p->m_node_no,
           treeNodePtr.p->m_cteScan_data.m_cteId,
           requestPtr.p->m_rootFragId,
           !!(requestPtr.p->m_bits & Request::RT_CTE_PHASE),
           treeNodePtr.p->m_cteId));
  CteScanData &data = treeNodePtr.p->m_cteScan_data;

  if (requestPtr.p->m_state & Request::RS_ABORTING) return;
  Uint32 nodeId = 0;
  while ((nodeId = data.m_nodes.find(nodeId + 1)) !=
         NdbNodeBitmask::NotFound) {
    if (unlikely(!getNodeInfo(nodeId).m_connected)) {
      // The failure sweep may not have reached this request yet.
      // Do not map rootFragId against a topology changed by failure.
      abort(signal, requestPtr, DbspjErr::NodeFailure);
      return;
    }
  }

  /* Resolve aggStateKey for this CTE from the Request's CTE key table */
  const Uint32 cteId = data.m_cteId;
  const Uint32 max_nodes = MAX_NDB_NODES;

  /* Find CTE index by cteId */
  Uint32 cteIdx = RNIL;
  for (Uint32 i = 0; i < requestPtr.p->m_numCtes; i++) {
    if (requestPtr.p->m_cteContexts[i].m_cteId == cteId) {
      cteIdx = i;
      break;
    }
  }
  ndbrequire(cteIdx != RNIL);
  ndbrequire(requestPtr.p->m_cteAggStateKeys != nullptr);

  /* RONDB-1124: the filter reads the result of a scalar CTE, which is
   * complete now: the main query starts when every CTE is, and a CTE
   * body when the CTEs of its dependency mask are. */
  if (data.m_linkedCteId != RNIL && !data.m_linkedCteAppended) {
    jam();
    const Uint32 err = cte_scan_appendLinkedCte(requestPtr, treeNodePtr);
    if (unlikely(err != 0)) {
      jam();
      abort(signal, requestPtr, err);
      return;
    }
  }

  /* Reset scan state */
  data.m_outstanding = 0;
  data.m_endOfData = false;
  data.m_numNodeSlots = 0;

  treeNodePtr.p->m_state = TreeNode::TN_ACTIVE;
  INC_CNT_ACTIVE(requestPtr.p, "cte_scan_start", treeNodePtr.p->m_node_no);
  requestPtr.p->m_completed_tree_nodes.clear(treeNodePtr.p->m_node_no);
  if (treeNodePtr.p->m_cteId == RNIL) {
    /* Main-SELECT CTE_SCAN root: register on m_cursor_nodes so
     * execSCAN_NEXTREQ dispatches to cte_scan_execSCAN_NEXTREQ when
     * the API asks for the next batch.  Also sets m_active_tree_nodes. */
    jam();
    registerActiveCursor(requestPtr, treeNodePtr);
  } else {
    /* CTE-subtree scanCte (agg-feed path): rows go INTO another
     * aggregator at DBLQH, never to the API.  Must NOT enter the
     * cursor list — SCAN_NEXTREQ never applies, and after completion
     * the TN_INACTIVE dispatch branch would ndbrequire on RT_REPEAT.
     * Just mark the node active. */
    jam();
    requestPtr.p->m_active_tree_nodes.set(treeNodePtr.p->m_node_no);
  }

  /* Each source batch holds one request obligation until both the
   * reply and its rows arrive. The API then paces the next batch
   * through SCAN_NEXTREQ. */

  /**
   * A finished CTE is held as one part on each of its owner nodes, part K
   * on the K-th owner, or as one part for a CTE with a constant owner.
   * The owner list is DBTC's SETUP target set in ascending node order
   * (aggKeys section); DBLQH builds the same list from
   * JoinAggSetupReq::setupNodes, so part K is on the same node for every
   * request. The groups are in hash tables kept per data node (shared by
   * the LDM threads through DblqhProxy), so a part is read through one
   * DBLQH instance of its node. The scan of a table is different: each
   * LDM instance scans its own fragments.
   *
   * Over all the requests of the query each part must be read exactly
   * once: part K belongs to the request that holds fragment (K % R) of
   * the query's routing table (cteScanHoldsPart). A request holds no
   * part, one, or several: several with requests of more than one root
   * fragment (FRAGS_PER_WORKER, PARALLEL_SCANS below the fragments) and
   * with a routing table of fewer fragments than the CTE has parts.
   *
   * Applies to the scanCte of the main query and to one that is the root
   * of a CTE subtree (CTE reads CTE). The part's node may be another one
   * than this: it must not default to getOwnNodeId().
   */
  const Uint32 numOwners = cteOwnerCount(requestPtr.p, cteIdx);
  ndbrequire(numOwners > 0);
  for (Uint32 part = 0; part < numOwners; part++) {
    if (!cteScanHoldsPart(requestPtr.p, part)) {
      continue;
    }
    jam();
    const Uint32 partNodeId = cteOwnerNode(requestPtr.p, cteIdx, part);
    CteScanData::NodeSlot *slot =
        cte_scan_findOrAddNodeSlot(data, partNodeId);
    ndbrequire(slot != nullptr);
    slot->m_ownerInstance =
        requestPtr.p->m_cteAggOwnerInstances[cteIdx * max_nodes + partNodeId];
  }

  if (data.m_numNodeSlots == 0) {
    jam();
    /**
     * No part for this request: the scan completes without a
     * CTE_SCAN_REQ. checkBatchComplete (called by the caller right after
     * this function returns) then sends SCAN_FRAGCONF(completedOps=0) for
     * a main-query scanCte.
     */
    DEB_CTE(("(%u) cte_scan_start: no part for rootFragId=%u "
             "numOwners=%u node=%u",
             instance(), requestPtr.p->m_rootFragId, numOwners,
             treeNodePtr.p->m_node_no));
    /* No per-REQ bump was made, so nothing to decrement from
     * requestPtr.m_outstanding. */
    data.m_endOfData = true;
    treeNodePtr.p->m_state = TreeNode::TN_INACTIVE;
    ndbrequire(requestPtr.p->m_cnt_active > 0);
    DEC_CNT_ACTIVE(requestPtr.p, "cte_scan_start_skip",
                   treeNodePtr.p->m_node_no);
    requestPtr.p->m_completed_tree_nodes.set(treeNodePtr.p->m_node_no);
    if (treeNodePtr.p->m_bits & TreeNode::T_CTE_SCAN) {
      requestPtr.p->m_cteScansComplete++;
    }
    handleTreeNodeComplete(signal, requestPtr, treeNodePtr);
    return;
  }

  /**
   * RNIL when the groups go to the API or to DBSPJ as rows. When the
   * scanCte is an aggregate leaf they feed an aggregation in DBLQH on
   * the node of each part, whose key cte_scan_joinAggStateKey gives for
   * every request sent; here it only tells the two cases apart.
   */
  data.m_joinAggStateKey = cte_scan_joinAggStateKey(
      requestPtr.p, treeNodePtr.p, data.m_nodeSlots[0].m_sourceNodeId);

  cte_scan_sendBatch(signal, requestPtr, treeNodePtr, cteIdx);
}

/**
 * Whether this request reads part 'part' of a CTE: the request that holds
 * fragment (part % R) of the query's routing table, R being the routing
 * table's fragment count. It is the rule of the first scan of a CTE body
 * (cteRootShareHolds), from the fragments cteRootShareInit kept when the
 * scanCte, or a CTE body scan before it, was built. DBTC gives every
 * fragment of the routing table to exactly one request, so every part is
 * read by exactly one.
 *
 * Without those fragments (a scanCte built after the start signal was
 * consumed, in a query without a CTE body scan) the request is taken to
 * have its one root fragment, as it did before requests could hold
 * several: part K is read by the request of fragment K.
 */
bool Dbspj::cteScanHoldsPart(const Request *requestP, Uint32 part) const {
  if (unlikely(requestP->m_cteRootPartitionCount == 0)) {
    return part == requestP->m_rootFragId;
  }
  return cteRootShareHolds(requestP, part);
}

/**
 * The aggregation that the groups of a scanCte feed on the node of the
 * part read, when the scanCte is an aggregate leaf: the enclosing CTE's
 * for a scanCte in a CTE subtree (CTE-2 reads CTE-1), else the main
 * query's. The groups go into its JoinAggInterpreter in DBLQH on that
 * node, not to the API or to DBSPJ. RNIL for a scanCte that is no
 * aggregate leaf.
 */
Uint32 Dbspj::cte_scan_joinAggStateKey(const Request *requestP,
                                       const TreeNode *treeNodeP,
                                       Uint32 nodeId) const {
  if ((treeNodeP->m_bits & TreeNode::T_AGGREGATE_LEAF) == 0) {
    return RNIL;
  }
  Uint32 baseKey;
  if (treeNodeP->m_cteId != RNIL) {
    // Inside a CTE subtree: feed into enclosing CTE's local aggregation.
    Uint32 encCteIdx = RNIL;
    for (Uint32 i = 0; i < requestP->m_numCtes; i++) {
      if (requestP->m_cteContexts[i].m_cteId == treeNodeP->m_cteId) {
        encCteIdx = i;
        break;
      }
    }
    ndbrequire(encCteIdx != RNIL);
    baseKey =
        requestP->m_cteAggStateKeys[encCteIdx * MAX_NDB_NODES + nodeId];
  } else {
    // Main query aggregate leaf: feed into main aggregation.
    baseKey = requestP->m_aggStateKeys[nodeId];
  }
  /* P2c: post-READY path — see the cte_lookup_send twin. */
  ndbrequire(baseKey != RNIL);
  return JoinAggregationState::encodeAggStateKey(
      baseKey, treeNodeP->m_agg_leaf_index);
}

/**
 * The parts of a CTE that a request reads at once.
 *
 * Groups that feed an aggregation in DBLQH: the request's share of the
 * fragment scans the query may run at once (PARALLEL_SCANS,
 * Request::m_parallelScansShare), a part counting as a fragment; all of
 * them when the query did not ask.
 *
 * Groups that go to the API or to DBSPJ as rows: one. DBLQH numbers the
 * rows of each CTE_SCAN_REQ from 0, and that number is the row's
 * correlation id in the batch, so two parts in one batch would give two
 * rows the same id. One part a batch also keeps the batch within the
 * rows the API's buffer was sized for.
 */
Uint32 Dbspj::cte_scan_partsAtOnce(const Request *requestP,
                                   const TreeNode *treeNodeP) const {
  const CteScanData &data = treeNodeP->m_cteScan_data;
  if (data.m_joinAggStateKey == RNIL) {
    return 1;
  }
  if (requestP->m_parallelScansShare != 0) {
    if (treeNodeP->m_cteId != RNIL) {
      /* A scanCte in a CTE body (CTE reads CTE): the bodies the request
       * runs now divide the share. */
      return cteBodyParallelScansShare(requestP,
                                       requestP->m_parallelScansShare);
    }
    return requestP->m_parallelScansShare;
  }
  return data.m_numNodeSlots;
}

/**
 * RONDB-1124: the part of this request's share of the parallel scans
 * that a scan of one CTE body takes.
 *
 * DBTC starts every CTE that depends on no other at once, and each
 * dependent CTE when those it reads are ready, so a request can run the
 * bodies of several CTEs at the same time. Each body scans one table at
 * a time, as the main query does. With the whole share for each of
 * them, the request would run the share times the bodies.
 *
 * The share is divided by the bodies the request runs now, those it has
 * started and not yet finished locally (CTE_MATERIALIZING), at least
 * one scan for each. It is taken each time a scan starts a round of
 * fragments (scanFrag_parallelism), so a body gets more when another has
 * finished, and less from its next round on when another has started;
 * the rounds already running are not changed. With more bodies than the
 * share each still runs one scan at a time: the CTEs are not run one
 * after the other.
 */
Uint32 Dbspj::cteBodyParallelScansShare(const Request *requestP,
                                        Uint32 share) const {
  Uint32 running = 0;
  for (Uint32 i = 0; i < requestP->m_numCtes; i++) {
    if (requestP->m_cteContexts[i].m_state == CteContext::CTE_MATERIALIZING) {
      running++;
    }
  }
  if (running > 1) {
    share /= running;
    if (share == 0) {
      share = 1;
    }
  }
  return share;
}

/**
 * Send the CTE_SCAN_REQs of a batch of a scanCte: go on with the parts
 * that are open, then open parts not yet started while fewer than
 * cte_scan_partsAtOnce are read. Called when no request of the scan is
 * outstanding: from cte_scan_start, and for each later batch from
 * cte_scan_execSCAN_NEXTREQ. Returns the number sent.
 *
 * A part is open when DBLQH gave a position to go on from (m_scanIterI),
 * and not started when it has none and is not at its end: a reply without
 * EndOfData always has the position (execCTE_SCAN_CONF checks).
 */
Uint32 Dbspj::cte_scan_sendBatch(Signal *signal, Ptr<Request> requestPtr,
                                 Ptr<TreeNode> treeNodePtr, Uint32 cteIdx) {
  CteScanData &data = treeNodePtr.p->m_cteScan_data;
  ndbassert(data.m_outstanding == 0);
  const Uint32 limit =
      cte_scan_partsAtOnce(requestPtr.p, treeNodePtr.p);
  const Uint32 numSlots = data.m_numNodeSlots;
  Uint32 sent = 0;
  /* Pass 0: the open parts. Pass 1: parts not yet started. */
  for (Uint32 pass = 0; pass < 2; pass++) {
    for (Uint32 i = 0; i < numSlots; i++) {
      CteScanData::NodeSlot &slot = data.m_nodeSlots[i];
      if (slot.m_endOfData) {
        continue;
      }
      const bool open = (slot.m_scanIterI != RNIL);
      if (pass == 0) {
        if (!open) {
          continue;
        }
      } else if (open || sent >= limit) {
        continue;
      }
      jam();
      const Uint32 srcNode = slot.m_sourceNodeId;
      const Uint32 aggKey =
          requestPtr.p
              ->m_cteAggStateKeys[cteIdx * (Uint32)MAX_NDB_NODES + srcNode];
      cte_scan_sendReq(signal, requestPtr, treeNodePtr, srcNode, aggKey,
                       slot.m_ownerInstance,
                       cte_scan_joinAggStateKey(requestPtr.p, treeNodePtr.p,
                                                srcNode),
                       slot.m_scanIterI);
      if (requestPtr.p->m_state & Request::RS_ABORTING) {
        return sent;
      }
      sent++;
    }
  }
  return sent;
}

/**
 * A source batch holds one obligation until its reply and all rows arrive.
 * Do not send a close until that batch drains: its reply has the iterator
 * token and its row signals may still be in transit.
 *
 * RONDB-1124 (ronsql_release_plan.md A1): when that ends the batch, no
 * part having a request outstanding, set the scan's completed bit, as a
 * fragment scan does at the end of each batch.  The caller reports it
 * (handleTreeNodeComplete): execCTE_SCAN_CONF when the reply came last,
 * execTRANSID_AI when a row did.  An index scan below the CTE scan only
 * collects the ranges of the CTE rows and sends them when its parent's
 * batch is complete (scanFrag_parent_batch_complete).  The CTE scan set
 * the bit only after its last batch (cte_scan_checkComplete), so at each
 * other batch boundary cleanupBatch released the ranges unsent, and the
 * rows of every batch but the last were lost (finding F18).  The nodes
 * resumed when the CTE scan's batch is complete (TN_RESUME_NODE) were
 * held back the same way.  cte_scan_execSCAN_NEXTREQ clears the bit for
 * the next batch; TN_INACTIVE stays for the real end
 * (cte_scan_checkComplete).  A close request sent here counts as
 * outstanding, so it is checked after it.
 *
 * @return true when this ends a batch of the scan
 */
bool Dbspj::cte_scan_finishBatch(Signal *signal, Ptr<Request> requestPtr,
                                   Ptr<TreeNode> treeNodePtr,
                                   CteScanData::NodeSlot &slot) {
  if (!slot.m_batchPending || slot.m_confPending ||
      slot.m_rowsOutstanding != 0) return false;
  CteScanData &data = treeNodePtr.p->m_cteScan_data;
  ndbrequire(data.m_outstanding > 0 && requestPtr.p->m_outstanding > 0);
  slot.m_batchPending = false;
  data.m_outstanding--;
  requestPtr.p->m_outstanding--;
  if (slot.m_close_pending && !slot.m_endOfData) {
    jam();
    slot.m_close_pending = false;
    cte_scan_sendCloseReq(signal, requestPtr, treeNodePtr,
                          slot.m_sourceNodeId, slot.m_ownerInstance,
                          slot.m_scanIterI);
  }
  if (data.m_outstanding == 0 &&
      treeNodePtr.p->m_state == TreeNode::TN_ACTIVE) {
    jam();
    requestPtr.p->m_completed_tree_nodes.set(treeNodePtr.p->m_node_no);
    return true;
  }
  return false;
}

bool Dbspj::cte_scan_checkComplete(Ptr<Request> requestPtr,
                                    Ptr<TreeNode> treeNodePtr) {
  CteScanData &data = treeNodePtr.p->m_cteScan_data;
  data.m_endOfData = true;
  for (Uint32 i = 0; i < data.m_numNodeSlots; i++) {
    if (!data.m_nodeSlots[i].m_endOfData) {
      data.m_endOfData = false;
      return false;
    }
  }
  if (data.m_outstanding != 0 ||
      treeNodePtr.p->m_state != TreeNode::TN_ACTIVE) return false;
  jam();
  treeNodePtr.p->m_state = TreeNode::TN_INACTIVE;
  ndbrequire(requestPtr.p->m_cnt_active > 0);
  DEC_CNT_ACTIVE(requestPtr.p, "cte_scan_checkComplete",
                 treeNodePtr.p->m_node_no);
  requestPtr.p->m_completed_tree_nodes.set(treeNodePtr.p->m_node_no);
  if (!(requestPtr.p->m_state & Request::RS_ABORTING) &&
      (treeNodePtr.p->m_bits & TreeNode::T_CTE_SCAN)) {
    requestPtr.p->m_cteScansComplete++;
  }
  return true;
}

void Dbspj::cte_scan_countSignal(Signal *signal, Ptr<Request> requestPtr,
                                  Ptr<TreeNode> treeNodePtr, Uint32 cnt) {
  jam();
  CteScanData &data = treeNodePtr.p->m_cteScan_data;
  CteScanData::NodeSlot *slot =
      cte_scan_findNodeSlot(data, refToNode(signal->getSendersBlockRef()));
  ndbrequire(slot != nullptr && slot->m_batchPending);
  ndbrequire(cnt <= data.m_batchSize);
  const Int32 rows = slot->m_rowsOutstanding - Int32(cnt);
  ndbrequire(rows >= -Int32(data.m_batchSize));
  ndbrequire(slot->m_confPending || rows >= 0);
  slot->m_rowsOutstanding = rows;
  // When this row ends a batch, the completed bit is set and
  // execTRANSID_AI reports it after it has processed the row.
  (void)cte_scan_finishBatch(signal, requestPtr, treeNodePtr, *slot);
  // execTRANSID_AI processes this last row before notifying descendants
  // and calling checkBatchComplete.
  cte_scan_checkComplete(requestPtr, treeNodePtr);
}

/**
 * SCAN_NEXTREQ handler for CTE_SCAN as main-SELECT root.
 *
 * The previous batch's CTE_SCAN_CONFs have all arrived (checkBatchComplete
 * → sendConf emitted SCAN_FRAGCONF(fragmentCompleted=0) and the API
 * responded with SCAN_NEXTREQ).  For every per-source-node slot that
 * still has rows to deliver (scanIterI != RNIL, !m_endOfData), send a
 * continuation CTE_SCAN_REQ with SignalLengthContinue echoing the
 * stashed scanIterI so DBLQH resumes from the saved CteScanIterState.
 * Then open parts of this request that are not yet started, up to the
 * parts it reads at once (cte_scan_sendBatch).
 *
 * Also called without the API: for a scanCte in a CTE subtree
 * (handleCtePhaseNextBatch) and for a main-query scanCte that feeds an
 * aggregation (handleJoinAggNextBatch), where a batch boundary comes
 * when the open parts are at their end and others are not yet started.
 */
void Dbspj::cte_scan_execSCAN_NEXTREQ(Signal *signal, Ptr<Request> requestPtr,
                                       Ptr<TreeNode> treeNodePtr) {
  jam();
  CteScanData &data = treeNodePtr.p->m_cteScan_data;
  ndbassert(treeNodePtr.p->m_state == TreeNode::TN_ACTIVE);
  ndbassert(data.m_outstanding == 0);
  ndbassert(!data.m_endOfData);

  const Uint32 cteIdx = [&]{
    for (Uint32 i = 0; i < requestPtr.p->m_numCtes; i++) {
      if (requestPtr.p->m_cteContexts[i].m_cteId == data.m_cteId) return i;
    }
    ndbabort();
    return Uint32{0};
  }();

  const Uint32 sent = cte_scan_sendBatch(signal, requestPtr, treeNodePtr,
                                         cteIdx);
  if (requestPtr.p->m_state & Request::RS_ABORTING) return;
  /* At least one part must be open or not yet started; otherwise we
   * wouldn't be here (the tree would have transitioned to TN_INACTIVE at
   * the previous CONF and checkBatchComplete would have sent
   * fragmentCompleted=1). */
  ndbrequire(sent > 0);
  requestPtr.p->m_completed_tree_nodes.clear(treeNodePtr.p->m_node_no);
}

void Dbspj::execCTE_SCAN_CONF(Signal *signal) {
  jamEntry();
  const CteScanConf *conf =
      reinterpret_cast<const CteScanConf *>(signal->getDataPtr());

  Ptr<TreeNode> treeNodePtr;
  ndbrequire(m_treenode_pool.getPtr(treeNodePtr, conf->senderData));

  Ptr<Request> requestPtr;
  ndbrequire(m_request_pool.getPtr(requestPtr, treeNodePtr.p->m_requestPtrI));

  DEB_CTE(("(%u) execCTE_SCAN_CONF: node=%u rootFragId=%u numRows=%u "
           "flags=0x%x m_rows_before=%u outstanding=%u req_outstanding=%u",
           instance(), treeNodePtr.p->m_node_no,
           requestPtr.p->m_rootFragId,
           conf->numRows, conf->flags,
           requestPtr.p->m_rows,
           treeNodePtr.p->m_cteScan_data.m_outstanding,
           requestPtr.p->m_outstanding));

  CteScanData &data = treeNodePtr.p->m_cteScan_data;
  CteScanData::NodeSlot *slot =
      cte_scan_findNodeSlot(data, refToNode(conf->senderRef));
  ndbrequire(slot != nullptr && slot->m_batchPending && slot->m_confPending);
  ndbrequire(slot->m_ownerInstance == refToInstance(conf->senderRef));
  ndbrequire(conf->numRowsToSpj <= data.m_batchSize);
  const Int32 rows = slot->m_rowsOutstanding + Int32(conf->numRowsToSpj);
  ndbrequire(rows >= 0 && rows <= Int32(data.m_batchSize));
  slot->m_rowsOutstanding = rows;
  slot->m_confPending = false;
  slot->m_scanIterI = conf->scanIterI;
  slot->m_endOfData = (conf->flags & CteScanConf::EndOfData) != 0;
  if (slot->m_endOfData) slot->m_close_pending = false;
  bool badReply = false;
  if (unlikely(!slot->m_endOfData && slot->m_scanIterI == RNIL)) {
    /**
     * More groups to come, but no position to go on from. The part would
     * be taken as not yet started and read again from its first group
     * (cte_scan_sendBatch). Fail the request instead.
     */
    jam();
    ndbassert(false);
    slot->m_endOfData = true;
    slot->m_close_pending = false;
    badReply = true;
  }

  // Preserve API row accounting; numRowsToSpj independently counts
  // the residual rows that must arrive here, including during abort.
  if (data.m_joinAggStateKey == RNIL &&
      ((treeNodePtr.p->m_bits & TreeNode::T_USER_PROJECTION) ||
       treeNodePtr.p->isLeaf())) {
    requestPtr.p->m_rows += conf->numRows;
  }

  // This may send a close and overwrite the incoming signal.
  const bool batchDone =
      cte_scan_finishBatch(signal, requestPtr, treeNodePtr, *slot);
  if (unlikely(badReply)) {
    jam();
    // abort() is a no-op if an earlier failure already started cleanup.
    abort(signal, requestPtr, DbspjErr::InternalError);
  }
  const bool scanDone = cte_scan_checkComplete(requestPtr, treeNodePtr);
  /**
   * RONDB-1124 (A1): the end of a batch is reported as the end of the
   * scan was, once: the last batch ends both.  As for a fragment scan
   * (scanFrag_execSCAN_FRAGCONF), an aggregation ancestor then sweeps the
   * outer-joined lookups below it; a row whose NULL row went out is
   * marked, so the sweep at quiescence (handleAggCteScanBatchComplete)
   * sends none of them again.
   */
  if (batchDone || scanDone) {
    jam();
    handleTreeNodeComplete(signal, requestPtr, treeNodePtr);
    if (treeNodePtr.p->m_bits & TreeNode::T_AGGREGATE_ANCESTOR) {
      jam();
      const Uint32 err =
          handleAggScanBatchComplete(signal, requestPtr, treeNodePtr);
      if (unlikely(err != 0)) {
        jam();
        abortAndCheckBatchComplete(signal, requestPtr, err);
        return;
      }
    }
  }

  checkBatchComplete(signal, requestPtr);
}

void Dbspj::execCTE_SCAN_REF(Signal *signal) {
  jamEntry();
  const CteScanRef *ref =
      reinterpret_cast<const CteScanRef *>(signal->getDataPtr());

  Ptr<TreeNode> treeNodePtr;
  ndbrequire(m_treenode_pool.getPtr(treeNodePtr, ref->senderData));

  Ptr<Request> requestPtr;
  ndbrequire(m_request_pool.getPtr(requestPtr, treeNodePtr.p->m_requestPtrI));

  DEB_CTE(("(%u) execCTE_SCAN_REF: node=%u errorCode=%u "
           "outstanding=%u req_outstanding=%u",
           instance(), treeNodePtr.p->m_node_no, ref->errorCode,
           treeNodePtr.p->m_cteScan_data.m_outstanding,
           requestPtr.p->m_outstanding));

  CteScanData &data = treeNodePtr.p->m_cteScan_data;
  const Uint32 errorCode = ref->errorCode;
  CteScanData::NodeSlot *slot =
      cte_scan_findNodeSlot(data, refToNode(ref->senderRef));
  ndbrequire(slot != nullptr && slot->m_batchPending && slot->m_confPending);
  ndbrequire(slot->m_ownerInstance == refToInstance(ref->senderRef));
  ndbrequire(ref->numRowsToSpj <= data.m_batchSize);
  const Int32 rows = slot->m_rowsOutstanding + Int32(ref->numRowsToSpj);
  ndbrequire(rows >= 0 && rows <= Int32(data.m_batchSize));
  slot->m_rowsOutstanding = rows;
  slot->m_confPending = false;
  slot->m_scanIterI = RNIL;
  slot->m_endOfData = true;
  slot->m_close_pending = false;
  (void)cte_scan_finishBatch(signal, requestPtr, treeNodePtr, *slot);

  abort(signal, requestPtr, errorCode);
  // abort() is a no-op if an earlier failure already started cleanup.
  cte_scan_checkComplete(requestPtr, treeNodePtr);
  checkBatchComplete(signal, requestPtr);
}

void Dbspj::cte_scan_cleanup(Ptr<Request> requestPtr,
                              Ptr<TreeNode> treeNodePtr) {
  jam();
  cleanup_common(requestPtr, treeNodePtr);
}

/**
 * Round-trip close REQ: asks DBLQH to free the CteScanIterState pool
 * record for scanIterI and reply with an EndOfData CONF.  The CONF
 * drives the normal execCTE_SCAN_CONF accounting path so the tree
 * node can transition TN_INACTIVE cleanly.  Bumps per-REQ counters
 * like cte_scan_sendReq so checkBatchComplete waits for the close
 * CONF before firing SCAN_FRAGREF.
 */
void Dbspj::cte_scan_sendCloseReq(Signal *signal, Ptr<Request> requestPtr,
                                   Ptr<TreeNode> treeNodePtr,
                                   Uint32 sourceNodeId,
                                   Uint32 ownerInstance,
                                   Uint32 scanIterI) {
  ndbrequire(scanIterI != RNIL);
  CteScanData &data = treeNodePtr.p->m_cteScan_data;
  CteScanData::NodeSlot *slot = cte_scan_findNodeSlot(data, sourceNodeId);
  ndbrequire(slot != nullptr && !slot->m_batchPending);
  ndbrequire(slot->m_rowsOutstanding == 0 && !slot->m_confPending);
  slot->m_scanIterI = RNIL;
  slot->m_close_pending = false;
  if (unlikely(!getNodeInfo(sourceNodeId).m_connected)) {
    // No batch is in flight. Do not create a new wait on a dead owner.
    jam();
    slot->m_endOfData = true;
    return;
  }
  slot->m_confPending = true;
  slot->m_batchPending = true;
  CteScanReq *req =
      reinterpret_cast<CteScanReq *>(signal->getDataPtrSend());
  req->senderRef = reference();
  req->senderData = treeNodePtr.i;  // needed so DBLQH's CONF routes back
  req->aggStateKey = RNIL;           // unused on close path
  req->transId1 = requestPtr.p->m_transId[0];
  req->transId2 = requestPtr.p->m_transId[1];
  req->batchSize = 0;
  req->resultRef = 0;
  req->resultData = 0;
  req->joinAggStateKey = RNIL;
  req->coordinatorRef = requestPtr.p->m_senderRef;
  req->scanIterI = scanIterI;
  req->flags = CteScanReq::CloseFlag;

  ndbrequire(ownerInstance > 0);
  Uint32 ref = numberToRef(DBLQH, ownerInstance, sourceNodeId);
  sendSignal(ref, GSN_CTE_SCAN_REQ, signal,
             CteScanReq::SignalLengthClose, JBB);

  data.m_outstanding++;
  requestPtr.p->m_outstanding++;
}

/**
 * Close paused sources immediately; defer closure of each in-flight
 * source until its own reply and rows have drained.
 */
void Dbspj::cte_scan_abort(Signal *signal, Ptr<Request> requestPtr,
                            Ptr<TreeNode> treeNodePtr) {
  jam();
  if (treeNodePtr.p->m_state != TreeNode::TN_ACTIVE) return;
  CteScanData &data = treeNodePtr.p->m_cteScan_data;
  for (Uint32 i = 0; i < data.m_numNodeSlots; i++) {
    CteScanData::NodeSlot &slot = data.m_nodeSlots[i];
    if (slot.m_endOfData) continue;
    if (slot.m_batchPending) {
      jam();
      slot.m_close_pending = true;
    } else if (slot.m_scanIterI != RNIL) {
      jam();
      cte_scan_sendCloseReq(signal, requestPtr, treeNodePtr,
                            slot.m_sourceNodeId, slot.m_ownerInstance,
                            slot.m_scanIterI);
    } else {
      // Slot allocated, but sending its first REQ failed.
      slot.m_endOfData = true;
    }
  }
  cte_scan_checkComplete(requestPtr, treeNodePtr);
}

Uint32 Dbspj::cte_scan_execNODE_FAILREP(Signal *,
                                         Ptr<Request> requestPtr,
                                         Ptr<TreeNode> treeNodePtr,
                                         NdbNodeBitmask mask) {
  CteScanData &data = treeNodePtr.p->m_cteScan_data;
  bool affected = false;
  for (Uint32 i = 0; i < data.m_numNodeSlots; i++) {
    CteScanData::NodeSlot &slot = data.m_nodeSlots[i];
    if (!mask.get(slot.m_sourceNodeId)) continue;
    jam();
    affected = true;
    // NODE_FAILREP guarantees that neither reply nor remaining rows
    // can arrive. Retire only this failed source's batch obligation.
    if (slot.m_batchPending) {
      ndbrequire(data.m_outstanding > 0 && requestPtr.p->m_outstanding > 0);
      data.m_outstanding--;
      requestPtr.p->m_outstanding--;
    }
    slot.m_batchPending = false;
    slot.m_confPending = false;
    slot.m_rowsOutstanding = 0;
    slot.m_scanIterI = RNIL;
    slot.m_endOfData = true;
    slot.m_close_pending = false;
  }
  // An unstarted or paused scan also depends on its original topology.
  mask.bitAND(data.m_nodes);
  if (!affected && mask.isclear()) return 0;
  if (requestPtr.p->m_state & Request::RS_ABORTING) {
    cte_scan_checkComplete(requestPtr, treeNodePtr);
  }
  // nodeFail() aborts the request and calls checkBatchComplete.
  return 1;
}

bool Dbspj::cte_scan_checkNode(const Ptr<Request> requestPtr,
                                const Ptr<TreeNode> treeNodePtr) {
  return true;
}

void Dbspj::cte_scan_dumpNode(const Ptr<Request> requestPtr,
                               const Ptr<TreeNode> treeNodePtr) {
  g_eventLogger->info("CTE_SCAN: cteId=%u numResultCols=%u",
                      treeNodePtr.p->m_cteScan_data.m_cteId,
                      treeNodePtr.p->m_cteScan_data.m_numResultCols);
}

/**
 * CTE scan completion and main query start (DAG scheduler,
 * cte_dag_scheduler_plan.md).
 *
 * sendCteScanDoneRep() is called from batchComplete()'s per-CTE sweep
 * when ONE CTE's materialization subtree has finished on this DBSPJ
 * worker.  It sends CTE_PHASE_COMPLETE_REP with that cteId.
 *
 * execCTE_PHASE_START_REQ() is the per-CTE READY broadcast from DBTC:
 * that CTE's hash tables are redistributed cluster-wide.  Mark it
 * READY and start every not-yet-started CTE whose full dependency
 * mask is now satisfied.
 *
 * execCTE_START_MAIN_REQ() is the final transition: all CTEs are
 * READY, start the main query root node.
 */
void Dbspj::sendCteScanDoneRep(Signal *signal, Ptr<Request> requestPtr,
                               const CteContext &cctx) {
  jam();
  CtePhaseCompleteRep *rep =
      reinterpret_cast<CtePhaseCompleteRep *>(signal->getDataPtrSend());
  rep->senderRef = reference();
  rep->senderData = requestPtr.p->m_senderData;
  rep->cteId = cctx.m_cteId;
  rep->transId1 = requestPtr.p->m_transId[0];
  rep->transId2 = requestPtr.p->m_transId[1];
  DEB_CTE_PHASE(("(%u)DBSPJ send CTE_PHASE_COMPLETE_REP: "
                 "senderData=%u cteId=%u transid=(0x%x,0x%x) "
                 "outstanding=%u cnt_active=%u completed=0x%x active=0x%x",
                 instance(), rep->senderData, rep->cteId,
                 rep->transId1, rep->transId2,
                 requestPtr.p->m_outstanding, requestPtr.p->m_cnt_active,
                 requestPtr.p->m_completed_tree_nodes.rep.data[0],
                 requestPtr.p->m_active_tree_nodes.rep.data[0]));
  sendSignal(requestPtr.p->m_senderRef, GSN_CTE_PHASE_COMPLETE_REP,
             signal, CtePhaseCompleteRep::SignalLength, JBB);
}

/**
 * RONDB-1120 P2b: parse the key/owner transport section riding the
 * per-CTE READY broadcast and CTE_START_MAIN_REQ (format documented
 * at CteStartMainReq::KeysSectionNum).  While execution still gates
 * on SETUP_CONF this duplicates the SCAN_FRAGREQ aggKeys section —
 * values are cross-checked (debug) and overwritten (idempotent);
 * after the P2c un-gating these carriers are the ONLY key source.
 */
void Dbspj::parseJoinAggKeySection(SectionHandle &handle,
                                   Ptr<Request> requestPtr) {
  SegmentedSectionPtr secPtr;
  if (!handle.getSection(secPtr, CteStartMainReq::KeysSectionNum)) {
    jam();
    releaseSections(handle);
    return;
  }
  SectionReader reader(secPtr, getSectionSegmentPool());
  const Uint32 max_nodes = MAX_NDB_NODES;
  Uint32 remaining = reader.getSize();
  while (remaining >= 2) {
    Uint32 blockCteId, cnt;
    ndbrequire(reader.getWord(&blockCteId));
    ndbrequire(reader.getWord(&cnt));
    remaining -= 2;
    ndbrequire(remaining >= cnt * 3);
    Uint32 cteIdx = RNIL;
    if (blockCteId != CteStartMainReq::KEYS_CTE_ID_MAIN) {
      for (Uint32 i = 0; i < requestPtr.p->m_numCtes; i++) {
        if (requestPtr.p->m_cteContexts[i].m_cteId == blockCteId) {
          cteIdx = i;
          break;
        }
      }
      ndbrequire(cteIdx != RNIL);
      ndbrequire(requestPtr.p->m_cteAggStateKeys != nullptr);
    }
    for (Uint32 k = 0; k < cnt; k++) {
      Uint32 nodeId, aggKey, owner;
      ndbrequire(reader.getWord(&nodeId));
      ndbrequire(reader.getWord(&aggKey));
      ndbrequire(reader.getWord(&owner));
      ndbrequire(nodeId < max_nodes);
      if (blockCteId == CteStartMainReq::KEYS_CTE_ID_MAIN) {
        /* P2c: the SCAN_FRAGREQ section pre-fills RNIL (key-less);
         * dual-era equality still checked when a real key was set. */
        ndbassert(!requestPtr.p->m_aggNodes.get(nodeId) ||
                  requestPtr.p->m_aggStateKeys[nodeId] == aggKey ||
                  requestPtr.p->m_aggStateKeys[nodeId] == RNIL);
        requestPtr.p->m_aggStateKeys[nodeId] = aggKey;
        requestPtr.p->m_aggNodes.set(nodeId);
      } else {
        ndbassert(
            requestPtr.p->m_cteAggStateKeys[cteIdx * max_nodes + nodeId] ==
                aggKey ||
            requestPtr.p->m_cteAggStateKeys[cteIdx * max_nodes + nodeId] ==
                RNIL);
        requestPtr.p->m_cteAggStateKeys[cteIdx * max_nodes + nodeId] =
            aggKey;
        requestPtr.p->m_cteAggOwnerInstances[cteIdx * max_nodes + nodeId] =
            owner;
      }
    }
    remaining -= cnt * 3;
  }
  ndbrequire(remaining == 0);
  releaseSections(handle);
}

/**
 * RONDB-1124: section 1 of a READY signal, the results of the scalar CTEs
 * that the filter of a CTE scan reads as linked columns
 * (CteStartMainReq::ScalarValuesSectionNum): blocks of
 * [cteId, words, the linked entries].  The entries of each CTE are kept
 * in a section of its CteContext, for cte_scan_appendLinkedCte; a CTE
 * that has its entries keeps them (every READY signal repeats the blocks
 * of the CTEs that are complete).  Does not release the handle: the
 * caller goes on to section 0.
 *
 * Returns false for a section that is not in this format.  The request
 * is then as before the signal.  Running out of section memory is not an
 * error here: the CTE stays without entries, and a scan that needs them
 * fails the request (DbspjErr::CteScalarResultMissing).
 */
bool Dbspj::parseCteScalarValuesSection(SectionHandle &handle,
                                        Ptr<Request> requestPtr) {
  if (handle.m_cnt <= CteStartMainReq::ScalarValuesSectionNum) {
    return true;
  }
  jam();
  SegmentedSectionPtr secPtr;
  ndbrequire(
      handle.getSection(secPtr, CteStartMainReq::ScalarValuesSectionNum));

  /* First the format, so that a wrong section changes nothing. */
  {
    SectionReader reader(secPtr, getSectionSegmentPool());
    Uint32 remaining = reader.getSize();
    while (remaining > 0) {
      Uint32 hdr[2];
      if (unlikely(remaining < 2 || !reader.getWords(hdr, 2))) {
        jam();
        return false;
      }
      remaining -= 2;
      const Uint32 words = hdr[1];
      if (unlikely(words == 0 || words > remaining)) {
        jam();
        return false;
      }
      bool known = false;
      for (Uint32 i = 0; i < requestPtr.p->m_numCtes; i++) {
        if (requestPtr.p->m_cteContexts[i].m_cteId == hdr[0]) {
          known = true;
          break;
        }
      }
      if (unlikely(!known)) {
        jam();
        return false;
      }
      /* SectionReader::step returns false for a step that ends at the end
       * of the section, so the entries of the last block are not stepped
       * over: words <= remaining is checked above. */
      if (words < remaining && unlikely(!reader.step(words))) {
        jam();
        return false;
      }
      remaining -= words;
    }
  }

  SectionReader reader(secPtr, getSectionSegmentPool());
  Uint32 remaining = reader.getSize();
  while (remaining > 0) {
    Uint32 hdr[2];
    ndbrequire(reader.getWords(hdr, 2));
    remaining -= 2;
    const Uint32 words = hdr[1];
    CteContext *cteCtx = nullptr;
    for (Uint32 i = 0; i < requestPtr.p->m_numCtes; i++) {
      if (requestPtr.p->m_cteContexts[i].m_cteId == hdr[0]) {
        cteCtx = &requestPtr.p->m_cteContexts[i];
        break;
      }
    }
    ndbrequire(cteCtx != nullptr);
    bool keep = (cteCtx->m_scalarValuesPtrI == RNIL);
    Uint32 valuesPtrI = RNIL;
    Uint32 left = words;
    while (left > 0) {
      Uint32 buf[32];
      const Uint32 n = (left < 32) ? left : 32;
      ndbrequire(reader.getWords(buf, n));
      if (keep && unlikely(!appendToSection(valuesPtrI, buf, n))) {
        jam();
        if (valuesPtrI != RNIL) {
          releaseSection(valuesPtrI);
          valuesPtrI = RNIL;
        }
        keep = false;
      }
      left -= n;
    }
    if (keep) {
      jam();
      cteCtx->m_scalarValuesPtrI = valuesPtrI;
    }
    remaining -= words;
  }
  return true;
}

void Dbspj::execCTE_PHASE_START_REQ(Signal *signal) {
  jamEntry();
  const CtePhaseStartReq *req =
      reinterpret_cast<const CtePhaseStartReq *>(signal->getDataPtr());
  SectionHandle handle(this, signal);

  Request key;
  key.m_senderData = req->senderData;
  key.m_transId[0] = req->transId1;
  key.m_transId[1] = req->transId2;

  Ptr<Request> requestPtr;
  if (unlikely(!m_scan_request_hash.find(requestPtr, key))) {
    jam();
    releaseSections(handle);
    return;  // Worker may have been released by an earlier abort.
  }
  if ((requestPtr.p->m_state & Request::RS_ABORTING) != 0 ||
      requestPtr.p->m_state == Request::RS_ABORTED) {
    jam();
    releaseSections(handle);
    return;  // Late READY must not restart an aborting worker.
  }

  /* RONDB-1124: the results of scalar CTEs for the filter of a CTE scan
   * (section 1), before parseJoinAggKeySection releases the sections.
   * A section in another format is wrong input from the DBTC node: the
   * signal is ignored and the sender reported, which disconnects it; its
   * failure then ends this request. */
  if (unlikely(!parseCteScalarValuesSection(handle, requestPtr))) {
    jam();
    const NodeId senderNodeId = refToNode(req->senderRef);
    releaseSections(handle);
    ndbassert(false);
    reportMaliciousSignal(signal, senderNodeId, VT_SPJ_MALFORMED_REQUEST);
    return;
  }

  /* RONDB-1120 P2b: install this CTE's key/owner block before the
   * READY transition — dependents started below may probe it. */
  parseJoinAggKeySection(handle, requestPtr);

  const Uint32 readyCteId = req->cteId;

  /* DAG scheduler: per-CTE READY broadcast.  Do NOT touch
   * m_outstanding / m_cnt_active — other CTEs' scans may legitimately
   * be in flight (the old per-phase handler's "residual" reset is
   * exactly what concurrency forbids; per-CTE reports are only sent
   * at true quiescence points, so there is no residue either). */
  DEB_CTE(("(%u) execCTE_PHASE_START_REQ: readyCteId=%u outstanding=%u "
           "cnt_active=%u ctesReady=%u",
           instance(), readyCteId, requestPtr.p->m_outstanding,
           requestPtr.p->m_cnt_active, requestPtr.p->m_ctesReady));

  Uint64 readyMask = 0;
  for (Uint32 i = 0; i < requestPtr.p->m_numCtes; i++) {
    CteContext &ctx = requestPtr.p->m_cteContexts[i];
    if (ctx.m_cteId == readyCteId &&
        ctx.m_state != CteContext::CTE_READY &&
        ctx.m_state != CteContext::CTE_FAILED) {
      jam();
      ctx.m_state = CteContext::CTE_READY;
      requestPtr.p->m_ctesReady++;
    }
    if (ctx.m_state == CteContext::CTE_READY) {
      ndbassert(ctx.m_cteId < 64);
      readyMask |= (Uint64(1) << ctx.m_cteId);
    }
  }

  /* Start every not-yet-started CTE whose dependencies are all READY.
   * They are all marked before the first of them starts, so that its
   * scans count the others when they take their part of the request's
   * parallel scans (RONDB-1124, cteBodyParallelScansShare). */
  Local_TreeNode_list list(m_treenode_pool, requestPtr.p->m_nodes);
  Ptr<TreeNode> treeNodePtr;
  Uint64 startMask = 0;
  for (list.first(treeNodePtr); !treeNodePtr.isNull();
       list.next(treeNodePtr)) {
    if (!(treeNodePtr.p->m_bits & TreeNode::T_CTE_SCAN)) continue;
    if (treeNodePtr.p->m_parentPtrI != RNIL) continue;
    jam();
    for (Uint32 i = 0; i < requestPtr.p->m_numCtes; i++) {
      CteContext &ctx = requestPtr.p->m_cteContexts[i];
      if (ctx.m_cteId == treeNodePtr.p->m_cteId &&
          ctx.m_state == CteContext::CTE_NOT_STARTED &&
          (ctx.m_depMask & ~readyMask) == 0) {
        jam();
        ndbrequire(ctx.m_cteId < 64);
        ctx.m_state = CteContext::CTE_MATERIALIZING;
        startMask |= (Uint64(1) << ctx.m_cteId);
        break;
      }
    }
  }
  for (list.first(treeNodePtr); !treeNodePtr.isNull();
       list.next(treeNodePtr)) {
    if (!(treeNodePtr.p->m_bits & TreeNode::T_CTE_SCAN)) continue;
    if (treeNodePtr.p->m_parentPtrI != RNIL) continue;
    const Uint32 startCteId = treeNodePtr.p->m_cteId;
    if (startCteId >= 64 || (startMask & (Uint64(1) << startCteId)) == 0) {
      continue;
    }
    jam();
    /* One root for each CTE, as the search above found it */
    startMask &= ~(Uint64(1) << startCteId);
    DEB_CTE(("(%u) execCTE_PHASE_START_REQ: START CTE root "
             "node %u (cteId=%u, dependencies satisfied)",
             instance(), treeNodePtr.p->m_node_no,
             treeNodePtr.p->m_cteId));
    ndbrequire(treeNodePtr.p->m_info != 0 &&
               treeNodePtr.p->m_info->m_start != 0);
    (this->*(treeNodePtr.p->m_info->m_start))(
        signal, requestPtr, treeNodePtr);
  }

  checkBatchComplete(signal, requestPtr);
}

void Dbspj::execCTE_START_MAIN_REQ(Signal *signal) {
  jamEntry();
  const CteStartMainReq *req =
      reinterpret_cast<const CteStartMainReq *>(signal->getDataPtr());
  SectionHandle handle(this, signal);

  Request key;
  key.m_senderData = req->senderData;
  key.m_transId[0] = req->transId1;
  key.m_transId[1] = req->transId2;

  Ptr<Request> requestPtr;
  if (unlikely(!m_scan_request_hash.find(requestPtr, key))) {
    jam();
    releaseSections(handle);
    return;  // Worker may have been released by an earlier abort.
  }
  if ((requestPtr.p->m_state & Request::RS_ABORTING) != 0 ||
      requestPtr.p->m_state == Request::RS_ABORTED) {
    jam();
    releaseSections(handle);
    return;  // Late READY must not restart an aborting worker.
  }

  /* RONDB-1124: as in execCTE_PHASE_START_REQ. */
  if (unlikely(!parseCteScalarValuesSection(handle, requestPtr))) {
    jam();
    const NodeId senderNodeId = refToNode(req->senderRef);
    releaseSections(handle);
    ndbassert(false);
    reportMaliciousSignal(signal, senderNodeId, VT_SPJ_MALFORMED_REQUEST);
    return;
  }

  /* RONDB-1120 P2b: install the main + all-CTE key/owner blocks
   * before the main root starts — main probes and feed wire keys
   * consume them. */
  parseJoinAggKeySection(handle, requestPtr);

  // Transition all CTE contexts to READY
  for (Uint32 i = 0; i < requestPtr.p->m_numCtes; i++) {
    requestPtr.p->m_cteContexts[i].m_state = CteContext::CTE_READY;
  }
  requestPtr.p->m_ctesReady = requestPtr.p->m_numCtes;

  /* Clean up residual outstanding/active state from the final CTE phase.
   * All CTE work is done; the main query starts with clean counters. */
  DEB_CTE(("(%u) execCTE_START_MAIN_REQ: before reset outstanding=%u "
           "cnt_active=%u",
           instance(), requestPtr.p->m_outstanding,
           requestPtr.p->m_cnt_active));
  ndbassert(requestPtr.p->m_outstanding == 0);
  ndbassert(requestPtr.p->m_cnt_active == 0);
  requestPtr.p->m_outstanding = 0;
  requestPtr.p->m_cnt_active = 0;

  // Clear CTE phase flag
  requestPtr.p->m_bits &= ~Request::RT_CTE_PHASE;

  // Start the main query root node — first node NOT inside a
  // CTE subtree. Use m_cteId == RNIL as the canonical "not part
  // of a subtree" check: it covers containers, T_CTE_SCAN
  // materialization nodes, and nested CTE_LOOKUP/CTE_SCAN children
  // (which are not marked T_CTE_SCAN for Part A but still belong
  // to their enclosing subtree via m_cteId).
  Ptr<TreeNode> rootNodePtr;
  {
    Local_TreeNode_list list(m_treenode_pool, requestPtr.p->m_nodes);
    for (list.first(rootNodePtr); !rootNodePtr.isNull();
         list.next(rootNodePtr)) {
      if (rootNodePtr.p->m_cteId == RNIL) {
        break;  // first main-query node
      }
    }
    ndbrequire(!rootNodePtr.isNull());
  }
  DEB_CTE(("(%u) execCTE_START_MAIN_REQ: start root "
           "node %u (all %u CTEs READY)",
           instance(), rootNodePtr.p->m_node_no,
           requestPtr.p->m_numCtes));

  /* Main query nodes were already prepared during the initial
   * prepare pass (DIH fragment resolution done). Just start the
   * main root via checkPrepareComplete() which will find the
   * root and call the proper start method. */
  ndbrequire(rootNodePtr.p->m_info != 0 &&
             rootNodePtr.p->m_info->m_start != 0);
  (this->*(rootNodePtr.p->m_info->m_start))(
      signal, requestPtr, rootNodePtr);

  checkBatchComplete(signal, requestPtr);
}

Uint32 Dbspj::lookup_build(Build_context &ctx, Ptr<Request> requestPtr,
                           const QueryNode *qn, const QueryNodeParameters *qp) {
  Uint32 err = 0;
  Ptr<TreeNode> treeNodePtr;
  const QN_LookupNode *node = (const QN_LookupNode *)qn;
  const QN_LookupParameters *param = (const QN_LookupParameters *)qp;

  DEB_CTE(("(%u) lookup_build", instance()));
  do {
    jam();
    err = DbspjErr::InvalidTreeNodeSpecification;
    if (unlikely(node->len < QN_LookupNode::NodeSize)) {
      jam();
      break;
    }

    err = DbspjErr::InvalidTreeParametersSpecification;
    DEBUG("param len: " << param->len);
    if (unlikely(param->len < QN_LookupParameters::NodeSize)) {
      jam();
      break;
    }

    err = createNode(ctx, requestPtr, treeNodePtr);
    if (unlikely(err != 0)) {
      jam();
      break;
    }

    treeNodePtr.p->m_tableOrIndexId = node->tableId;
    treeNodePtr.p->m_primaryTableId = node->tableId;
    treeNodePtr.p->m_schemaVersion = node->tableVersion;
    treeNodePtr.p->m_info = &g_LookupOpInfo;

    // The table id indexes the key descriptors below (P-2, P-18).
    err = checkTableError(treeNodePtr);
    if (unlikely(err != 0)) {
      jam();
      break;
    }
    Uint32 transId1 = requestPtr.p->m_transId[0];
    Uint32 transId2 = requestPtr.p->m_transId[1];
    Uint32 savePointId = ctx.m_savepointId;

    Uint32 treeBits = node->requestInfo;
    Uint32 paramBits = param->requestInfo;
    // g_eventLogger->info("Dbspj::lookup_build() treeBits=%.8x paramBits=%.8x",
    //         treeBits, paramBits);
    LqhKeyReq *dst = (LqhKeyReq *)treeNodePtr.p->m_lookup_data.m_lqhKeyReq;
    {
      /**
       * static variables
       */
      dst->tcBlockref = reference();
      dst->clientConnectPtr = treeNodePtr.i;

      /**
       * TODO reference()+treeNodePtr.i is passed twice
       *   this can likely be optimized using the requestInfo-bits
       * UPDATE: This can be accomplished by *not* setApplicationAddressFlag
       *         and patch LQH to then instead use tcBlockref/clientConnectPtr
       */
      dst->transId1 = transId1;
      dst->transId2 = transId2;
      dst->savePointId = savePointId;
      dst->scanInfo = 0;
      dst->attrLen = 0;
      /** Initially set reply ref to client, do_send will set SPJ refs if
       * non-LEAF */
      Uint32 var_index = 0;
      Uint32 requestInfo = 0;
      if (requestPtr.p->m_user_id != RNIL) {
        jam();
        var_index++;
      }
      dst->variableData[var_index++] = ctx.m_resultRef;
      dst->variableData[var_index++] = param->resultData;
      LqhKeyReq::setOperation(requestInfo, ZREAD);
      LqhKeyReq::setApplicationAddressFlag(requestInfo, 1);
      LqhKeyReq::setDirtyFlag(requestInfo, 1);
      LqhKeyReq::setSimpleFlag(requestInfo, 1);
      LqhKeyReq::setNormalProtocolFlag(requestInfo, 0);  // Assume T_LEAF
      LqhKeyReq::setCorrFactorFlag(requestInfo, 1);
      LqhKeyReq::setNoDiskFlag(requestInfo,
                               (treeBits & DABits::NI_LINKED_DISK) == 0 &&
                                   (paramBits & DABits::PI_DISK_ATTR) == 0);

      // FirstMatch in a lookup request can just be ignored
      // if (treeBits & DABits::NI_FIRST_MATCH)
      //{}
      // if (treeBits & DABits::NI_ANTI_JOIN)
      //{}

      dst->requestInfo = requestInfo;
    }

    if (treeBits & QN_LookupNode::L_UNIQUE_INDEX) {
      jam();
      treeNodePtr.p->m_bits |= TreeNode::T_UNIQUE_INDEX_LOOKUP;
    }

    Uint32 tableId = node->tableId;
    Uint32 schemaVersion = node->tableVersion;

    Uint32 tableSchemaVersion = tableId + ((schemaVersion << 16) & 0xFFFF0000);
    dst->tableSchemaVersion = tableSchemaVersion;

    ctx.m_resultData = param->resultData;
    treeNodePtr.p->m_lookup_data.m_api_resultRef = ctx.m_resultRef;
    treeNodePtr.p->m_lookup_data.m_api_resultData = param->resultData;
    treeNodePtr.p->m_lookup_data.m_outstanding = 0;

    /**
     * Parse stuff common lookup/scan-frag
     */
    struct DABuffer nodeDA, paramDA;
    nodeDA.ptr = node->optional;
    nodeDA.end = nodeDA.ptr + (node->len - QN_LookupNode::NodeSize);
    paramDA.ptr = param->optional;
    paramDA.end = paramDA.ptr + (param->len - QN_LookupParameters::NodeSize);
    err = parseDA(ctx, requestPtr, treeNodePtr, nodeDA, treeBits, paramDA,
                  paramBits);
    if (unlikely(err != 0)) {
      jam();
      break;
    }

    {
      /**
       * A lookup needs a key: built from each parent row (linked), or
       * fixed in the tree. A child without either, or the lookup root of
       * a scan request (which has no KeyInfo for it) without a fixed key,
       * stopped the node when it was sent (P-8, P-18).
       */
      const bool fixedKey = treeNodePtr.p->m_send.m_keyInfoPtrI != RNIL;
      const bool linkedKey =
          (treeNodePtr.p->m_bits & TreeNode::T_KEYINFO_CONSTRUCTED) != 0;
      const bool hasKey = (treeNodePtr.p->m_parentPtrI != RNIL)
                              ? (fixedKey || linkedKey)
                              : (!requestPtr.p->isScan() || fixedKey);
      if (unlikely(!hasKey)) {
        jam();
        err = flagMaliciousTreeNode(ctx, VT_SPJ_MALFORMED_REQUEST,
                                    DbspjErr::InvalidTreeNodeSpecification);
        break;
      }
    }

    if (treeNodePtr.p->m_bits & TreeNode::T_ATTR_INTERPRETED) {
      jam();
      LqhKeyReq::setInterpretedFlag(dst->requestInfo, 1);
    }

    /**
     * Inherit batch size from parent
     */
    treeNodePtr.p->m_batch_size = 1;
    if (treeNodePtr.p->m_parentPtrI != RNIL) {
      jam();
      Ptr<TreeNode> parentPtr;
      ndbrequire(
          m_treenode_pool.getPtr(parentPtr, treeNodePtr.p->m_parentPtrI));
      treeNodePtr.p->m_batch_size = parentPtr.p->m_batch_size;
    }

    if (ctx.m_start_signal &&
        ctx.m_cteSubtreeRemaining == 0) {
      jam();
      if (requestPtr.p->isScan()) {
        /* CTE query: the start signal is a SCAN_FRAGREQ, not an LqhKeyReq.
         * The constant key is already in m_keyInfoPtrI (serialized in
         * QueryParameters since getOpNo() != 0, expanded by parseDA).
         * Hash/fragment/LDM routing is deferred to lookup_start which
         * will call computeHash + getNodes using the key. */
        jam();
        DEB_CTE(("(%u) lookup_build: CTE scan-mode root node %u, "
                 "consuming m_start_signal (SCAN_FRAGREQ)",
                 instance(), treeNodePtr.p->m_node_no));
        ctx.m_start_signal = NULL;
        treeNodePtr.p->m_bits |= TreeNode::T_ONE_SHOT;
      } else {
        Signal *signal = ctx.m_start_signal;
        const LqhKeyReq *src = (const LqhKeyReq *)signal->getDataPtr();
#ifdef NOT_YET
        Uint32 instanceNo =
            blockToInstance(signal->header.theReceiversBlockNumber);
        treeNodePtr.p->m_send.m_ref =
            numberToRef(DBLQH, instanceNo, getOwnNodeId());
#else
        treeNodePtr.p->m_send.m_ref =
            numberToRef(get_query_block_no(getOwnNodeId()),
                        getInstance(src->tableSchemaVersion & 0xFFFF,
                                    src->fragmentData & 0xFFFF),
                        getOwnNodeId());
#endif

        Uint32 hashValue = src->hashValue;
        Uint32 fragId = src->fragmentData;
        Uint32 attrLen = src->attrLen;  // fragdist-key is in here

        /**
         * assertions
         */
#ifdef VM_TRACE
        Uint32 requestInfo = src->requestInfo;
        ndbassert(LqhKeyReq::getAttrLen(attrLen) == 0);           // Only long
        ndbassert(LqhKeyReq::getScanTakeOverFlag(attrLen) == 0);  // Not supported
        ndbassert(LqhKeyReq::getReorgFlag(attrLen) ==
                  ScanFragReq::REORG_ALL);  // Not supported
        ndbassert(LqhKeyReq::getOperation(requestInfo) == ZREAD);
        ndbassert(LqhKeyReq::getKeyLen(requestInfo) == 0);      // Only long
        ndbassert(LqhKeyReq::getMarkerFlag(requestInfo) == 0);  // Only read
        ndbassert(LqhKeyReq::getSeqNoReplica(requestInfo) == 0);
        ndbassert(LqhKeyReq::getLastReplicaNo(requestInfo) == 0);
        ndbassert(LqhKeyReq::getApplicationAddressFlag(requestInfo) != 0);
        ndbassert(LqhKeyReq::getSameClientAndTcFlag(requestInfo) == 0);
#endif

#ifdef TODO
        /**
         * Handle various lock-modes
         */
        static Uint8 getDirtyFlag(const UintR &requestInfo);
        static Uint8 getSimpleFlag(const UintR &requestInfo);
#endif

#ifdef VM_TRACE
        Uint32 dst_requestInfo = dst->requestInfo;
        ndbassert(LqhKeyReq::getInterpretedFlag(requestInfo) ==
                  LqhKeyReq::getInterpretedFlag(dst_requestInfo));
        ndbassert(LqhKeyReq::getNoDiskFlag(requestInfo) ==
                  LqhKeyReq::getNoDiskFlag(dst_requestInfo));
#endif

        dst->hashValue = hashValue;
        dst->fragmentData = fragId;
        dst->attrLen = attrLen;  // fragdist is in here
        ctx.m_start_signal = NULL;  // Consumed by main query root

        treeNodePtr.p->m_bits |= TreeNode::T_ONE_SHOT;
      }  // !isScan (LqhKeyReq path)
    }
    return 0;
  } while (0);

  return err;
}

void Dbspj::lookup_start(Signal *signal, Ptr<Request> requestPtr,
                         Ptr<TreeNode> treeNodePtr) {
  if (requestPtr.p->isScan() && treeNodePtr.p->m_parentPtrI == RNIL) {
    jam();
    /* CTE query with lookup main root (arrived via SCAN_FRAGREQ).
     * Only rootFragId 0 fires the lookup — all other fragments
     * complete immediately, same pattern as cte_lookup_start. */
    if (requestPtr.p->m_rootFragId != 0) {
      jam();
      DEB_CTE(("(%u) lookup_start: skip non-zero rootFragId=%u node=%u",
               instance(), requestPtr.p->m_rootFragId,
               treeNodePtr.p->m_node_no));
      treeNodePtr.p->m_state = TreeNode::TN_INACTIVE;
      requestPtr.p->m_completed_tree_nodes.set(treeNodePtr.p->m_node_no);
      return;
    }

    /* Compute hash and fragment routing from the constant key
     * (already in m_keyInfoPtrI from parseDA during build).
     * Same approach as lookup_parent_row lines 8222-8402. */
    const Uint32 tableId = treeNodePtr.p->m_tableOrIndexId;
    BuildKeyReq tmp;
    Uint32 err = computeHash(signal, tmp, tableId,
                             treeNodePtr.p->m_send.m_keyInfoPtrI);
    if (likely(err == 0)) {
      err = getNodes(signal, tmp, tableId);
    }
    if (unlikely(err != 0)) {
      jam();
      /* The key comes from the API (P-18). Nothing was sent: complete
       * the node, and the caller's checkBatchComplete() sends the REF. */
      treeNodePtr.p->m_state = TreeNode::TN_INACTIVE;
      requestPtr.p->m_completed_tree_nodes.set(treeNodePtr.p->m_node_no);
      abort(signal, requestPtr, err);
      return;
    }

    /* Activate the root node for the main query. */
    treeNodePtr.p->m_state = TreeNode::TN_ACTIVE;
    INC_CNT_ACTIVE(requestPtr.p, "lookup_start_cte", treeNodePtr.p->m_node_no);
    requestPtr.p->m_active_tree_nodes.set(treeNodePtr.p->m_node_no);
    requestPtr.p->m_completed_tree_nodes.clear(treeNodePtr.p->m_node_no);

    treeNodePtr.p->m_send.m_ref = tmp.receiverRef;
    treeNodePtr.p->m_send.m_correlation = 0;
    LqhKeyReq *dst =
        (LqhKeyReq *)treeNodePtr.p->m_lookup_data.m_lqhKeyReq;
    dst->hashValue = tmp.hashInfo[0];
    dst->fragmentData = tmp.fragId;
    Uint32 attrLen = 0;
    LqhKeyReq::setDistributionKey(attrLen, tmp.fragDistKey);
    dst->attrLen = attrLen;

    DEB_CTE(("(%u) lookup_start: CTE root node=%u tableId=%u "
             "fragId=%u ref=0x%x hash=0x%x",
             instance(), treeNodePtr.p->m_node_no, tableId,
             tmp.fragId, tmp.receiverRef, tmp.hashInfo[0]));
  }
  lookup_send(signal, requestPtr, treeNodePtr);
}

void Dbspj::lookup_send(Signal *signal, Ptr<Request> requestPtr,
                        Ptr<TreeNode> treeNodePtr) {
  jam();
  if (!ERROR_INSERTED(17521))  // Avoid emulated rnd errors
  {
    // ::checkTableError() should be handled before we reach this far
    ndbassert(checkTableError(treeNodePtr) == 0);
  }
#ifdef SPJ_TRACE_TIME
  traceSend(requestPtr, treeNodePtr);
#endif

  /**
   * Count number of expected reply signals:
   *  CONF or REF reply:
   *  - Expected by every non-leaf TreeNodes
   *  - For a scan request evel leaf TreeNodes get a CONF/REF reply.
   *
   *  TRANSID_AI reply:
   *  - Expected for all TreeNodes having T_EXPECT_TRANSID_AI
   */
  Uint32 cnt = 0;

  if (requestPtr.p->isScan() || !treeNodePtr.p->isLeaf())  // CONF/REF
    cnt++;

  if (treeNodePtr.p->m_bits & TreeNode::T_EXPECT_TRANSID_AI)  // TRANSID_AI
    cnt++;

  LqhKeyReq *req = reinterpret_cast<LqhKeyReq *>(signal->getDataPtrSend());

  memcpy(req, treeNodePtr.p->m_lookup_data.m_lqhKeyReq,
         sizeof(treeNodePtr.p->m_lookup_data.m_lqhKeyReq));
  Uint32 var_index = 0;
  if (requestPtr.p->m_user_id != RNIL) {
    jam();
    LqhKeyReq::setUserIdFlag(req->requestInfo, 1);
    req->variableData[0] = requestPtr.p->m_user_id;
    var_index++;
  }
  if (!treeNodePtr.p->isLeaf() || requestPtr.p->isScan()) {
    // Non-LEAF want reply to SPJ instead of ApiClient.
    LqhKeyReq::setNormalProtocolFlag(req->requestInfo, 1);
    req->variableData[var_index] = reference();
    req->variableData[var_index + 1] = treeNodePtr.i;
  } else {
    jam();
    /**
     * Fake that TC sent this request,
     *   so that it can route a maybe TCKEYREF
     */
    req->tcBlockref = requestPtr.p->m_senderRef;
  }

  req->variableData[var_index + 2] = treeNodePtr.p->m_send.m_correlation;
  req->variableData[var_index + 3] = requestPtr.p->m_rootResultData;


  SectionHandle handle(this);

  Uint32 ref = treeNodePtr.p->m_send.m_ref;
  Uint32 keyInfoPtrI = treeNodePtr.p->m_send.m_keyInfoPtrI;
  Uint32 attrInfoPtrI = treeNodePtr.p->m_send.m_attrInfoPtrI;

  Uint32 agg_extra = 0;
  if ((treeNodePtr.p->m_bits & TreeNode::T_CTE_SCAN) &&
      !(treeNodePtr.p->m_bits & TreeNode::T_CTE_INDIRECT_FEED)) {
    jam();
    DEB_CTE(("(%u) Send LQHKEYREQ from node: %u for T_CTE_SCAN",
      instance(), treeNodePtr.p->m_node_no));
    /**
     * CTE materialization lookup: route rows through the CTE's
     * JoinAgg engine using the CTE-specific aggStateKey.
     * Check T_CTE_SCAN before T_AGGREGATE_LEAF since CTE subtree
     * leaf nodes have both flags set.  A T_CTE_INDIRECT_FEED lookup
     * (the root or an intermediate of a body with an aggregate leaf)
     * returns its row to drive its children, as scanFrag_send() does
     * for such a scan (E-8b).
     */
    ndbassert(LqhKeyReq::getSameClientAndTcFlag(req->requestInfo) == 0);
    ndbassert(LqhKeyReq::getReturnedReadLenAIFlag(req->requestInfo) == 0);
    ndbassert(LqhKeyReq::getRowidFlag(req->requestInfo) == 0);
    ndbassert(LqhKeyReq::getGCIFlag(req->requestInfo) == 0);

    Uint32 nodeId = refToNode(ref);
    LqhKeyReq::setJoinAggFlag(req->attrLen, 1);
    /**
     * An outer-joined aggregate leaf of a CTE body, as a main-query leaf
     * below: for a key without a row, or a row the pushed filter
     * rejects, DBLQH feeds a NULL-extended row to the CTE's aggregation
     * and answers LQHKEYCONF (handleOuterJoinAggKeyNotFound).  Without
     * the flag DBLQH answered LQHKEYREF, DBSPJ makes no NULL row for a
     * lookup leaf, and the parent row was lost from the CTE: a body
     * "t LEFT JOIN d ON d.pk = t.x" counted only the rows d matched
     * (RONDB-1124, testCteNdbApiOuterJoin Tests 23, 25, 28).  The scans
     * of a body set their flag in scanFrag_send (S-6b).  Only a leaf with
     * a parent: a root has no parent row to NULL-extend.
     */
    if ((treeNodePtr.p->m_bits & TreeNode::T_AGGREGATE_LEAF) &&
        !(treeNodePtr.p->m_bits & TreeNode::T_INNER_JOIN) &&
        treeNodePtr.p->m_parentPtrI != RNIL) {
      jam();
      LqhKeyReq::setOuterJoinAggFlag(req->attrLen, 1);
    }
    const Uint32 cteId = treeNodePtr.p->m_cteId;
    agg_extra = 1;
    if (likely(requestPtr.p->m_joinAggQueryTag <= 0xFFFF)) {
      jam();
      /* RONDB-1120 P3: the identity word REPLACES the wire key —
       * DBLQH resolves the CTE state by (transid, queryTag, cteId)
       * with the raw base key (leaf 0), parking until the local
       * SETUP processes. */
      LqhKeyReq::setJoinAggIdentityFlag(req->attrLen, 1);
      req->variableData[var_index + 4] =
          JoinAggregationState::packIdentWord(
              requestPtr.p->m_joinAggQueryTag, cteId, 0);
    } else {
      jam();
      /* Legacy keyed form (no queryTag — unreachable from same-version
       * DBTC; kept for robustness). */
      const Uint32 max_nodes = MAX_NDB_NODES;
      Uint32 cteIdx = RNIL;
      for (Uint32 i = 0; i < requestPtr.p->m_numCtes; i++) {
        if (requestPtr.p->m_cteContexts[i].m_cteId == cteId) {
          cteIdx = i;
          break;
        }
      }
      ndbrequire(cteIdx != RNIL);
      ndbrequire(requestPtr.p->m_cteAggStateKeys != nullptr);
      req->variableData[var_index + 4] =
          requestPtr.p->m_cteAggStateKeys[cteIdx * max_nodes + nodeId];
    }
  } else if (treeNodePtr.p->m_bits & TreeNode::T_AGGREGATE_LEAF) {
    jam();
    DEB_CTE(("(%u) Send LQHKEYREQ from node: %u for T_AGGREGATE_LEAF",
      instance(), treeNodePtr.p->m_node_no));
    /**
     * Main query aggregate leaf.  The single JoinAgg word (identity
     * word, or raw aggStateKey in the legacy keyed form) is placed at
     * var_index + 4, which assumes DBLQH's nextPos walk over
     * variableData arrives here after:
     *   ApplicationAddressFlag=1 (2 words) + CorrFactorFlag=1 (2 words).
     */
    ndbassert(LqhKeyReq::getSameClientAndTcFlag(req->requestInfo) == 0);
    ndbassert(LqhKeyReq::getReturnedReadLenAIFlag(req->requestInfo) == 0);
    ndbassert(LqhKeyReq::getRowidFlag(req->requestInfo) == 0);
    ndbassert(LqhKeyReq::getGCIFlag(req->requestInfo) == 0);

    Uint32 nodeId = refToNode(ref);
    ndbrequire(requestPtr.p->m_aggNodes.get(nodeId));
    LqhKeyReq::setJoinAggFlag(req->attrLen, 1);
    if (!(treeNodePtr.p->m_bits & TreeNode::T_INNER_JOIN)) {
      jam();
      LqhKeyReq::setOuterJoinAggFlag(req->attrLen, 1);
    }
    Uint32 leafIdx = treeNodePtr.p->m_agg_leaf_index;
    agg_extra = 1;
    if (likely(requestPtr.p->m_joinAggQueryTag <= 0xFFFF)) {
      jam();
      /* RONDB-1120 P3: identity word replaces the wire key — main
       * aggregation, leafIdx re-encoded by DBLQH after resolution. */
      LqhKeyReq::setJoinAggIdentityFlag(req->attrLen, 1);
      req->variableData[var_index + 4] =
          JoinAggregationState::packIdentWord(
              requestPtr.p->m_joinAggQueryTag, RNIL, leafIdx);
    } else {
      jam();
      /* Legacy keyed form. */
      Uint32 baseKey = requestPtr.p->m_aggStateKeys[nodeId];
      Uint32 encodedKey = (baseKey == RNIL)
          ? RNIL
          : JoinAggregationState::encodeAggStateKey(baseKey, leafIdx);
      req->variableData[var_index + 4] = encodedKey;
      DEB_STAR_AGG(("(%u)DBPSJ STAR_AGG lookup_send: node=%u leafIdx=%u "
                    "baseKey=%u encodedKey=0x%08x nodeId=%u",
                    instance(),
                    treeNodePtr.p->m_node_no,
                    leafIdx,
                    baseKey,
                    encodedKey,
                    nodeId));
    }
  }

  Uint32 err = 0;

  do {
    if (treeNodePtr.p->m_bits & TreeNode::T_ONE_SHOT) {
      jam();
      /**
       * Pass sections to send
       */
      treeNodePtr.p->m_send.m_attrInfoPtrI = RNIL;
      treeNodePtr.p->m_send.m_keyInfoPtrI = RNIL;
      DEB_CTE(("(%u) Send LQHKEYREQ from node: %u for T_ONE_SHOT",
      instance(), treeNodePtr.p->m_node_no));
    } else {
      if ((treeNodePtr.p->m_bits & TreeNode::T_KEYINFO_CONSTRUCTED) == 0) {
        jam();
        DEB_CTE(("(%u) Send LQHKEYREQ from node: %u for !T_KEYINFO_CONSTRUCTED",
          instance(), treeNodePtr.p->m_node_no));
        Uint32 tmp = RNIL;
        if (!dupSection(tmp, keyInfoPtrI)) {
          jam();
          ndbassert(tmp == RNIL);  // Guard for memleak
          err = DbspjErr::OutOfSectionMemory;
          break;
        }

        keyInfoPtrI = tmp;
      } else {
        jam();
        treeNodePtr.p->m_send.m_keyInfoPtrI = RNIL;
        DEB_CTE(("(%u) Send LQHKEYREQ from node: %u for T_KEYINFO_CONSTRUCTED",
          instance(), treeNodePtr.p->m_node_no));
      }

      if ((treeNodePtr.p->m_bits & TreeNode::T_ATTRINFO_CONSTRUCTED) == 0) {
        jam();
        Uint32 tmp = RNIL;
        DEB_CTE(("(%u) Send LQHKEYREQ from node: %u for !T_ATTRINFO_CONSTRUCTED",
          instance(), treeNodePtr.p->m_node_no));

        /**
         * Test execution terminated due to 'OutOfSectionMemory' which
         * may happen for different treeNodes in the request:
         * - 17070: Fail on any lookup_send()
         * - 17071: Fail on lookup_send() if 'isLeaf'
         * - 17072: Fail on lookup_send() if treeNode not root
         */
        if (ERROR_INSERTED(17070) ||
            (ERROR_INSERTED(17071) && treeNodePtr.p->isLeaf()) ||
            (ERROR_INSERTED(17072) && treeNodePtr.p->m_parentPtrI != RNIL)) {
          jam();
          CLEAR_ERROR_INSERT_VALUE;
          g_eventLogger->info(
              "Injecting OutOfSectionMemory error at line %d file %s", __LINE__,
              __FILE__);
          releaseSection(keyInfoPtrI);
          err = DbspjErr::OutOfSectionMemory;
          break;
        }

        if (!dupSection(tmp, attrInfoPtrI)) {
          jam();
          ndbassert(tmp == RNIL);  // Guard for memleak
          releaseSection(keyInfoPtrI);
          err = DbspjErr::OutOfSectionMemory;
          break;
        }

        attrInfoPtrI = tmp;
      } else {
        jam();
        treeNodePtr.p->m_send.m_attrInfoPtrI = RNIL;
        DEB_CTE(("(%u) Send LQHKEYREQ from node: %u for T_ATTRINFO_CONSTRUCTED",
          instance(), treeNodePtr.p->m_node_no));
      }
    }

    getSection(handle.m_ptr[0], keyInfoPtrI);
    getSection(handle.m_ptr[1], attrInfoPtrI);
    handle.m_cnt = 2;

    /**
     * Inject error to test LQHKEYREF handling:
     * Tampering with tableSchemaVersion such that LQH will
     * return LQHKEYREF('1227: Invalid schema version')
     * May happen for different treeNodes in the request:
     * - 17030: Fail on any lookup_send()
     * - 17031: Fail on lookup_send() if 'isLeaf'
     * - 17032: Fail on lookup_send() if treeNode not root
     */
    if (ERROR_INSERTED(17030) ||
        (ERROR_INSERTED(17031) && treeNodePtr.p->isLeaf()) ||
        (ERROR_INSERTED(17032) && treeNodePtr.p->m_parentPtrI != RNIL)) {
      jam();
      CLEAR_ERROR_INSERT_VALUE;
      req->tableSchemaVersion += (1 << 16);  // Provoke 'Invalid schema version'
    }

#if defined DEBUG_LQHKEYREQ
    g_eventLogger->info("LQHKEYREQ to %x", ref);
    printLQHKEYREQ(stdout, signal->getDataPtrSend(),
                   NDB_ARRAY_SIZE(treeNodePtr.p->m_lookup_data.m_lqhKeyReqm_lqhKeyReqm_lqhKeyReqm_lqhKeyReqm_lqhKeyReqm_lqhKeyReqm_lqhKeyReqm_lqhKeyReq),
                   DBLQH);
    printf("KEYINFO: ");
    print(handle.m_ptr[0], stdout);
    printf("ATTRINFO: ");
    print(handle.m_ptr[1], stdout);
#endif

    Uint32 Tnode = refToNode(ref);
    if (Tnode == getOwnNodeId()) {
      c_Counters.incr_counter(CI_LOCAL_READS_SENT, 1);
    } else {
      ndbrequire(!ERROR_INSERTED(17014));

      c_Counters.incr_counter(CI_REMOTE_READS_SENT, 1);
    }

    /**
     * Test correct abort handling if datanode not (yet)
     * connected to requesting API node.
     */
    if (ERROR_INSERTED(17530) &&
        !getNodeInfo(getResultRef(requestPtr)).m_connected) {
      jam();
      releaseSections(handle);
      err = DbspjErr::OutOfSectionMemory;  // Fake an error likely seen here
      break;
    }

    /**
     * Test execution terminated due to 'NodeFailure' which
     * may happen for different treeNodes in the request:
     * - 17020: Fail on any lookup_send()
     * - 17021: Fail on lookup_send() if 'isLeaf'
     * - 17022: Fail on lookup_send() if treeNode not root
     */
    if (ERROR_INSERTED(17020) ||
        (ERROR_INSERTED(17021) && treeNodePtr.p->isLeaf()) ||
        (ERROR_INSERTED(17022) && treeNodePtr.p->m_parentPtrI != RNIL)) {
      jam();
      CLEAR_ERROR_INSERT_VALUE;
      releaseSections(handle);
      err = DbspjErr::NodeFailure;
      break;
    }

    if (unlikely(!c_alive_nodes.get(Tnode))) {
      jam();
      releaseSections(handle);
      err = DbspjErr::NodeFailure;
      break;
    } else if (cnt > 0) {
      // Register signal 'cnt' required before completion
      jam();
      ndbassert(Tnode < MAX_NDB_NODES);
      requestPtr.p->m_completed_tree_nodes.clear(treeNodePtr.p->m_node_no);
      requestPtr.p->m_outstanding += cnt;
      requestPtr.p->m_lookup_node_data[Tnode] += cnt;
      // number wrapped
      ndbrequire(requestPtr.p->m_lookup_node_data[Tnode] != 0);
    }
    Uint32 blockNo = refToMain(ref);
    if (blockNo == V_QUERY) {
      Uint32 instance_no = refToInstance(ref);
      if (LqhKeyReq::getNoDiskFlag(req->requestInfo))
      {
        if (Tnode == getOwnNodeId())
        {
          ref = get_lqhkeyreq_ref(&c_tc->m_distribution_handle, instance_no);
        }
      } else {
        /**
         * We need to put back DBLQH as receiving block number as query
         * thread for the moment cannot handle disk data requests.
         */
        ref = numberToRef(DBLQH, instance_no, Tnode);
      }
    }
    DEB_CTE(("(%u) Sending LQHKEYREQ from node: %u",
      instance(), treeNodePtr.p->m_node_no));

    sendSignal(ref, GSN_LQHKEYREQ, signal,
               NDB_ARRAY_SIZE(treeNodePtr.p->m_lookup_data.m_lqhKeyReq) +
                   var_index + agg_extra,
               JBB,
               &handle);

    treeNodePtr.p->m_lookup_data.m_outstanding += cnt;
    if (requestPtr.p->isLookup() && treeNodePtr.p->isLeaf()) {
      jam();
      /**
       * Send TCKEYCONF with DirtyReadBit + Tnode,
       *   so that API can discover if Tnode died while waiting for result
       */
      lookup_sendLeafCONF(signal, requestPtr, treeNodePtr, Tnode);
    }
    return;
  } while (0);

  ndbrequire(err);
  jam();
  abort(signal, requestPtr, err);
}  // Dbspj::lookup_send

void Dbspj::lookup_countSignal(Signal *signal, Ptr<Request> requestPtr,
                               Ptr<TreeNode> treeNodePtr, Uint32 cnt) {
  const Uint32 Tnode = refToNode(signal->getSendersBlockRef());

  ndbassert(requestPtr.p->m_lookup_node_data[Tnode] >= cnt);
  requestPtr.p->m_lookup_node_data[Tnode] -= cnt;

  ndbassert(requestPtr.p->m_outstanding >= cnt);
  requestPtr.p->m_outstanding -= cnt;

  ndbassert(treeNodePtr.p->m_lookup_data.m_outstanding >= cnt);
  treeNodePtr.p->m_lookup_data.m_outstanding -= cnt;

  if (treeNodePtr.p->m_lookup_data.m_outstanding == 0) {
    jam();
    // We have received all rows for this treeNode in this batch.
    requestPtr.p->m_completed_tree_nodes.set(treeNodePtr.p->m_node_no);
    /* CTE scan-mode root lookup: lookup_start set TN_ACTIVE and
     * incremented m_cnt_active. Decrement now that the node is done,
     * so sendConf sees is_complete=true and doesn't trigger
     * SCAN_NEXTREQ (which lookup has no handler for).
     * Normal lookups have m_state == TN_BUILDING, not TN_ACTIVE. */
    if (treeNodePtr.p->m_state == TreeNode::TN_ACTIVE) {
      jam();
      treeNodePtr.p->m_state = TreeNode::TN_INACTIVE;
      ndbrequire(requestPtr.p->m_cnt_active > 0);
      DEC_CNT_ACTIVE(requestPtr.p, "lookup_countSignal",
                     treeNodePtr.p->m_node_no);
    }
  }

  maybeResumeCongestedNodes(signal, requestPtr, treeNodePtr);
}

/**
 * Shared congestion-resume helper.  Called after any CONF/REF handler
 * has decremented m_outstanding — if congestion control suspended any
 * tree nodes and m_outstanding has now dropped to MildlyCongestedLimit
 * or below, resume one suspended node's deferred operations.  Tries
 * the caller's scan ancestor first for cache-friendliness; otherwise
 * scans the tree for any suspended node.
 *
 * The three call sites (lookup_countSignal, execCTE_LOOKUP_CONF,
 * execCTE_LOOKUP_REF) all share identical recovery logic — without
 * this helper, every CONF/REF path that decrements m_outstanding
 * would need its own copy, and CTE_LOOKUP handlers originally lacked
 * it, causing prepareNextBatch to fire with m_suspended_tree_nodes
 * still set at moderate volumes (HighlyCongestedLimit = 256).
 */
void Dbspj::maybeResumeCongestedNodes(Signal *signal,
                                       Ptr<Request> requestPtr,
                                       Ptr<TreeNode> treeNodePtr) {
  if (likely(requestPtr.p->m_suspended_tree_nodes.isclear() ||
             requestPtr.p->m_outstanding > mildlyCongestedLimit())) {
    return;
  }
  Ptr<TreeNode> scanAncestorPtr;
  ndbrequire(m_treenode_pool.getPtr(scanAncestorPtr,
                                    treeNodePtr.p->m_scanAncestorPtrI));
  if (likely(requestPtr.p->m_suspended_tree_nodes.get(
          scanAncestorPtr.p->m_node_no))) {
    jam();
    resumeCongestedNode(signal, requestPtr, scanAncestorPtr);
    return;
  }
  Local_TreeNode_list list(m_treenode_pool, requestPtr.p->m_nodes);
  Ptr<TreeNode> suspendedTreeNodePtr;
  list.first(suspendedTreeNodePtr);
  while (true) {
    ndbassert(!suspendedTreeNodePtr.isNull());
    if (requestPtr.p->m_suspended_tree_nodes.get(
            suspendedTreeNodePtr.p->m_node_no)) {
      jam();
      resumeCongestedNode(signal, requestPtr, suspendedTreeNodePtr);
      return;
    }
    list.next(suspendedTreeNodePtr);
  }
}

void Dbspj::lookup_execLQHKEYREF(Signal *signal, Ptr<Request> requestPtr,
                                 Ptr<TreeNode> treeNodePtr) {
  jam();
  const LqhKeyRef *rep = (LqhKeyRef *)signal->getDataPtr();
  const Uint32 errCode = rep->errorCode;

  c_Counters.incr_counter(CI_READS_NOT_FOUND, 1);

  DEBUG("lookup_execLQHKEYREF, errorCode:" << errCode);

  if (treeNodePtr.p->m_bits & TreeNode::T_EXPECT_TRANSID_AI) {
    // Count(==2) the REF and the non-arriving TRANSID_AI
    lookup_countSignal(signal, requestPtr, treeNodePtr, 2);
  } else {
    // Count(==1) only awaiting CONF/REF
    lookup_countSignal(signal, requestPtr, treeNodePtr, 1);
  }

  /**
   * If Request is still actively running: API need to
   * be informed about error.
   * Error code may either indicate a 'hard error' which should
   * terminate the query execution, or a 'soft error' which
   * should be signaled NDBAPI, and execution continued.
   */
  if (likely((requestPtr.p->m_state & Request::RS_ABORTING) == 0)) {
    switch (errCode) {
      case 626:  // 'Soft error' : Row not found
      case 899:  // 'Soft error' : Interpreter_exit_nok

        jam();
        /**
         * Only Lookup-request need to send TCKEYREF...
         */
        if (requestPtr.p->isLookup()) {
          jam();
          lookup_stop_branch(signal, requestPtr, treeNodePtr, errCode);
        }
        break;

      default:  // 'Hard error' : abort query
        jam();
        abort(signal, requestPtr, errCode);
        return;
    }
  }

  if (requestPtr.p->m_completed_tree_nodes.get(treeNodePtr.p->m_node_no)) {
    jam();
    // Inject null rows for unmatched parents of aggregate ancestor nodes
    if (treeNodePtr.p->isLookup()) {
      Uint32 err2 = handleAggAncestorComplete(
          signal, requestPtr, treeNodePtr);
      if (unlikely(err2 != 0)) {
        abort(signal, requestPtr, err2);
        return;
      }
    }
    // We have received all rows for this treeNode in this batch.
    handleTreeNodeComplete(signal, requestPtr, treeNodePtr);
  }
}

/**
 * lookup_stop_branch() will send required signals to the API
 * to inform that the query branch starting with 'treeNodePtr'
 * will not be executed due to 'errCode'.
 *
 * NOTE: 'errCode' is expected to be a 'soft error', like
 *       'row not found', and is *not* intended to abort
 *       entire query.
 */
void Dbspj::lookup_stop_branch(Signal *signal, Ptr<Request> requestPtr,
                               Ptr<TreeNode> treeNodePtr, Uint32 errCode) {
  ndbassert(requestPtr.p->isLookup());
  DEBUG("::lookup_stop_branch"
        << ", node: " << treeNodePtr.p->m_node_no);

  /**
   * If this is a "leaf" node, either on its own, or
   * indirectly through an unique index lookup:
   * Ordinary operation would have emitted extra TCKEYCONF
   * required for nodefail handling.
   * (In case of nodefails during final leaf REQs).
   * As API can't, or at least does not try to, tell whether
   * leaf operation is REFed by SPJ or LQH, we still have to
   * send this extra CONF as required by protocol.
   */
  if (treeNodePtr.p->isLeaf()) {
    jam();
    DEBUG("  Leaf-lookup: sending extra 'CONF' for nodefail handling");
    lookup_sendLeafCONF(signal, requestPtr, treeNodePtr, getOwnNodeId());
  }

  else if (treeNodePtr.p->m_bits & TreeNode::T_UNIQUE_INDEX_LOOKUP) {
    /**
     * UNIQUE_INDEX lookups are represented with an additional
     * child which does the lookup from UQ-index into the table
     * itself. Has to check this child for being 'leaf'.
     */
    LocalArenaPool<DataBufferSegment<14>> pool(requestPtr.p->m_arena,
                                               m_dependency_map_pool);
    Local_dependency_map list(pool, treeNodePtr.p->m_child_nodes);
    Dependency_map::ConstDataBufferIterator it;
    ndbrequire(list.first(it));
    ndbrequire(list.getSize() == 1);  // should only be 1 child
    Ptr<TreeNode> childPtr;
    ndbrequire(m_treenode_pool.getPtr(childPtr, *it.data));
    if (childPtr.p->isLeaf()) {
      jam();
      DEBUG(
          "  UNUQUE_INDEX-Leaf-lookup: sending extra 'CONF' "
          "for nodefail handling");
      lookup_sendLeafCONF(signal, requestPtr, childPtr, getOwnNodeId());
    }
  }

  /**
   * Then produce the REF(errCode) which terminates this
   * tree branch.
   */
  const Uint32 resultRef = treeNodePtr.p->m_lookup_data.m_api_resultRef;
  const Uint32 resultData = treeNodePtr.p->m_lookup_data.m_api_resultData;
  TcKeyRef *ref = (TcKeyRef *)signal->getDataPtr();
  ref->connectPtr = resultData;
  ref->transId[0] = requestPtr.p->m_transId[0];
  ref->transId[1] = requestPtr.p->m_transId[1];
  ref->errorCode = errCode;
  ref->errorData = 0;

  DEBUG("  send TCKEYREF");
  sendTCKEYREF(signal, resultRef, requestPtr.p->m_senderRef);
}

/**
 * Lookup leafs in lookup requests will not receive CONF/REF
 * back to SPJ when LQH request has completed. Instead we
 * will cleanup() the request when the last leafnode KEYREQ
 * has been sent. If any of the REQuested datanodes fails
 * after this, SPJ will not detect this and be able to
 * send appropriate signals to the API to awake it from the
 * 'wait' state.
 * To get around this, we instead send an extra CONF
 * to the API which inform it about which 'node' it should
 * expect a result from. API can then discover if this
 * 'node' died while waiting for results.
 */
void Dbspj::lookup_sendLeafCONF(Signal *signal, Ptr<Request> requestPtr,
                                Ptr<TreeNode> treeNodePtr, Uint32 node) {
  ndbassert(treeNodePtr.p->isLeaf());

  const Uint32 resultRef = treeNodePtr.p->m_lookup_data.m_api_resultRef;
  const Uint32 resultData = treeNodePtr.p->m_lookup_data.m_api_resultData;
  TcKeyConf *const conf = (TcKeyConf *)signal->getDataPtr();
  conf->apiConnectPtr = RNIL;
  conf->confInfo = 0;
  conf->gci_hi = 0;
  TcKeyConf::setNoOfOperations(conf->confInfo, 1);
  conf->transId1 = requestPtr.p->m_transId[0];
  conf->transId2 = requestPtr.p->m_transId[1];
  conf->operations[0].apiOperationPtr = resultData;
  conf->operations[0].attrInfoLen = TcKeyConf::DirtyReadBit | node;
  const Uint32 sigLen = TcKeyConf::StaticLength + TcKeyConf::OperationLength;
  sendTCKEYCONF(signal, sigLen, resultRef, requestPtr.p->m_senderRef);
}

void Dbspj::lookup_execLQHKEYCONF(Signal *signal, Ptr<Request> requestPtr,
                                  Ptr<TreeNode> treeNodePtr) {
  ndbrequire(!(requestPtr.p->isLookup() && treeNodePtr.p->isLeaf()));

  if (treeNodePtr.p->m_bits & TreeNode::T_AGGREGATE_LEAF) {
    /**
     * JoinAgg leaf: lookup results go to the aggregation engine, not the API.
     * Only evicted groups are sent to the API (LQHKEYCONF::readLen counts
     * them, set by handleJoinAggRow). They go to the API's aggregate
     * receiver, and DBLQH includes them in the numResultRows of its
     * JOIN_AGG_COMPLETE_CONF (m_rows_sent), so they are not rows of this
     * batch, as for a scan leaf. Counting them in m_rows reported the
     * batch to DBTC in the middle of the fragment: error 1270 with CTEs,
     * a hang without (S-15).
     */
    jam();
  } else if (treeNodePtr.p->m_bits & TreeNode::T_USER_PROJECTION) {
    jam();
    requestPtr.p->m_rows++;
  }

  // Count awaiting CONF. If non-leaf, there will also be a TRANSID_AI
  lookup_countSignal(signal, requestPtr, treeNodePtr, 1);

  if (requestPtr.p->m_completed_tree_nodes.get(treeNodePtr.p->m_node_no)) {
    jam();
    // Inject null rows for unmatched parents of aggregate ancestor nodes
    if (treeNodePtr.p->isLookup()) {
      Uint32 err = handleAggAncestorComplete(
          signal, requestPtr, treeNodePtr);
      if (unlikely(err != 0)) {
        abort(signal, requestPtr, err);
        return;
      }
    }
    // We have received all rows for this treeNode in this batch.
    handleTreeNodeComplete(signal, requestPtr, treeNodePtr);
  }
}

void Dbspj::lookup_parent_row(Signal *signal, Ptr<Request> requestPtr,
                              Ptr<TreeNode> treeNodePtr, const RowPtr &rowRef) {
  jam();
  DEBUG("::lookup_parent_row"
        << ", node: " << treeNodePtr.p->m_node_no);

  /**
   * Here we need to...
   *   1) construct a key
   *   2) compute hash     (normally TC)
   *   3) get node for row (normally TC)
   */
  Uint32 err = 0;
  const Uint32 tableId = treeNodePtr.p->m_tableOrIndexId;
  const Uint32 corrVal = rowRef.m_src_correlation;

  do {
    err = checkTableError(treeNodePtr);
    if (unlikely(err != 0)) {
      jam();
      break;
    }

    /**
     * Test execution terminated due to 'OutOfQueryMemory' which
     * may happen multiple places below:
     * - 17040: Fail on any lookup_parent_row()
     * - 17041: Fail on lookup_parent_row() if 'isLeaf'
     * - 17042: Fail on lookup_parent_row() if treeNode not root
     * - 17043: Fail after last outstanding signal received.
     */
    if (ERROR_INSERTED(17040) ||
        (ERROR_INSERTED(17041) && treeNodePtr.p->isLeaf()) ||
        (ERROR_INSERTED(17042) && treeNodePtr.p->m_parentPtrI != RNIL) ||
        (ERROR_INSERTED(17043) && requestPtr.p->m_outstanding == 0)) {
      jam();
      CLEAR_ERROR_INSERT_VALUE;
      err = DbspjErr::OutOfQueryMemory;
      break;
    }

    Uint32 ptrI = RNIL;
    if (treeNodePtr.p->m_bits & TreeNode::T_KEYINFO_CONSTRUCTED) {
      jam();
      DEBUG("parent_row w/ T_KEYINFO_CONSTRUCTED");
      /**
       * Get key-pattern
       */
      LocalArenaPool<DataBufferSegment<14>> pool(requestPtr.p->m_arena,
                                                 m_dependency_map_pool);
      Local_pattern_store pattern(pool, treeNodePtr.p->m_keyPattern);

      bool keyIsNull;
      err = expand(ptrI, pattern, rowRef, keyIsNull);
      if (unlikely(err != 0)) {
        jam();
        releaseSection(ptrI);
        break;
      }

      if (keyIsNull) {
        /**
         * When the key contains NULL values, an EQ-match is impossible!
         * Entire lookup request can therefore be eliminate as it is known
         * to be REFused with errorCode = 626 (Row not found).
         *
         * Scan requests can simply ignore these child LQHKEYREQs
         * as REFs are not needed by the API protocol.
         *
         * Lookup requests has to send the same KEYREFs as would have
         * been produced by LQH.
         */
        jam();
        DEBUG("Key contain NULL values: Ignore impossible KEYREQ");
        releaseSection(ptrI);
        ptrI = RNIL;

        /**
         * Outer join aggregation: NULL key means no child match, but
         * we still need to feed a null-extended row to the aggregation
         * engine. Build linked_attr_data and send JOIN_AGG_NULL_ROW_REQ.
         */
        if ((treeNodePtr.p->m_bits & TreeNode::T_AGGREGATE_LEAF) &&
            !(treeNodePtr.p->m_bits & TreeNode::T_INNER_JOIN)) {
          jam();
          err = sendJoinAggNullRow(signal, requestPtr, treeNodePtr, rowRef);
          if (unlikely(err != 0)) break;
          return;
        }

        /**
         * Chained outer join: intermediate outer join ancestor has no match.
         * Don't inject null row inline - completion-time match tracking
         * (handleAggAncestorComplete) handles both NULL key and
         * KEYREF(626) cases uniformly by iterating unmatched parent rows.
         * The match bit for this parent will NOT be set (no TRANSID_AI
         * arrives since no LQHKEYREQ was sent), so completion handler
         * will detect it as unmatched.
         */

        /* Send KEYREF(errCode=626) as required by lookup request protocol */
        if (requestPtr.p->isLookup()) {
          jam();
          lookup_stop_branch(signal, requestPtr, treeNodePtr, 626);
        }

        /**
         * This possibly completed this treeNode, handle it.
         */
        if (requestPtr.p->m_completed_tree_nodes.get(
                treeNodePtr.p->m_node_no)) {
          jam();
          // Inject null rows for unmatched parents of aggregate ancestors
          if (treeNodePtr.p->isLookup()) {
            Uint32 err2 = handleAggAncestorComplete(
                signal, requestPtr, treeNodePtr);
            if (unlikely(err2 != 0)) {
              abort(signal, requestPtr, err2);
              return;
            }
          }
          handleTreeNodeComplete(signal, requestPtr, treeNodePtr);
        }

        return;  // Bailout, KEYREQ would have returned KEYREF(626) anyway
      }          // keyIsNull

      ndbassert(ptrI != RNIL);
      treeNodePtr.p->m_send.m_keyInfoPtrI = ptrI;
    }  // T_KEYINFO_CONSTRUCTED

    BuildKeyReq tmp;
    err =
        computeHash(signal, tmp, tableId, treeNodePtr.p->m_send.m_keyInfoPtrI);
    if (unlikely(err != 0)) break;

    err = getNodes(signal, tmp, tableId);
    if (unlikely(err != 0)) break;

    Uint32 attrInfoPtrI = treeNodePtr.p->m_send.m_attrInfoPtrI;
    if (treeNodePtr.p->m_bits & TreeNode::T_ATTRINFO_CONSTRUCTED) {
      jam();
      /**
       * T_ATTRINFO_CONSTRUCTED — runtime expansion of linked parent data.
       *
       * When a child operation has NI_ATTR_LINKED set in the QueryTree,
       * the base attrInfo (built at setup time in OPTIONAL PART 3) contains
       * a 5-word interpreter header and possibly an ExitOK instruction, but
       * the linked parent data is only available at runtime when the parent
       * row arrives.
       *
       * This block duplicates the base attrInfo, appends a paramLen
       * placeholder word, then expands the m_attrParamPattern (built from
       * P_ATTRINFO entries in the QueryTree) using the parent row values.
       * The P_ATTRINFO pattern copies AttributeHeader + data for each
       * linked attribute from the parent's linked-attr list.
       *
       * After expansion, paramLen = new_size - org_size, which includes the
       * paramLen word itself plus all expanded attribute data.  This value
       * is written back into the section at position org_size AND into
       * sectionptrs[4] (the subRoutineLen field of the 5-word interpreter
       * header).
       *
       * The resulting attrInfo layout sent in LQHKEYREQ to DBLQH:
       *
       *   cinBuffer[0] = initReadLen      (0 for join-agg-only operations)
       *   cinBuffer[1] = interpretLen     (1 for ExitOK)
       *   cinBuffer[2] = finalUpdateLen   (0)
       *   cinBuffer[3] = finalReadLen     (0)
       *   cinBuffer[4] = subRoutineLen    (= paramLen = 1 + expand_words)
       *   cinBuffer[5] = ExitOK instruction
       *   --- subroutine section starts here ---
       *   cinBuffer[6] = paramLen value   (redundant copy)
       *   cinBuffer[7] = AttributeHeader(attrId, dataSize) for linked col
       *   cinBuffer[8..] = column data (padded to word boundary)
       *
       * DBTUP's interpreter extracts the subroutine section starting at
       * cinBuffer[5 + initReadLen + interpretLen + finalUpdateLen + finalReadLen]
       * = cinBuffer[6].  Since cinBuffer[6] is the paramLen word (not actual
       * linked data), DBTUP must skip it: linked_data = sub_start + 1,
       * linked_len = RsubLen - 1.  The AggInterpreter then scans linked_data
       * for AttributeHeaders matching LINKED_COL_FLAG column references.
       */
      DEBUG("parent_row w/ T_ATTRINFO_CONSTRUCTED");
      Uint32 tmp = RNIL;

      /**
       * Test execution terminated due to 'OutOfSectionMemory' which
       * may happen for different treeNodes in the request:
       * - 17080: Fail on lookup_parent_row
       * - 17081: Fail on lookup_parent_row: if 'isLeaf'
       * - 17082: Fail on lookup_parent_row: if treeNode not root
       */
      if (ERROR_INSERTED(17080) ||
          (ERROR_INSERTED(17081) && treeNodePtr.p->isLeaf()) ||
          (ERROR_INSERTED(17082) && treeNodePtr.p->m_parentPtrI != RNIL)) {
        jam();
        CLEAR_ERROR_INSERT_VALUE;
        g_eventLogger->info(
            "Injecting OutOfSectionMemory error at line %d file %s", __LINE__,
            __FILE__);
        err = DbspjErr::OutOfSectionMemory;
        break;
      }

      if (!dupSection(tmp, attrInfoPtrI)) {
        jam();
        ndbassert(tmp == RNIL);  // Guard for memleak
        err = DbspjErr::OutOfSectionMemory;
        break;
      }

      Uint32 org_size;
      {
        SegmentedSectionPtr ptr;
        getSection(ptr, tmp);
        org_size = ptr.sz;
      }
      Uint32 paramLen = 0;  // Set paramLen after it has been expand'ed
      if (unlikely(!appendToSection(tmp, &paramLen, 1))) {
        jam();
        releaseSection(tmp);
        err = DbspjErr::OutOfSectionMemory;
        break;
      }
      bool hasNull;
      LocalArenaPool<DataBufferSegment<14>> pool(requestPtr.p->m_arena,
                                                 m_dependency_map_pool);
      Local_pattern_store pattern(pool, treeNodePtr.p->m_attrParamPattern);
      err = expand(tmp, pattern, rowRef, hasNull,
                   true /* addTableMeta for linked attr params */);
      if (unlikely(err != 0)) {
        jam();
        releaseSection(tmp);
        break;
      }

      /**
       * Set size of this parameter. Note that parameter 'hasNull' is OK.
       */
      SegmentedSectionPtr ptr;
      getSection(ptr, tmp);
      Uint32 new_size = ptr.sz;
      paramLen = new_size - org_size;
      writeToSection(tmp, org_size, &paramLen, 1);

#ifdef DEBUG_JOIN_AGG_TRACE
      DEB_JOIN_AGG(("((%u)DBSPJ T_ATTRINFO_CONSTRUCTED expand: org_size=%u "
                     "new_size=%u paramLen=%u (linked data = %u words)",
                     instance(),
                     org_size,
                     new_size,
                     paramLen,
                     paramLen > 1 ? paramLen - 1 : 0));
      /* Dump the expanded attrInfo to see 5-word header + interp + linked */
      {
        Uint32 dump_buf[64];
        Uint32 dump_len = (new_size < 64) ? new_size : 64;
        SectionReader rdr(tmp, getSectionSegmentPool());
        for (Uint32 di = 0; di < dump_len; di++) {
          ndbrequire(rdr.getWord(&dump_buf[di]));
        }
        if (dump_len >= 5) {
          DEB_JOIN_AGG(("(%u)DBSPJ  cinBuffer: initRead=%u interp=%u"
                         " finalUpd=%u finalRead=%u subLen=%u",
                         instance(),
                         dump_buf[0],
                         dump_buf[1],
                         dump_buf[2],
                         dump_buf[3],
                         dump_buf[4]));
        }
        dumpWordsToLog(instance(), "  expanded attrInfo", dump_buf, dump_len);
      }
#endif

      Uint32 *sectionptrs = ptr.p->theData;
      sectionptrs[4] = paramLen;

      // Set new constructed attrInfo, containing the constructed parameter
      treeNodePtr.p->m_send.m_attrInfoPtrI = tmp;
    }

    /**
     * Now send...
     */

    /**
     * TODO merge better with lookup_start (refactor)
     */
    {
      /* We set the upper half word of m_correlation to the tuple ID
       * of the parent, such that the API can match this tuple with its
       * parent.
       * Then we re-use the tuple ID of the parent as the
       * tuple ID for this tuple also. Since the tuple ID
       * is unique within this batch and SPJ block for the parent operation,
       * it must also be unique for this operation.
       * This ensures that lookup operations with no user projection will
       * work, since such operations will have the same tuple ID as their
       * parents. The API will then be able to match a tuple with its
       * grandparent, even if it gets no tuple for the parent operation.*/
      treeNodePtr.p->m_send.m_correlation =
          (corrVal << 16) + (corrVal & 0xffff);

      treeNodePtr.p->m_send.m_ref = tmp.receiverRef;
      LqhKeyReq *dst = (LqhKeyReq *)treeNodePtr.p->m_lookup_data.m_lqhKeyReq;
      dst->hashValue = tmp.hashInfo[0];
      dst->fragmentData = tmp.fragId;
      Uint32 attrLen = 0;
      LqhKeyReq::setDistributionKey(attrLen, tmp.fragDistKey);
      dst->attrLen = attrLen;
      lookup_send(signal, requestPtr, treeNodePtr);

      if (treeNodePtr.p->m_bits & TreeNode::T_ATTRINFO_CONSTRUCTED) {
        jam();
        // restore
        treeNodePtr.p->m_send.m_attrInfoPtrI = attrInfoPtrI;
      }
    }
    return;
  } while (0);

  // If we fail it will always be a 'hard error' -> abort
  ndbrequire(err);
  jam();
  abort(signal, requestPtr, err);
}

void Dbspj::lookup_abort(Signal *signal, Ptr<Request> requestPtr,
                         Ptr<TreeNode> treeNodePtr) {
  jam();
}

/**
 * sendJoinAggNullRow
 *
 * Called when keyIsNull for an outer-join aggregation leaf.
 * Expands the attrParamPattern to get linked parent data, then sends
 * JOIN_AGG_NULL_ROW_REQ to one of the DBLQH/DBQLQH instances on the local node.
 */
/**
 * propagateNullToAggLeaf()
 *
 * Called when an intermediate outer join node (MatchAll, T_AGGREGATE_ANCESTOR)
 * has no match (NULL key). Walks down the tree toward the aggregate leaf.
 * If any intermediate node has T_INNER_JOIN (MatchNonNull), the null row is
 * blocked and we return without injecting. Otherwise, call sendJoinAggNullRow()
 * on the aggregate leaf with the original parent row and an adjusted level
 * count so the P_PARENT pattern entries resolve correctly despite starting
 * from a higher-level ancestor.
 *
 * @param treeNodePtr  The unmatched intermediate node (T_AGGREGATE_ANCESTOR)
 * @param rowRef       The parent row that triggered this node (from scan root)
 * @return 0 on success, error code on failure
 */
Uint32 Dbspj::propagateNullToAggLeaf(Signal *signal,
                                      Ptr<Request> requestPtr,
                                      Ptr<TreeNode> treeNodePtr,
                                      const RowPtr &rowRef) {
  jam();
  DEB_MATCH(("(%u)DBSPJ propagateNullToAggLeaf: from node=%u corr=0x%x",
             instance(),
             treeNodePtr.p->m_node_no,
             rowRef.m_src_correlation));

  /**
   * Walk from this node down toward the aggregate leaf via m_child_nodes.
   * At each level, find the child that has T_AGGREGATE_ANCESTOR or
   * T_AGGREGATE_LEAF. If an INNER JOIN is encountered, null propagation
   * is blocked. Once the leaf is found, compute parentLevelAdjust as the
   * distance from the leaf's parent to the scan ancestor. This value is
   * constant regardless of which intermediate node is unmatched.
   *
   * The P_PARENT levels in the leaf's attrParamPattern encode the hop
   * count from the leaf's parent to the linked value's source node.
   * In normal flow, expand() receives a rowRef from the leaf's parent.
   * For null propagation, rowRef comes from some ancestor, so
   * parentLevelAdjust = (distance from leaf's parent to rowRef source)
   * compensates exactly. We walk to rowRef.m_src_node_ptrI (not the
   * leaf's m_scanAncestorPtrI) to handle scan-scan trees where the
   * leaf's scan ancestor differs from the rowRef's source.
   */
  Ptr<TreeNode> current = treeNodePtr;

  /**
   * Build nullNodes bitmask: set bit for the unmatched node and all
   * intermediate nodes between it and the leaf. These nodes have no
   * buffered rows, so linked projections referencing their columns
   * should produce NULL values.
   */
  Uint64 nullNodes = 0;
  ndbassert(treeNodePtr.p->m_node_no < 64);
  nullNodes |= (1ULL << treeNodePtr.p->m_node_no);

  for (;;) {
    LocalArenaPool<DataBufferSegment<14>> pool(requestPtr.p->m_arena,
                                               m_dependency_map_pool);
    Local_dependency_map children(pool, current.p->m_child_nodes);
    Dependency_map::ConstDataBufferIterator it;
    bool found = false;

    for (children.first(it); !it.isNull(); children.next(it)) {
      Ptr<TreeNode> childPtr;
      ndbrequire(m_treenode_pool.getPtr(childPtr, *it.data));

      if (childPtr.p->m_bits & TreeNode::T_AGGREGATE_LEAF) {
        jam();

        /**
         * For scan leaves: defer null row injection until the leaf's own
         * scan has completed. Sending JOIN_AGG_NULL_ROW_REQ to a scan
         * node before its SCAN_FRAGCONFs have arrived would corrupt the
         * scan completion tracking (m_completed_tree_nodes) and trigger
         * assert failures. The leaf's scanFrag_complete will re-run
         * handleAggAncestorComplete for deferred ancestors.
         */
        if (childPtr.p->isScan()) {
          jam();
          ScanFragData &sfData = childPtr.p->m_scanFrag_data;
          jamDataDebug(sfData.m_frags_complete);
          jamDataDebug(sfData.m_fragCount);
          if (sfData.m_frags_complete < sfData.m_fragCount) {
            jam();
            DEB_MATCH(("(%u)DBSPJ propagateNullToAggLeaf: scan leaf node=%u "
                       "not yet complete (frags %u/%u), deferring",
                       instance(),
                       childPtr.p->m_node_no,
                       sfData.m_frags_complete,
                       sfData.m_fragCount));
            return 0;  // Defer — leaf scan completion will handle this
          }
        }

        /**
         * Reached the leaf. Compute parentLevelAdjust by walking from
         * current (the leaf's parent) up to the rowRef's source node.
         */
        Uint32 levelAdjust = 0;
        Ptr<TreeNode> walkPtr = current;
        while (walkPtr.i != rowRef.m_src_node_ptrI) {
          jam();
          levelAdjust++;
          ndbrequire(walkPtr.p->m_parentPtrI != RNIL);
          ndbrequire(m_treenode_pool.getPtr(walkPtr,
                                             walkPtr.p->m_parentPtrI));
        }
        DEB_MATCH(("(%u)DBSPJ propagateNullToAggLeaf: reached leaf node=%u "
                   "levelAdjust=%u nullNodes=0x%llx",
                   instance(),
                   childPtr.p->m_node_no, levelAdjust,
                   (unsigned long long)nullNodes));
        return sendJoinAggNullRow(signal, requestPtr, childPtr,
                                  rowRef, levelAdjust, nullNodes);
      }

      if (childPtr.p->m_bits & TreeNode::T_AGGREGATE_ANCESTOR) {
        jam();
        if (childPtr.p->m_bits & TreeNode::T_INNER_JOIN) {
          jam();
          DEB_MATCH(("(%u)DBSPJ propagateNullToAggLeaf: blocked by INNER JOIN "
                     "at node=%u",
                     instance(), childPtr.p->m_node_no));
          return 0;
        }
        current = childPtr;
        ndbassert(current.p->m_node_no < 64);
        nullNodes |= (1ULL << current.p->m_node_no);
        found = true;
        break;
      }
    }
    ndbrequire(found);
  }
}

/**
 * mergeAggMatchBitmask
 *
 * OR the per-fragment matched bitmask (from SCAN_FRAGCONF section) into
 * the combined bitmask on the tree node. Allocates the combined bitmask
 * on first call.
 *
 * @return 0 on success, DbspjErr::OutOfQueryMemory on allocation failure
 */
Uint32 Dbspj::mergeAggMatchBitmask(Ptr<TreeNode> treeNodePtr,
                                    ScanFragData &data,
                                    SegmentedSectionPtr &secPtr) {
  jam();
  Uint32 words = secPtr.sz;
  /* Max 4096 concurrent scans since 12 bits for correlation id */
  Uint32 buf[512];
  ndbrequire(words <= 512);
  copy(buf, secPtr);

  /**
   * 17536 (ERROR_codes.txt) fires at the last outstanding fragment of the
   * batch: in the first batch of a join-aggregation query, with one
   * fragment in flight, that is where the allocation happens.
   */
  if (ERROR_INSERTED(17536) && data.m_frags_outstanding == 0) {
    jam();
    errorInsertFired(treeNodePtr, "OutOfQueryMemory merging the bitmask");
    return DbspjErr::OutOfQueryMemory;
  }

  if (treeNodePtr.p->m_agg_match_bitmask == nullptr) {
    /* Allocate once with max capacity, reused across batches.
     * No memset needed — first fragment per batch does memcpy. */
    Uint32 max_words = (MaxCorrelationId + 31) / 32;
    treeNodePtr.p->m_agg_match_bitmask =
        (Uint32 *)lc_ndbd_pool_malloc(max_words * sizeof(Uint32),
                                      RG_QUERY_MEMORY,
                                      getThreadId(), false);
    if (unlikely(treeNodePtr.p->m_agg_match_bitmask == nullptr)) {
      jam();
      return DbspjErr::OutOfQueryMemory;
    }
  }
  if (treeNodePtr.p->m_agg_num_ranges == 0) {
    /* First fragment for this batch: copy bitmask */
    Uint32 bitmask_words = (data.m_agg_range_cnt + 31) / 32;
    Uint32 copy_words = (words < bitmask_words) ? words : bitmask_words;
    memcpy(treeNodePtr.p->m_agg_match_bitmask, buf,
           copy_words * sizeof(Uint32));
    treeNodePtr.p->m_agg_num_ranges = data.m_agg_range_cnt;
  } else {
    /* Subsequent fragments: OR merge */
    Uint32 bitmask_words = (treeNodePtr.p->m_agg_num_ranges + 31) / 32;
    Uint32 or_words = (words < bitmask_words) ? words : bitmask_words;
    for (Uint32 i = 0; i < or_words; i++) {
      treeNodePtr.p->m_agg_match_bitmask[i] |= buf[i];
    }
  }
  DEB_MATCH(("(%u)DBSPJ mergeAggMatchBitmask: reqPtrI: %u, words=%u"
             ",num_ranges=%u frags_complete=%u/%u,"
             " recmask: 0x%x, agg_bitmask[0x%x]",
             instance(),
             treeNodePtr.p->m_requestPtrI,
             words,
             treeNodePtr.p->m_agg_num_ranges,
             data.m_frags_complete,
             data.m_fragCount,
             buf[0],
             treeNodePtr.p->m_agg_match_bitmask[0]));
  return 0;
}

/**
 * handleAggLeafScanComplete()
 *
 * Called when an outer join aggregation leaf scan is fully complete
 * (all fragments done). Uses the combined per-fragment match bitmask
 * (OR'd from SCAN_FRAGCONF sections) to determine which parent rows
 * had no child match and inject null rows for them. Then re-runs
 * handleAggAncestorComplete for any deferred intermediate ancestors.
 *
 * @return 0 on success, error code on failure
 */
Uint32 Dbspj::handleAggLeafScanComplete(Signal *signal,
                                         Ptr<Request> requestPtr,
                                         Ptr<TreeNode> treeNodePtr) {
  jam();

  Ptr<TreeNode> scanAncestorPtr;
  ndbrequire(m_treenode_pool.getPtr(scanAncestorPtr,
                                    treeNodePtr.p->m_scanAncestorPtrI));
  Uint32 bitmask_words =
      (treeNodePtr.p->m_agg_num_ranges + 31) / 32;

  /**
   * Determine which node's buffered rows to iterate.
   * If the leaf's parent is an intermediate lookup (not the scan ancestor),
   * the match bitmask range_no corresponds to parent lookup rows, not
   * scan ancestor rows.  Iterate the parent's buffered rows instead.
   */
  Ptr<TreeNode> iterateNodePtr;
  if (treeNodePtr.p->m_parentPtrI == scanAncestorPtr.i) {
    iterateNodePtr = scanAncestorPtr;
  } else {
    ndbrequire(m_treenode_pool.getPtr(iterateNodePtr,
                                      treeNodePtr.p->m_parentPtrI));
  }
  DEB_MATCH(("(%u)DBSPJ: match complete: num_ranges=%u bitmask_words=%u "
             "iterateNode=%u (scanAnc=%u parent=%u)",
             instance(), treeNodePtr.p->m_agg_num_ranges, bitmask_words,
             iterateNodePtr.p->m_node_no, scanAncestorPtr.p->m_node_no,
             iterateNodePtr.p->m_node_no));

  ScanFragData &data = treeNodePtr.p->m_scanFrag_data;
  const Uint32 num_ranges = treeNodePtr.p->m_agg_num_ranges;

  // Fast path: if all ranges matched, no NULL injection needed.
  Uint32 null_rows_sent = 0;
  /**
   * The unmatched rows go to DBLQH in batches, up to
   * JoinAggNullRowReq::MaxBatchRows per JOIN_AGG_NULL_ROW_REQ
   * (null_row_batch_plan.md). The last batch is sent after the walk.
   */
  NullRowBatch batch;
  if (treeNodePtr.p->m_agg_match_bitmask != nullptr && num_ranges > 0) {
    bool all_matched = true;
    Uint32 full_words = num_ranges / 32;
    Uint32 tail_bits = num_ranges % 32;
    for (Uint32 i = 0; i < full_words; i++) {
      if (treeNodePtr.p->m_agg_match_bitmask[i] != 0xFFFFFFFF) {
        all_matched = false;
        break;
      }
    }
    if (all_matched && tail_bits > 0) {
      Uint32 tail_mask = (1u << tail_bits) - 1;
      if ((treeNodePtr.p->m_agg_match_bitmask[full_words] & tail_mask)
          != tail_mask) {
        all_matched = false;
      }
    }
    if (all_matched) {
      jam();
      DEB_MATCH(("(%u)DBSPJ: all %u ranges matched, skip NULL injection",
                 instance(), num_ranges));
      goto skip_null_row_injection;
    }
  }


  if (data.m_agg_range_corrs != nullptr &&
      iterateNodePtr.p->m_rows.m_type == RowCollection::COLLECTION_MAP) {
    /**
     * Parent rows stored in COLLECTION_MAP iterate in hash order, not
     * insertion order.  Use m_agg_range_corrs[] (recorded in range_no
     * order during scanFrag_parent_row) to look up parent rows by
     * correlation matching.
     */
    {
      // Build a corr→row_ptr lookup by iterating the map once.
      // Scoped block to limit the stack-allocated array lifetime.
      struct CorrRow { Uint32 corr; const Uint32 *row_ptr; };
      CorrRow corr_rows[MaxCorrelationId];
      Uint32 n_corr_rows = 0;
      RowIterator map_iter;
      for (first(iterateNodePtr.p->m_rows, map_iter);
           !map_iter.isNull(); next(map_iter)) {
        ndbrequire(n_corr_rows < MaxCorrelationId);
        RowPtr tmp;
        tmp.m_src_node_ptrI = iterateNodePtr.i;
        setupRowPtr(iterateNodePtr, tmp, map_iter.m_base.m_row_ptr);
        getCorrelationData(tmp.m_row_data,
                           tmp.m_row_data.m_header->m_len - 1,
                           tmp.m_src_correlation);
        corr_rows[n_corr_rows].corr = tmp.m_src_correlation;
        corr_rows[n_corr_rows].row_ptr = map_iter.m_base.m_row_ptr;
        n_corr_rows++;
      }

      for (Uint32 range_no = 0; range_no < num_ranges; range_no++) {
        Uint32 target_corr = data.m_agg_range_corrs[range_no];
        Uint32 word = range_no / 32;
        Uint32 bit = 1u << (range_no % 32);
        bool matched = (treeNodePtr.p->m_agg_match_bitmask != nullptr &&
                        word < bitmask_words &&
                        (treeNodePtr.p->m_agg_match_bitmask[word] & bit));
        DEB_MATCH(("(%u)DBSPJ: range_no=%u matched=%u corr=0x%x"
                   " (via corrs[])",
                   instance(), range_no, (Uint32)matched, target_corr));
        if (!matched) {
          jam();
          for (Uint32 ci = 0; ci < n_corr_rows; ci++) {
            if (corr_rows[ci].corr == target_corr) {
              RowPtr parentRow;
              parentRow.m_src_node_ptrI = iterateNodePtr.i;
              setupRowPtr(iterateNodePtr, parentRow,
                          corr_rows[ci].row_ptr);
              parentRow.m_src_correlation = target_corr;
              null_rows_sent++;
              Uint32 err = appendJoinAggNullRow(signal, requestPtr,
                                                treeNodePtr, parentRow,
                                                batch);
              if (unlikely(err != 0)) {
                jam();
                releaseJoinAggNullRows(batch);
                return err;
              }
              break;
            }
          }
        }
      }
    } // end scoped block for CorrRow stack array
  } else {
    /**
     * Parent rows in COLLECTION_LIST — iterate in insertion order.
     * range_no matches iteration position directly.
     */
    Uint32 range_no = 0;
    RowIterator iter;
    for (first(iterateNodePtr.p->m_rows, iter);
         !iter.isNull(); next(iter)) {
      RowPtr parentRow;
      parentRow.m_src_node_ptrI = iterateNodePtr.i;
      setupRowPtr(iterateNodePtr, parentRow, iter.m_base.m_row_ptr);
      getCorrelationData(parentRow.m_row_data,
                         parentRow.m_row_data.m_header->m_len - 1,
                         parentRow.m_src_correlation);

      Uint32 word = range_no / 32;
      Uint32 bit = 1u << (range_no % 32);
      bool matched = (treeNodePtr.p->m_agg_match_bitmask != nullptr &&
                      word < bitmask_words &&
                      (treeNodePtr.p->m_agg_match_bitmask[word] & bit));
      DEB_MATCH(("(%u)DBSPJ: range_no=%u matched=%u corr=0x%x",
                 instance(), range_no, (Uint32)matched,
                 parentRow.m_src_correlation));
      if (!matched) {
        jam();
        null_rows_sent++;
        Uint32 err = appendJoinAggNullRow(signal, requestPtr,
                                          treeNodePtr, parentRow, batch);
        if (unlikely(err != 0)) {
          jam();
          releaseJoinAggNullRows(batch);
          return err;
        }
      }
      range_no++;
    }
  }
  {
    const Uint32 err =
        flushJoinAggNullRows(signal, requestPtr, treeNodePtr, batch);
    if (unlikely(err != 0)) {
      jam();
      return err;
    }
  }
  DEB_MATCH(("(%u)DBSPJ: total ranges=%u null_rows_sent=%u signals=%u",
             instance(), num_ranges, null_rows_sent, batch.m_signals));

skip_null_row_injection:
  // Reset for next batch. Both bitmask and range_corrs are kept allocated
  // for reuse across batch cycles — freed when TreeNode is released.
  // Setting m_agg_num_ranges = 0 signals mergeAggMatchBitmask to memcpy
  // (not OR) on the first fragment of the next batch.
  treeNodePtr.p->m_agg_num_ranges = 0;

  /**
   * Handle deferred null rows from intermediate outer join ancestors.
   * When an intermediate ancestor completed before this scan leaf,
   * propagateNullToAggLeaf deferred the null row injection (returned
   * 0 because this leaf's scan wasn't done yet). Now that the scan
   * is complete, re-run handleAggAncestorComplete for those ancestors
   * so their unmatched parent rows get null rows injected into the
   * aggregation engine.
   */
  Ptr<TreeNode> walkPtr;
  Uint32 ptrI = treeNodePtr.p->m_parentPtrI;
  while (ptrI != RNIL) {
    jam();
    ndbrequire(m_treenode_pool.getPtr(walkPtr, ptrI));
    if ((walkPtr.p->m_bits & TreeNode::T_AGGREGATE_ANCESTOR) &&
        !(walkPtr.p->m_bits & TreeNode::T_INNER_JOIN) &&
        walkPtr.p->m_scanAncestorPtrI != RNIL &&
        requestPtr.p->m_completed_tree_nodes.get(
            walkPtr.p->m_node_no)) {
      jam();
      Uint32 err = handleAggAncestorComplete(
          signal, requestPtr, walkPtr);
      if (unlikely(err != 0)) {
        return err;
      }
    }
    ptrI = walkPtr.p->m_parentPtrI;
  }

  return 0;
}

/**
 * handleAggScanBatchComplete()
 *
 * E-3: the scan 'treeNodePtr', ancestor of outer-joined lookup aggregate
 * ancestors, has completed a batch but not all its fragments.  Its
 * buffered rows are released before the next root batch, so sweep them
 * now for the lookup descendants that have completed the batch
 * (handleAggAncestorComplete defers the others until they complete).
 * Call it after handleTreeNodeComplete, which may start lookups held
 * back until this batch was complete, for a T_AGGREGATE_ANCESTOR scan.
 *
 * @return 0 on success, error code on failure
 */
Uint32 Dbspj::handleAggScanBatchComplete(Signal *signal,
                                          Ptr<Request> requestPtr,
                                          Ptr<TreeNode> treeNodePtr) {
  ndbassert(treeNodePtr.p->isScan() &&
            (treeNodePtr.p->m_bits & TreeNode::T_AGGREGATE_ANCESTOR));
  if ((requestPtr.p->m_state & Request::RS_ABORTING) != 0) {
    jam();
    return 0;
  }
  if (treeNodePtr.p->m_info == &g_CteScanOpInfo) {
    /**
     * RONDB-1124: a CTE scan has its batch when it has no batch
     * outstanding (handleAggAncestorComplete).  It has no
     * handleScanAggAncestorComplete, so this is its final sweep too.
     */
    if (treeNodePtr.p->m_cteScan_data.m_outstanding != 0) {
      jam();
      return 0;
    }
  } else {
    const ScanFragData &data = treeNodePtr.p->m_scanFrag_data;
    if (data.m_frags_complete == data.m_fragCount ||
        !requestPtr.p->m_completed_tree_nodes.get(treeNodePtr.p->m_node_no)) {
      jam();
      return 0;  // the final sweep is handleScanAggAncestorComplete's
    }
  }
  Local_TreeNode_list list(m_treenode_pool, requestPtr.p->m_nodes);
  Ptr<TreeNode> walkPtr;
  for (list.first(walkPtr); !walkPtr.isNull(); list.next(walkPtr)) {
    if (walkPtr.p->isLookup() &&
        (walkPtr.p->m_bits & TreeNode::T_AGGREGATE_ANCESTOR) &&
        !(walkPtr.p->m_bits & TreeNode::T_INNER_JOIN) &&
        walkPtr.p->m_scanAncestorPtrI == treeNodePtr.i &&
        requestPtr.p->m_completed_tree_nodes.get(walkPtr.p->m_node_no)) {
      jam();
      Uint32 err = handleAggAncestorComplete(signal, requestPtr, walkPtr);
      if (unlikely(err != 0)) {
        return err;
      }
    }
  }
  return 0;
}

/**
 * handleAggCteScanBatchComplete()
 *
 * RONDB-1124: the request has nothing outstanding (batchComplete), so
 * each of its CTE scans has all the rows of its batch, and every lookup
 * below them has answered for those rows.  Sweep the outer-joined
 * lookups below the CTE scans that are ancestors in an aggregation now,
 * before cleanupBatch releases the rows of the batch.  A CTE scan set
 * its completed bit only after its last batch (cte_scan_checkComplete),
 * so before it, the sweep of such a lookup ran only when the lookup
 * itself completed.  When an INNER lookup above it answered last, for
 * rows it found nothing for, its completion did not reach the sweep
 * (handleTreeNodeComplete reports only once all predecessors, the CTE
 * scan among them, are complete), and the NULL rows of the lookup's
 * misses in that batch were lost.  Since RONDB-1124 A1 the CTE scan
 * reports the end of each batch (cte_scan_finishBatch) and sweeps then
 * too (execCTE_SCAN_CONF, execTRANSID_AI); this sweep stays for the
 * lookups that answer after it.  A row whose NULL row went out is
 * marked (handleAggAncestorComplete), so the sweep, which comes again
 * once those NULL rows have answered, sends none of them twice.
 *
 * @return 0 on success, error code on failure
 */
Uint32 Dbspj::handleAggCteScanBatchComplete(Signal *signal,
                                             Ptr<Request> requestPtr) {
  ndbassert(requestPtr.p->m_outstanding == 0);
  Local_TreeNode_list list(m_treenode_pool, requestPtr.p->m_nodes);
  Ptr<TreeNode> treeNodePtr;
  for (list.first(treeNodePtr); !treeNodePtr.isNull();
       list.next(treeNodePtr)) {
    if (treeNodePtr.p->m_info != &g_CteScanOpInfo ||
        (treeNodePtr.p->m_bits & TreeNode::T_AGGREGATE_ANCESTOR) == 0) {
      continue;
    }
    jam();
    const Uint32 err =
        handleAggScanBatchComplete(signal, requestPtr, treeNodePtr);
    if (unlikely(err != 0)) {
      jam();
      return err;
    }
  }
  return 0;
}

/**
 * handleScanAggAncestorComplete()
 *
 * Called when an intermediate outer join scan ancestor is fully complete
 * (all fragments done). Injects null rows for parent rows that this scan
 * never matched, then runs deferred handleAggAncestorComplete for lookup
 * descendants that were waiting for this scan to finish.
 *
 * @return 0 on success, error code on failure
 */
Uint32 Dbspj::handleScanAggAncestorComplete(Signal *signal,
                                             Ptr<Request> requestPtr,
                                             Ptr<TreeNode> treeNodePtr,
                                             ScanFragData &data) {
  jam();
  jamDataDebug(treeNodePtr.p->m_node_no);
  Uint32 err = handleAggAncestorComplete(signal, requestPtr, treeNodePtr);
  if (unlikely(err != 0)) {
    return err;
  }

  /**
   * Now that this scan ancestor is fully complete, run deferred
   * handleAggAncestorComplete for lookup descendants that were
   * deferred because this scan wasn't done yet. Walk down
   * through child nodes looking for completed lookup ancestors.
   */
  {
    Local_TreeNode_list list(m_treenode_pool, requestPtr.p->m_nodes);
    Ptr<TreeNode> walkPtr;
    for (list.first(walkPtr); !walkPtr.isNull(); list.next(walkPtr)) {
      if (walkPtr.p->isLookup() &&
          (walkPtr.p->m_bits & TreeNode::T_AGGREGATE_ANCESTOR) &&
          !(walkPtr.p->m_bits & TreeNode::T_INNER_JOIN) &&
          walkPtr.p->m_scanAncestorPtrI == treeNodePtr.i &&
          requestPtr.p->m_completed_tree_nodes.get(
              walkPtr.p->m_node_no)) {
        jam();
        Uint32 err2 = handleAggAncestorComplete(
            signal, requestPtr, walkPtr);
        if (unlikely(err2 != 0)) {
          return err2;
        }
      }
    }
  }
  return 0;
}

/**
 * handleAggAncestorComplete()
 *
 * Called when all lookups for an intermediate outer join aggregate ancestor
 * node have completed (m_outstanding == 0). Iterates the scan ancestor's
 * buffered rows and injects null rows for any parents that were NOT matched
 * by this node's lookups (match bits set via TRANSID_AI processing).
 *
 * Handles both failure modes:
 * 1. NULL key in lookup_parent_row (no LQHKEYREQ sent, no TRANSID_AI)
 * 2. LQHKEYREF(626) from DBLQH (valid key but no row, no TRANSID_AI)
 *
 * @return 0 on success, error code on failure
 */
Uint32 Dbspj::handleAggAncestorComplete(Signal *signal,
                                               Ptr<Request> requestPtr,
                                               Ptr<TreeNode> treeNodePtr) {
  jam();

  if (!(treeNodePtr.p->m_bits & TreeNode::T_AGGREGATE_ANCESTOR) ||
      (treeNodePtr.p->m_bits & TreeNode::T_INNER_JOIN) ||
      treeNodePtr.p->m_scanAncestorPtrI == RNIL) {
    jam();
    return 0;
  }

  /* Main-query CTE_LOOKUP intermediates using the outer-chain protocol
   * are excluded from this completion-time sweep (isLookup() includes
   * them): the row-shaped
   * CTE_LOOKUP_OUTER_CHAIN protocol already resolves every parent row
   * inline — a miss emits a NULL-extended row that drives the chained
   * next op, and an anti-join match is deliberately answered with
   * REF(GROUP_NOT_FOUND) so the parent row drops.  Sweeping here would
   * re-interpret those deliberate drops as unmatched parents (no match
   * bit, since no TRANSID_AI row was sent) and NULL-inject them past
   * the INNER next op into the aggregator — the big-07a leak: the
   * final root batch's anti-dropped customers reappeared with
   * lifetime-NULL rows. */
  if (treeNodePtr.p->m_info == &g_CteLookupOpInfo &&
      treeNodePtr.p->m_cteId == RNIL) {
    jam();
    return 0;
  }

  DEB_MATCH(("(%u)DBSPJ handleAggAncestorComplete: node=%u",
             instance(), treeNodePtr.p->m_node_no));

  Ptr<TreeNode> scanAncestorPtr;
  ndbrequire(m_treenode_pool.getPtr(scanAncestorPtr,
                                    treeNodePtr.p->m_scanAncestorPtrI));

  /**
   * RONDB-1124: an outer-joined scan is swept only when it has completed
   * all its fragments for the rows of its scan ancestor, as
   * handleScanAggAncestorComplete does.  The walk of a scan leaf
   * (handleAggLeafScanComplete) comes here after each round of the leaf,
   * when this scan may have completed only its current batch: a parent
   * row whose rows come in a later batch has no match bit yet, and got a
   * NULL-extended row as well as its rows, so COUNT(*) was too high
   * (customer LEFT JOIN orders LEFT JOIN lineitem;
   * testJoinAggScanBelowLookup L1, L2).  The parent rows stay buffered
   * until this scan has completed its fragments, and its match bits
   * survive its batches (cleanupBatch).  The walk still sweeps this scan
   * when the leaf completes after it, the case it is there for.
   */
  if (treeNodePtr.p->isScan()) {
    const ScanFragData &ownData = treeNodePtr.p->m_scanFrag_data;
    if (ownData.m_frags_complete < ownData.m_fragCount) {
      jam();
      DEB_MATCH(("(%u)DBSPJ handleAggAncestorComplete: scan node=%u "
                 "deferred, frags %u/%u",
                 instance(),
                 treeNodePtr.p->m_node_no,
                 ownData.m_frags_complete,
                 ownData.m_fragCount));
      return 0;
    }
  }

  /**
   * For lookup nodes whose scan ancestor hasn't fully completed its scan,
   * defer null injection while rows of the scan ancestor's current batch
   * can still arrive, or lookups of this node are still to come for them.
   * Iterating then would inject nulls for rows whose lookup has not
   * answered yet.
   *
   * E-3: the injection used to wait until the scan ancestor had
   * completed ALL its fragments, but the buffered rows of every earlier
   * root batch are released by cleanupBatch before that, so their
   * unmatched rows never got a null row.  Once this node and all its
   * predecessors (the scan ancestor among them) have completed the
   * batch, every buffered row has had its lookup answered, so the rows
   * are swept now; handleAggScanBatchComplete sweeps when the scan
   * ancestor completes after this node.  A row that got its null row is
   * marked below, so a later sweep of the same buffered rows (another
   * sub-batch, the final sweep) does not send it again.
   */
  if (treeNodePtr.p->isLookup() && scanAncestorPtr.p->isScan()) {
    jam();
    /**
     * RONDB-1124: also once the scan ancestor has completed all its
     * fragments, this node and the nodes run before it below the scan
     * ancestor must have answered for the scan's rows first.  Without
     * this wait the sweep at the scan ancestor's completion
     * (scanFrag_aggScanComplete) ran before the lookups of its last
     * rows: a batched CTE lookup above this node sends the keys of a
     * batch only when the batch is complete, after that sweep, so this
     * node had not run for those rows, every row got a NULL row, and
     * the NULL rows read the CTE lookup's columns as NULL
     * (testCteNdbApiOuterJoin Test 16).  When those nodes complete,
     * reportAncestorsComplete runs the sweep again.  While the scan
     * ancestor still has fragments to scan, its own batch must be
     * complete too, as before.
     *
     * A CTE scan set its completed bit only after its last batch
     * (cte_scan_checkComplete); since RONDB-1124 A1 it sets it at the end
     * of each batch (cte_scan_finishBatch).  The rows of its batch have
     * all come when it has no batch outstanding; it is then left out of
     * the wait, as a fragment scan that has completed its fragments is.
     * Its data was read as m_scanFrag_data, which gave its CTE id and the
     * flags of its first part as the fragment counts: the sweep ran after
     * a batch of a scan of CTE 0 only because those were both 0
     * (testCteNdbApiOuterJoin Test 31).
     */
    bool scanDone;
    if (scanAncestorPtr.p->m_info == &g_CteScanOpInfo) {
      jam();
      scanDone = (scanAncestorPtr.p->m_cteScan_data.m_outstanding == 0);
    } else {
      jam();
      const ScanFragData &sfData = scanAncestorPtr.p->m_scanFrag_data;
      scanDone = (sfData.m_frags_complete == sfData.m_fragCount);
    }
    TreeNodeBitMask waitFor(treeNodePtr.p->m_predecessors);
    if (scanDone) {
      jam();
      waitFor.bitANDC(scanAncestorPtr.p->m_predecessors);
      waitFor.clear(scanAncestorPtr.p->m_node_no);
    }
    /**
     * A done scan ancestor leaves the wait for completed bits only, not
     * the wait for suspended nodes.  Congestion control (handleReceivedRow)
     * holds back the rows of a scan with lookup children while 256 signals
     * are outstanding: they are buffered without match bits and their
     * lookups are not sent (m_deferred).  The sweep at the scan's last
     * fragment (scanFrag_aggScanComplete), or at this node's completion
     * before the rows were resumed, gave each held-back row a NULL row,
     * and resumeCongestedNode then sent its lookups, so a row the lookup
     * matched was counted twice: COUNT(*) too high, from run to run
     * (ronsql_cte_jit.ronsql_cte_dd_joins J23, +45 of 1500).  Once all
     * rows are resumed, resumeCongestedNode reports the scan complete and
     * reportAncestorsComplete runs the sweep, or this node's last reply
     * does.
     */
    if (!(requestPtr.p->m_completed_tree_nodes.get(
              treeNodePtr.p->m_node_no) &&
          requestPtr.p->m_completed_tree_nodes.contains(waitFor) &&
          !requestPtr.p->m_suspended_tree_nodes.overlaps(
              treeNodePtr.p->m_predecessors))) {
      jam();
      DEB_MATCH(("(%u)DBSPJ handleAggAncestorComplete: node=%u deferred, "
                 "scan ancestor node=%u done=%u",
                 instance(),
                 treeNodePtr.p->m_node_no,
                 scanAncestorPtr.p->m_node_no,
                 Uint32(scanDone)));
      return 0;
    }
  }

  /**
   * For deeper intermediates (not direct children of the scan ancestor),
   * we must check that the parent node matched before injecting a null
   * row. If our parent didn't match, the parent's handler (or a
   * higher-level handler) already injected a null for this row.
   *
   * Find the nearest outer join T_AGGREGATE_ANCESTOR parent between
   * us and the scan ancestor.
   */
  Uint32 parentNodeNo = RNIL;
  /**
   * The INNER lookups between this node and that parent (or the scan
   * ancestor).  When one of them found no row for a parent row, the row
   * is not in the join: this node never ran for it, so it has no match
   * bit, but it must get no NULL row either.  A CTE lookup counts too
   * (RONDB-1124): its row sets its match bit on the scan ancestor's row
   * in handleReceivedRow, also when it comes in a batch reply, and the
   * wait above holds this sweep until the CTE lookup has answered.
   */
  TreeNodeBitMask innerLookups;
  {
    Ptr<TreeNode> walkPtr;
    Uint32 parentPtrI = treeNodePtr.p->m_parentPtrI;
    while (parentPtrI != RNIL && parentPtrI != scanAncestorPtr.i) {
      jam();
      ndbrequire(m_treenode_pool.getPtr(walkPtr, parentPtrI));
      if ((walkPtr.p->m_bits & TreeNode::T_AGGREGATE_ANCESTOR) &&
          !(walkPtr.p->m_bits & TreeNode::T_INNER_JOIN)) {
        jam();
        parentNodeNo = walkPtr.p->m_node_no;
        break;
      }
      if ((walkPtr.p->m_bits & TreeNode::T_INNER_JOIN) &&
          (walkPtr.p->m_info == &g_LookupOpInfo ||
           walkPtr.p->m_info == &g_CteLookupOpInfo)) {
        jam();
        innerLookups.set(walkPtr.p->m_node_no);
      }
      parentPtrI = walkPtr.p->m_parentPtrI;
    }
  }
  /**
   * RONDB-1124: and the INNER lookups beside this node that the execution
   * plan runs before it.  planSequentialExec runs the INNER lookups below
   * a scan first and starts the outer-joined branches from their rows, so
   * a scan-ancestor row that such a lookup found no row for never reached
   * this node either.  The walk above saw only the lookups on the path:
   * the rows an INNER lookup beside an outer-joined scan had removed got
   * a NULL-extended row of the scan all the same, so COUNT(*) was too
   * high by one for each of them (customer LEFT JOIN orders, JOIN sa_cut
   * on the customer's nation, LEFT JOIN sa_evt on the order's customer;
   * ronsql_cte_dd_star_agg sa-23).  Such a lookup's row sets its match
   * bit on the scan ancestor's row (handleReceivedRow), a real lookup's
   * since d153e6d12f3 also when it reads nothing, a CTE lookup's also in
   * a batch reply.  Only a lookup under the same scan ancestor, reached
   * from it through INNER nodes: below an outer-joined node a missing row
   * does not remove the scan-ancestor row.
   */
  {
    Local_TreeNode_list list(m_treenode_pool, requestPtr.p->m_nodes);
    Ptr<TreeNode> nodePtr;
    for (list.first(nodePtr); !nodePtr.isNull(); list.next(nodePtr)) {
      if (!treeNodePtr.p->m_predecessors.get(nodePtr.p->m_node_no) ||
          (nodePtr.p->m_info != &g_LookupOpInfo &&
           nodePtr.p->m_info != &g_CteLookupOpInfo) ||
          (nodePtr.p->m_bits & TreeNode::T_INNER_JOIN) == 0 ||
          nodePtr.p->m_scanAncestorPtrI != scanAncestorPtr.i) {
        continue;
      }
      bool innerPath = true;
      Uint32 ptrI = nodePtr.p->m_parentPtrI;
      while (ptrI != RNIL && ptrI != scanAncestorPtr.i) {
        Ptr<TreeNode> pathPtr;
        ndbrequire(m_treenode_pool.getPtr(pathPtr, ptrI));
        if ((pathPtr.p->m_bits & TreeNode::T_INNER_JOIN) == 0) {
          innerPath = false;
          break;
        }
        ptrI = pathPtr.p->m_parentPtrI;
      }
      if (innerPath && ptrI == scanAncestorPtr.i) {
        jam();
        innerLookups.set(nodePtr.p->m_node_no);
      }
    }
  }

  Uint32 null_rows_sent = 0;
  RowIterator iter;
  for (first(scanAncestorPtr.p->m_rows, iter);
       !iter.isNull(); next(iter)) {
    jam();
    RowPtr parentRow;
    parentRow.m_src_node_ptrI = scanAncestorPtr.i;
    setupRowPtr(scanAncestorPtr, parentRow, iter.m_base.m_row_ptr);
    getCorrelationData(parentRow.m_row_data,
                       parentRow.m_row_data.m_header->m_len - 1,
                       parentRow.m_src_correlation);

    DEB_MATCH(("(%u)DBSPJ handleAggAncestorComplete: node=%u "
               "checking parent corr=0x%x matched=%u",
               instance(),
               treeNodePtr.p->m_node_no,
               parentRow.m_src_correlation,
               (parentRow.m_matched != nullptr &&
                parentRow.m_matched->get(treeNodePtr.p->m_node_no)) ? 1 : 0));
    if (parentRow.m_matched == nullptr ||
        !parentRow.m_matched->get(treeNodePtr.p->m_node_no)) {
      jam();

      /**
       * If we have an outer join ancestor between us and the scan root,
       * only inject if that ancestor matched this row. If the ancestor
       * didn't match, it will handle null injection for all its
       * descendants (including us).
       */
      if (parentNodeNo != RNIL &&
          (parentRow.m_matched == nullptr ||
           !parentRow.m_matched->get(parentNodeNo))) {
        jam();
        DEB_MATCH(("(%u)DBSPJ handleAggAncestorComplete: "
                   "skip corr=0x%x, parent node=%u not matched",
                   instance(),
                   parentRow.m_src_correlation,
                   parentNodeNo));
        continue;  // Parent didn't match - skip, parent handles it
      }

      if (!innerLookups.isclear() &&
          (parentRow.m_matched == nullptr ||
           !parentRow.m_matched->contains(innerLookups))) {
        jam();
        DEB_MATCH(("(%u)DBSPJ handleAggAncestorComplete: "
                   "skip corr=0x%x, an INNER lookup above found no row",
                   instance(),
                   parentRow.m_src_correlation));
        continue;  // The row is not in the join
      }

      null_rows_sent++;
      DEB_MATCH(("(%u)DBSPJ handleAggAncestorComplete: "
                 "unmatched parent corr=0x%x -> propagate null",
                 instance(), parentRow.m_src_correlation));

      const Uint32 outstandingBefore = requestPtr.p->m_outstanding;
      Uint32 err = propagateNullToAggLeaf(signal, requestPtr,
                                           treeNodePtr, parentRow);
      if (unlikely(err != 0)) {
        jam();
        return err;
      }
      /**
       * E-3: the null row went out (propagateNullToAggLeaf can also
       * defer to a scan leaf's completion, or stop at an INNER JOIN):
       * mark the row as resolved for this node and its subtree, so that
       * neither another sweep of this node nor the sweep of a deeper
       * outer-joined node sends a null row for it again.
       */
      if (requestPtr.p->m_outstanding != outstandingBefore &&
          parentRow.m_matched != nullptr) {
        jam();
        parentRow.m_matched->bitOR(treeNodePtr.p->m_coverage);
      }
    }
  }
  DEB_MATCH(("(%u)DBSPJ handleAggAncestorComplete: "
             "null_rows_sent=%u",
             instance(), null_rows_sent));
  return 0;
}

Uint32 Dbspj::sendJoinAggNullRow(Signal *signal, Ptr<Request> requestPtr,
                                 Ptr<TreeNode> treeNodePtr,
                                 const RowPtr &rowRef,
                                 Uint32 parentLevelAdjust,
                                 Uint64 nullNodes) {
  jam();
  Uint32 linkedPtrI = RNIL;
  const Uint32 err = buildJoinAggNullRow(requestPtr, treeNodePtr, rowRef,
                                         linkedPtrI, parentLevelAdjust,
                                         nullNodes);
  if (unlikely(err != 0)) {
    jam();
    releaseSection(linkedPtrI);
    return err;
  }
  return sendJoinAggNullRowReq(signal, requestPtr, treeNodePtr, linkedPtrI,
                               0);
}

/**
 * buildJoinAggNullRow
 *
 * Append the NULL-extended row of 'rowRef' for the aggregate leaf
 * 'treeNodePtr' to the section 'sectionI' (RNIL starts a new one): the
 * leaf's attrParamPattern expanded from the parent row with table
 * metadata, and for a CTE lookup a NULL entry for each of its result
 * columns. On an error the section may hold part of the row; the caller
 * releases it.
 */
Uint32 Dbspj::buildJoinAggNullRow(Ptr<Request> requestPtr,
                                  Ptr<TreeNode> treeNodePtr,
                                  const RowPtr &rowRef,
                                  Uint32 &sectionI,
                                  Uint32 parentLevelAdjust,
                                  Uint64 nullNodes) {
  DEB_MATCH(("(%u)DBSPJ buildJoinAggNullRow: treeNode=%u corr=0x%x",
             instance(),
             treeNodePtr.p->m_node_no,
             rowRef.m_src_correlation));

  if (ERROR_INSERTED(17537)) {  // See ERROR_codes.txt
    jam();
    errorInsertFired(treeNodePtr, "OutOfSectionMemory before the NULL row");
    return DbspjErr::OutOfSectionMemory;
  }

  /* Expand attrParamPattern to get linked attribute data */
  {
    LocalArenaPool<DataBufferSegment<14>> pool(requestPtr.p->m_arena,
                                               m_dependency_map_pool);
    Local_pattern_store pattern(pool, treeNodePtr.p->m_attrParamPattern);
    bool hasNull;
    const Uint32 err = expand(sectionI, pattern, rowRef, hasNull,
                              true /* addTableMeta */, parentLevelAdjust,
                              nullNodes, treeNodePtr.p->m_parentPtrI);
    if (unlikely(err != 0)) {
      jam();
      return err;
    }
  }

  /* CTE_LOOKUP agg-feed null path: the success path's cteLookupAggFeed
   * appends the source CTE's GB-key and aggregate-result columns to the
   * linked buffer after the parent-expanded pattern.  On GROUP_NOT_FOUND
   * there is no source row, so synthesize m_numResultCols NULL
   * AttributeHeader entries here so that the downstream mainAgg's
   * LoadLinkedColumn instructions find their positions. */
  if (treeNodePtr.p->m_info == &g_CteLookupOpInfo) {
    jam();
    const Uint32 nCols = treeNodePtr.p->m_cteLookup_data.m_numResultCols;
    const Uint32 *virtTypeInfo =
        treeNodePtr.p->m_cteLookup_data.m_virtTypeInfo;
    if (unlikely(nCols > 0 && virtTypeInfo == nullptr)) {
      jam();
      return DbspjErr::InvalidTreeNodeSpecification;
    }
    for (Uint32 i = 0; i < nCols; i++) {
      Uint32 entry[3];
      entry[0] = virtTypeInfo[i * 2];
      entry[1] = virtTypeInfo[i * 2 + 1];
      AttributeHeader::init(&entry[2], i, 0);  // byteSize=0 → NULL
      if (unlikely(!appendToSection(sectionI, entry, 3))) {
        jam();
        return DbspjErr::OutOfSectionMemory;
      }
    }
  }
  return 0;
}

/**
 * sendJoinAggNullRowReq
 *
 * Send the NULL-extended rows in 'sectionI' (RNIL: an empty row) to one
 * of the DBLQH/DBQLQH instances of this node, in turn, and count the
 * reply that the request now waits for. rowCount 0 sends the one-row form
 * of JOIN_AGG_NULL_ROW_REQ, rowCount > 0 the batch form, whose section
 * holds that many [length][row] entries. The section is the signal's, or
 * released, also on an error.
 */
Uint32 Dbspj::sendJoinAggNullRowReq(Signal *signal, Ptr<Request> requestPtr,
                                    Ptr<TreeNode> treeNodePtr,
                                    Uint32 sectionI, Uint32 rowCount) {
  jam();
  Uint32 nodeId = getOwnNodeId();
  /**
   * A TreeNode inside a CTE body feeds that CTE's aggregation, as its
   * rows do (T_CTE_SCAN in lookup_send() and scanFrag_send()). Always
   * addressing the main aggregation put the NULL-extended rows of a CTE
   * body into the main query's result, or stopped the node when the main
   * query does not aggregate (S-6).
   */
  const Uint32 cteId = treeNodePtr.p->m_cteId;
  Uint32 aggStateKey = RNIL;
  if (cteId != RNIL) {
    jam();
    Uint32 cteIdx = RNIL;
    for (Uint32 i = 0; i < requestPtr.p->m_numCtes; i++) {
      if (requestPtr.p->m_cteContexts[i].m_cteId == cteId) {
        cteIdx = i;
        break;
      }
    }
    if (unlikely(cteIdx == RNIL ||
                 requestPtr.p->m_cteAggStateKeys == nullptr)) {
      jam();
      releaseSection(sectionI);
      return DbspjErr::InternalError;
    }
    // Legacy keyed form; DBLQH resolves an RNIL key by the identity word
    aggStateKey =
        requestPtr.p->m_cteAggStateKeys[cteIdx * MAX_NDB_NODES + nodeId];
  } else {
    jam();
    ndbrequire(requestPtr.p->m_aggNodes.get(nodeId));
    aggStateKey = requestPtr.p->m_aggStateKeys[nodeId];
  }
  DEB_MATCH(("(%u)DBSPJ sendJoinAggNullRowReq: treeNode=%u nodeId=%u "
             "rows=%u",
             instance(),
             treeNodePtr.p->m_node_no,
             nodeId,
             rowCount));

  /* Build and send JOIN_AGG_NULL_ROW_REQ */
  JoinAggNullRowReq *req =
      (JoinAggNullRowReq *)signal->getDataPtrSend();
  req->senderRef = reference();
  req->aggStateKey = aggStateKey;
  req->transId[0] = requestPtr.p->m_transId[0];
  req->transId[1] = requestPtr.p->m_transId[1];
  req->requestPtrI = requestPtr.i;
  req->treeNodePtrI = treeNodePtr.i;
  req->coordinatorRef = requestPtr.p->m_senderRef;
  /* RONDB-1120 P2c: identity word — the wire key above can be RNIL
   * while the SETUP round is in flight (and stays RNIL for non-CTE
   * queries, which have no P2b key carrier); DBLQH resolves the local
   * main-agg state by identity, parking until the local SETUP
   * processes. */
  /* E-7: the identity word names the aggregate leaf, so that DBLQH runs
   * the row through that leaf's program in a multi-leaf aggregation. */
  req->identWord = (requestPtr.p->m_joinAggQueryTag <= 0xFFFF)
      ? JoinAggregationState::packIdentWord(
            requestPtr.p->m_joinAggQueryTag, cteId,
            treeNodePtr.p->m_agg_leaf_index)
      : RNIL;
  Uint32 signalLength = JoinAggNullRowReq::SignalLength;
  if (rowCount > 0) {
    jam();
    req->rowCount = rowCount;
    signalLength = JoinAggNullRowReq::BatchSignalLength;
  }

  SectionHandle handle(this);
  if (sectionI != RNIL) {
    jam();
    handle.m_ptr[0].i = sectionI;
    SegmentedSectionPtr ptr;
    getSection(ptr, sectionI);
    handle.m_ptr[0].p = ptr.p;
    handle.m_ptr[0].sz = ptr.sz;
    handle.m_cnt = 1;
  } else {
    jam();
    handle.m_cnt = 0;
  }

  m_round_robin_instance++;
  if (m_round_robin_instance > globalData.ndbMtLqhWorkers) {
    m_round_robin_instance = 1;
  }
  Uint32 ref = get_lqhkeyreq_ref(&c_tc->m_distribution_handle,
                                 m_round_robin_instance);
  sendSignal(ref, GSN_JOIN_AGG_NULL_ROW_REQ, signal, signalLength, JBB,
             &handle);

  /* Track outstanding: one CONF expected */
  requestPtr.p->m_outstanding++;
  requestPtr.p->m_lookup_node_data[nodeId]++;
  requestPtr.p->m_completed_tree_nodes.clear(treeNodePtr.p->m_node_no);
  if (treeNodePtr.p->isLookup()) {
    treeNodePtr.p->m_lookup_data.m_outstanding++;
  } else {
    jamDebug();
    ScanFragData &data = treeNodePtr.p->m_scanFrag_data;
    data.m_null_row_outstanding++;
    jamDataDebug(data.m_null_row_outstanding);
    data.m_statNullRows += (rowCount > 0) ? rowCount : 1;
    data.m_statNullRowSignals++;
  }

  return 0;
}

/**
 * appendJoinAggNullRow
 *
 * Add the NULL-extended row of 'rowRef' to 'batch' as a [length][row]
 * entry, and send the batch when it has MaxBatchRows rows or
 * MaxBatchWords words. On an error the batch may hold part of a row; the
 * caller releases it with releaseJoinAggNullRows().
 */
Uint32 Dbspj::appendJoinAggNullRow(Signal *signal, Ptr<Request> requestPtr,
                                   Ptr<TreeNode> treeNodePtr,
                                   const RowPtr &rowRef,
                                   NullRowBatch &batch) {
  if (ERROR_INSERTED(17547) && batch.m_signals > 0) {  // See ERROR_codes.txt
    jam();
    errorInsertFired(treeNodePtr,
                     "OutOfSectionMemory after a batch of NULL rows");
    return DbspjErr::OutOfSectionMemory;
  }
  const Uint32 lengthPos = batch.m_words;
  const Uint32 placeholder = 0;
  if (unlikely(!appendToSection(batch.m_sectionI, &placeholder, 1))) {
    jam();
    return DbspjErr::OutOfSectionMemory;
  }
  const Uint32 err = buildJoinAggNullRow(requestPtr, treeNodePtr, rowRef,
                                         batch.m_sectionI, 0, 0);
  if (unlikely(err != 0)) {
    jam();
    return err;
  }
  SegmentedSectionPtr ptr;
  getSection(ptr, batch.m_sectionI);
  const Uint32 rowWords = ptr.sz - lengthPos - 1;
  writeToSection(batch.m_sectionI, lengthPos, &rowWords, 1);
  batch.m_words = ptr.sz;
  batch.m_rows++;

  Uint32 maxRows = JoinAggNullRowReq::MaxBatchRows;
  if (ERROR_INSERTED(17548) || ERROR_INSERTED(17547)) {  // ERROR_codes.txt
    jam();
    maxRows = 3;
  }
  if (batch.m_rows >= maxRows ||
      batch.m_words >= JoinAggNullRowReq::MaxBatchWords) {
    jam();
    return flushJoinAggNullRows(signal, requestPtr, treeNodePtr, batch);
  }
  return 0;
}

/**
 * flushJoinAggNullRows
 *
 * Send the rows of 'batch', if any, in one JOIN_AGG_NULL_ROW_REQ of the
 * batch form, and empty it.
 */
Uint32 Dbspj::flushJoinAggNullRows(Signal *signal, Ptr<Request> requestPtr,
                                   Ptr<TreeNode> treeNodePtr,
                                   NullRowBatch &batch) {
  if (batch.m_rows == 0) {
    jam();
    ndbassert(batch.m_sectionI == RNIL);
    return 0;
  }
  const Uint32 sectionI = batch.m_sectionI;
  const Uint32 rows = batch.m_rows;
  batch.m_sectionI = RNIL;
  batch.m_rows = 0;
  batch.m_words = 0;
  batch.m_signals++;
  return sendJoinAggNullRowReq(signal, requestPtr, treeNodePtr, sectionI,
                               rows);
}

/**
 * releaseJoinAggNullRows
 *
 * Drop the rows of 'batch' not sent yet, after an error.
 */
void Dbspj::releaseJoinAggNullRows(NullRowBatch &batch) {
  releaseSection(batch.m_sectionI);
  batch.m_sectionI = RNIL;
  batch.m_rows = 0;
  batch.m_words = 0;
}

/**
 * execJOIN_AGG_NULL_ROW_CONF
 *
 * DBLQH has processed the null-extended row through the aggregation
 * engine. Decrement outstanding counts and handle completion.
 */
void Dbspj::execJOIN_AGG_NULL_ROW_CONF(Signal *signal) {
  jamEntry();
  const JoinAggNullRowConf *conf =
      (const JoinAggNullRowConf *)signal->getDataPtr();

  Ptr<Request> requestPtr;
  requestPtr.i = conf->requestPtrI;
  m_request_pool.getPtr(requestPtr);

  Ptr<TreeNode> treeNodePtr;
  treeNodePtr.i = conf->treeNodePtrI;
  m_treenode_pool.getPtr(treeNodePtr);

  if (treeNodePtr.p->isLookup()) {
    jam();
    lookup_countSignal(signal, requestPtr, treeNodePtr, 1);
  } else {
    jam();
    /* Scan node: decrement request-level and per-node counters. */
    const Uint32 Tnode = refToNode(signal->getSendersBlockRef());
    ndbassert(requestPtr.p->m_lookup_node_data[Tnode] >= 1);
    requestPtr.p->m_lookup_node_data[Tnode] -= 1;
    ndbassert(requestPtr.p->m_outstanding >= 1);
    requestPtr.p->m_outstanding -= 1;

    ScanFragData &sfData = treeNodePtr.p->m_scanFrag_data;
    ndbassert(sfData.m_null_row_outstanding >= 1);
    sfData.m_null_row_outstanding -= 1;
    jamDataDebug(sfData.m_null_row_outstanding);

    /**
     * If scanFrag_parent_batch_complete was deferred because null row
     * operations were in flight, trigger the restart now that all have
     * been confirmed. This must happen BEFORE the completed bit check
     * below: scanFrag_parent_batch_complete -> scanFrag_send sets
     * TN_ACTIVE and clears the completed bit, preventing premature
     * completion marking.
     */
    if (sfData.m_null_row_outstanding == 0 &&
        (treeNodePtr.p->m_bits &
         TreeNode::T_NULL_ROW_DEFERRED_RESTART)) {
      jam();
      treeNodePtr.p->m_bits &= ~TreeNode::T_NULL_ROW_DEFERRED_RESTART;
      if ((requestPtr.p->m_state & Request::RS_ABORTING) == 0) {
        jam();
        scanFrag_parent_batch_complete(signal, requestPtr, treeNodePtr);
      }
    }

    /**
     * Re-set the completed bit only if the scan is truly complete
     * (TN_INACTIVE) and no more null row operations are outstanding
     * for this data node. After a deferred restart above, the node
     * is TN_ACTIVE so this correctly does not set the bit.
     * If the restart produced an empty result (no keys to scan),
     * the node stays TN_INACTIVE and setting the bit is correct.
     */
    if (requestPtr.p->m_lookup_node_data[Tnode] == 0 &&
        treeNodePtr.p->m_state == TreeNode::TN_INACTIVE) {
      jam();
      requestPtr.p->m_completed_tree_nodes.set(treeNodePtr.p->m_node_no);
    }
  }

  if (requestPtr.p->m_completed_tree_nodes.get(
          treeNodePtr.p->m_node_no)) {
    jam();
    handleTreeNodeComplete(signal, requestPtr, treeNodePtr);
  }
  checkBatchComplete(signal, requestPtr);
}

/*
 * execJOIN_AGG_NULL_ROW_REF
 *
 * DBLQH failed to process the null-extended row (e.g. aggregate state
 * not found or invalid signal format). Abort the request and retire the
 * expected reply, just as for CONF, so abort cleanup can complete.
 */
void Dbspj::execJOIN_AGG_NULL_ROW_REF(Signal *signal) {
  jamEntry();
  const JoinAggNullRowRef *ref =
      (const JoinAggNullRowRef *)signal->getDataPtr();

  Ptr<Request> requestPtr;
  requestPtr.i = ref->requestPtrI;
  m_request_pool.getPtr(requestPtr);

  Ptr<TreeNode> treeNodePtr;
  treeNodePtr.i = ref->treeNodePtrI;
  m_treenode_pool.getPtr(treeNodePtr);
  const Uint32 Tnode = refToNode(signal->getSendersBlockRef());

  // Abort first so counting the reply cannot resume congested operations.
  abort(signal, requestPtr, ref->errorCode);

  if (treeNodePtr.p->isLookup()) {
    jam();
    lookup_countSignal(signal, requestPtr, treeNodePtr, 1);
  } else {
    jam();
    ndbassert(requestPtr.p->m_lookup_node_data[Tnode] >= 1);
    requestPtr.p->m_lookup_node_data[Tnode] -= 1;
    ndbassert(requestPtr.p->m_outstanding >= 1);
    requestPtr.p->m_outstanding -= 1;

    ScanFragData &sfData = treeNodePtr.p->m_scanFrag_data;
    ndbassert(sfData.m_null_row_outstanding >= 1);
    sfData.m_null_row_outstanding -= 1;
    jamDataDebug(sfData.m_null_row_outstanding);
    treeNodePtr.p->m_bits &= ~TreeNode::T_NULL_ROW_DEFERRED_RESTART;
  }
  checkBatchComplete(signal, requestPtr);
}

Uint32 Dbspj::lookup_execNODE_FAILREP(Signal *signal, Ptr<Request> requestPtr,
                                      Ptr<TreeNode> treeNodePtr,
                                      const NdbNodeBitmask mask) {
  jam();
  Uint32 node = 0;
  Uint32 sum = 0;
  while (requestPtr.p->m_outstanding &&
         ((node = mask.find(node + 1)) != NdbNodeBitmask::NotFound)) {
    Uint32 cnt = requestPtr.p->m_lookup_node_data[node];
    sum += cnt;
    requestPtr.p->m_lookup_node_data[node] = 0;
  }

  if (sum) {
    jam();
    ndbrequire(requestPtr.p->m_outstanding >= sum);
    requestPtr.p->m_outstanding -= sum;
  }

  return sum;
}

void Dbspj::lookup_cleanup(Ptr<Request> requestPtr, Ptr<TreeNode> treeNodePtr) {
  cleanup_common(requestPtr, treeNodePtr);
}


Uint32
Dbspj::handle_special_hash(Uint32 tableId, Uint32 dstHash[4],
                           const Uint32* src,
                           Uint32 srcLen,       // Len in #32bit words
                           const KeyDescriptor* desc,
                           bool use_new_hash_function)
{
  Uint32 workspace[MAX_KEY_SIZE_IN_WORDS * MAX_XFRM_MULTIPLY];
  const bool hasVarKeys = desc->noOfVarKeys > 0;
  const bool hasCharAttr = desc->hasCharAttr;
  const bool compute_partition_hash = desc->partitionHashFanout > 1;
  const bool compute_distkey =
      !compute_partition_hash && (desc->noOfDistrKeys > 0);

  const Uint32 *hashInput = NULL;
  Uint32 inputLen = 0;
  Uint32 keyPartLen[MAX_ATTRIBUTES_IN_INDEX];
  Uint32 *keyPartLenPtr;

  /* Normalise KeyInfo into workspace if necessary */
  if (hasCharAttr || ((compute_distkey || compute_partition_hash) &&
                      hasVarKeys)) {
    hashInput = workspace;
    keyPartLenPtr = keyPartLen;
    inputLen = xfrm_key_hash(tableId, src, workspace, sizeof(workspace) >> 2,
                             keyPartLenPtr);
    if (unlikely(inputLen == 0)) {
      return ZCORRUPT_KEY_UNABLE_TO_XFRM;
    }
  } else {
    /* Keyinfo already suitable for hash */
    hashInput = src;
    inputLen = srcLen;
    keyPartLenPtr = 0;
  }

  /* Calculate primary key hash */
  rondb_calc_hash(dstHash,
                  (const char*)hashInput,
                  inputLen,
                  use_new_hash_function);

  /* If the distribution key != primary key then we have to
   * form a distribution key from the primary key and calculate
   * a separate distribution hash based on this
   */
  if (compute_distkey) {
    jam();

    Uint32 distrKeyHash[4];
    /* Reshuffle primary key columns to get just distribution key */
    Uint32 len =
      create_distr_key(tableId, hashInput, workspace, keyPartLenPtr);
    /* Calculate distribution key hash */
    rondb_calc_hash(distrKeyHash,
                    (const char*)workspace,
                    len,
                    use_new_hash_function);

    /* Just one word used for distribution */
    dstHash[1] = distrKeyHash[1];
  }
  else if (compute_partition_hash) {
    jam();
    return handle_partition_hash(dstHash, hashInput, inputLen, desc,
                                 keyPartLenPtr, use_new_hash_function);
  }
  return 0;
}

Uint32
Dbspj::handle_partition_hash(Uint32 dstHash[4],
                             const Uint32 *src,
                             Uint32 srcLen,
                             const KeyDescriptor *desc,
                             const Uint32 *keyPartLen,
                             bool use_new_hash_function)
{
  const Uint32 base_count = desc->partitionHashBaseKeyCount;
  const Uint32 detail_count = desc->partitionHashDetailKeyCount;
  const Uint32 fanout = desc->partitionHashFanout;
  const Uint32 parts = base_count + detail_count;

  if (unlikely(fanout <= 1 || base_count == 0 || detail_count == 0 ||
               parts > desc->noOfKeyAttr)) {
    return ZCORRUPT_KEY_UNABLE_TO_XFRM;
  }

  Uint32 base_len = 0;
  Uint32 total_len = 0;

  if (keyPartLen != 0) {
    for (Uint32 i = 0; i < parts; i++) {
      total_len += keyPartLen[i];
      if (i + 1 == base_count) {
        base_len = total_len;
      }
    }
  } else {
    for (Uint32 i = 0; i < parts; i++) {
      const Uint32 attr = desc->keyAttr[i].attributeDescriptor;
      if (unlikely(AttributeDescriptor::getArrayType(attr) !=
                   NDB_ARRAYTYPE_FIXED)) {
        return ZCORRUPT_KEY_UNABLE_TO_XFRM;
      }
      total_len += AttributeDescriptor::getSizeInWords(attr);
      if (i + 1 == base_count) {
        base_len = total_len;
      }
    }
  }

  if (unlikely(base_len == 0 || total_len <= base_len ||
               total_len > srcLen)) {
    return ZCORRUPT_KEY_UNABLE_TO_XFRM;
  }

  Uint32 base_hash[4];
  Uint32 detail_hash[4];
  rondb_calc_hash(base_hash, (const char *)src, base_len,
                  use_new_hash_function);
  rondb_calc_hash(detail_hash, (const char *)(src + base_len),
                  total_len - base_len, use_new_hash_function);

  dstHash[1] =
      ((base_hash[1] / fanout) * fanout) + (detail_hash[1] % fanout);
  return 0;
}

Uint32
Dbspj::computeHash(Signal* signal,
                   BuildKeyReq& dst, Uint32 tableId, Uint32 ptrI)
{
  TableRecordPtr tablePtr;
  tablePtr.i = tableId;
  ptrCheckGuard(tablePtr, c_tabrecFilesize, m_tableRecord);
  /**
   * Essentially the same code as in Dbtc::hash().
   * The code for user defined partitioning has been removed though.
   */
  SegmentedSectionPtr ptr;
  getSection(ptr, ptrI);

  bool use_new_hash_function =
    ((tablePtr.p->m_flags & TableRecord::TR_HASH_FUNCTION) != 0);

  Uint32 tmp32[MAX_KEY_SIZE_IN_WORDS];
  if (unlikely(ptr.sz > MAX_KEY_SIZE_IN_WORDS)) {
    jam();  // A key from the API or a parent row; would overflow tmp32 (P-3)
    return DbspjErr::InvalidRequest;
  }
  copy(tmp32, ptr);

  const KeyDescriptor *desc = g_key_descriptor_pool.getPtr(tableId);
  ndbrequire(desc != NULL);

  bool need_special_hash = desc->hasCharAttr |
                           (desc->noOfDistrKeys > 0) |
                           ((desc->partitionHashFanout > 1) &&
                            (desc->noOfVarKeys > 0));
  if (need_special_hash) {
    jam();
    return handle_special_hash(tableId,
                               dst.hashInfo,
                               tmp32,
                               ptr.sz,
                               desc,
                               use_new_hash_function);
  }
  else
  {
    jam();
    rondb_calc_hash(dst.hashInfo,
                    (const char*)tmp32,
                    ptr.sz,
                    use_new_hash_function);
    if (desc->partitionHashFanout > 1) {
      return handle_partition_hash(dst.hashInfo, tmp32, ptr.sz, desc, 0,
                                   use_new_hash_function);
    }
    return 0;
  }
}

/**
 * This function differs from computeHash in that *ptrI*
 * only contains partition key (packed) and not full primary key
 */
Uint32
Dbspj::computePartitionHash(Signal* signal,
                            BuildKeyReq& dst, Uint32 tableId, Uint32 ptrI)
{
  TableRecordPtr tablePtr;
  tablePtr.i = tableId;
  SegmentedSectionPtr ptr;
  getSection(ptr, ptrI);
  ptrCheckGuard(tablePtr, c_tabrecFilesize, m_tableRecord);

  Uint32 _space[MAX_KEY_SIZE_IN_WORDS];
  Uint32 *tmp32 = _space;
  Uint32 sz = ptr.sz;
  if (unlikely(ptr.sz > MAX_KEY_SIZE_IN_WORDS)) {
    jam();  // Would overflow _space (P-3)
    return DbspjErr::InvalidRequest;
  }
  bool use_new_hash_function =
    ((tablePtr.p->m_flags & TableRecord::TR_HASH_FUNCTION) != 0);
  copy(tmp32, ptr);

  const KeyDescriptor *desc = g_key_descriptor_pool.getPtr(tableId);
  ndbrequire(desc != NULL);

  bool need_xfrm = desc->hasCharAttr || desc->noOfVarKeys;
  if (need_xfrm) {
    jam();
    /**
     * xfrm distribution key
     */
    Uint32 srcPos = 0;
    Uint32 dstPos = 0;
    Uint32 *src = tmp32;
    Uint32 *dst = signal->theData + 24;
    for (Uint32 i = 0; i < desc->noOfKeyAttr; i++) {
      const KeyDescriptor::KeyAttr &keyAttr = desc->keyAttr[i];
      if (AttributeDescriptor::getDKey(keyAttr.attributeDescriptor)) {
        Uint32 attrLen = xfrm_attr_hash(
            keyAttr.attributeDescriptor, keyAttr.charsetInfo, src, srcPos, dst,
            dstPos, NDB_ARRAY_SIZE(signal->theData) - 24);
        if (unlikely(attrLen == 0)) {
          DEBUG_CRASH();
          return ZCORRUPT_KEY_UNABLE_TO_XFRM;
        }
      }
    }
    tmp32 = dst;
    sz = dstPos;
  }

  rondb_calc_hash(dst.hashInfo,
                  (const char*)tmp32,
                  sz,
                  use_new_hash_function);
  return 0;
}

/**
 * computeBasePartitionHash
 *
 * For a prune key on a table with partition hash fanout
 * (T_PRUNE_INTERVAL): 'ptrI' holds the base-key columns, that is the
 * first partitionHashBaseKeyCount attributes of the primary key, packed
 * as in a key. Hash them the way handle_partition_hash() (and
 * Dbtc::handle_partition_hash()) hashes the base part of a full primary
 * key, and return the grouped base hash (h / fanout) * fanout in
 * dst.hashInfo[1]. The rows of the base key are in the fragments of the
 * raw hashes [H, H + fanout); getNodes() maps each of them.
 */
Uint32 Dbspj::computeBasePartitionHash(Signal *signal, BuildKeyReq &dst,
                                       Uint32 tableId, Uint32 ptrI) {
  TableRecordPtr tablePtr;
  tablePtr.i = tableId;
  ptrCheckGuard(tablePtr, c_tabrecFilesize, m_tableRecord);
  SegmentedSectionPtr ptr;
  getSection(ptr, ptrI);
  if (unlikely(ptr.sz > MAX_KEY_SIZE_IN_WORDS)) {
    jam();  // Would overflow _space (P-3)
    return DbspjErr::InvalidRequest;
  }
  Uint32 _space[MAX_KEY_SIZE_IN_WORDS];
  copy(_space, ptr);

  const KeyDescriptor *desc = g_key_descriptor_pool.getPtr(tableId);
  ndbrequire(desc != NULL);
  const Uint32 baseCount = desc->partitionHashBaseKeyCount;
  const Uint32 fanout = desc->partitionHashFanout;
  if (unlikely(fanout <= 1 || baseCount == 0 ||
               baseCount > desc->noOfKeyAttr)) {
    jam();  // parseScanFrag accepts T_PRUNE_INTERVAL only with fanout > 1
    return DbspjErr::InternalError;
  }

  const Uint32 *hashInput = _space;
  Uint32 hashLen = 0;
  Uint32 srcPos = 0;
  if (desc->hasCharAttr || desc->noOfVarKeys) {
    jam();
    /**
     * xfrm the base-key columns, as xfrm_key_hash() does for the full
     * key in handle_special_hash()
     */
    Uint32 *xfrmDst = signal->theData + 24;
    Uint32 dstPos = 0;
    for (Uint32 i = 0; i < baseCount; i++) {
      const KeyDescriptor::KeyAttr &keyAttr = desc->keyAttr[i];
      /**
       * The column, with its length bytes, must be inside the prune key,
       * which comes from the API: xfrm_attr_hash() reads as many bytes as
       * the length bytes say (P-3).
       */
      if (unlikely(srcPos >= ptr.sz)) {
        jam();
        return DbspjErr::InvalidPattern;
      }
      const uchar *attrPtr = (const uchar *)&_space[srcPos];
      Uint32 attrBytes = 0;
      switch (AttributeDescriptor::getArrayType(keyAttr.attributeDescriptor)) {
        case NDB_ARRAYTYPE_SHORT_VAR:
          attrBytes = 1 + attrPtr[0];
          break;
        case NDB_ARRAYTYPE_MEDIUM_VAR:
          attrBytes = 2 + attrPtr[0] + (attrPtr[1] << 8);
          break;
        default:
          attrBytes =
              AttributeDescriptor::getSizeInBytes(keyAttr.attributeDescriptor);
          break;
      }
      if (unlikely(((attrBytes + 3) >> 2) > ptr.sz - srcPos)) {
        jam();
        return DbspjErr::InvalidPattern;
      }
      const Uint32 attrLen = xfrm_attr_hash(
          keyAttr.attributeDescriptor, keyAttr.charsetInfo, _space, srcPos,
          xfrmDst, dstPos, NDB_ARRAY_SIZE(signal->theData) - 24);
      if (unlikely(attrLen == 0 || srcPos > ptr.sz)) {
        jam();
        return DbspjErr::InvalidPattern;
      }
    }
    hashInput = xfrmDst;
    hashLen = dstPos;
  } else {
    jam();
    /* Only fixed size keys: hashed as they are */
    for (Uint32 i = 0; i < baseCount; i++) {
      srcPos += AttributeDescriptor::getSizeInWords(
          desc->keyAttr[i].attributeDescriptor);
    }
    hashLen = srcPos;
  }
  if (unlikely(srcPos != ptr.sz || hashLen == 0)) {
    jam();  // The prune key is not exactly the base-key columns
    return DbspjErr::InvalidPattern;
  }

  const bool use_new_hash_function =
      ((tablePtr.p->m_flags & TableRecord::TR_HASH_FUNCTION) != 0);
  rondb_calc_hash(dst.hashInfo, (const char *)hashInput, hashLen,
                  use_new_hash_function);
  dst.hashInfo[1] = (dst.hashInfo[1] / fanout) * fanout;
  return 0;
}

/**
 * This method comes in with a list of nodes.
 * We have already verified that our own node
 * isn't in this list. If we have a node in this
 * list that is in the same location domain as
 * this node, it will be selected before any
 * other node. So we will always try to keep
 * the read coming from the same location domain.
 *
 * To avoid radical imbalances we provide a bit
 * of round robin on a node bases. It isn't
 * any perfect round robin. We simply rotate a
 * bit among the selected nodes instead of
 * always selecting the first one we find.
 */
Uint32 Dbspj::check_own_location_domain(const Uint32 *nodes, Uint32 end) {
  Uint32 loc_nodes[ABS_MAX_NDB_NODES];
  Uint32 loc_node_count = 0;
  Uint32 my_location_domain_id = m_location_domain_id[getOwnNodeId()];

  if (my_location_domain_id == 0) {
    jam();
    return 0;
  }
  for (Uint32 i = 0; i < end; i++) {
    jam();
    Uint32 node = nodes[i];
    ndbrequire(node != 0 && node < MAX_NDB_NODES);
    if (my_location_domain_id == m_location_domain_id[node]) {
      jam();
      loc_nodes[loc_node_count++] = node;
    }
  }
  if (loc_node_count != 0) {
    jam();
    /**
     * If many nodes in the same location domain we will
     * spread the load on them by using a very simple load
     * balancing routine.
     */
    m_load_balancer_location++;
    Uint32 ret_node = loc_nodes[m_load_balancer_location % loc_node_count];
    return ret_node;
  }
  return 0;
}

Uint32 Dbspj::getNodes(Signal *signal, BuildKeyReq &dst, Uint32 tableId) {
  TableRecordPtr tablePtr;
  tablePtr.i = tableId;
  ptrCheckGuard(tablePtr, c_tabrecFilesize, m_tableRecord);

  DiGetNodesReq *req = (DiGetNodesReq *)&signal->theData[0];
  req->tableId = tableId;
  req->hashValue = dst.hashInfo[1];
  req->distr_key_indicator = 0;  // userDefinedPartitioning not supported!
  req->scan_indicator = 0;
  req->anyNode = (tablePtr.p->m_flags & TableRecord::TR_FULLY_REPLICATED) != 0;
  req->get_next_fragid_indicator = 0;
  req->jamBufferPtr = jamBuffer();

  EXECUTE_DIRECT_MT(DBDIH, GSN_DIGETNODESREQ, signal,
                    DiGetNodesReq::SignalLength, 0);
  jamEntry();

  DiGetNodesConf *conf = (DiGetNodesConf *)&signal->theData[0];
  const Uint32 err = signal->theData[0] ? signal->theData[1] : 0;
  Uint32 Tdata2 = conf->reqinfo;
  Uint32 nodeId = conf->nodes[0];
  Uint32 instanceKey = conf->instanceKey;

  DEBUG("HASH to nodeId:" << nodeId << ", instanceKey:" << instanceKey);

  jamEntry();
  if (unlikely(err != 0)) {
    jam();
    goto error;
  }

  /**
   * SPJ only does committed-read (for now)
   *   so it's always ok to READ_BACKUP
   *   if applicable
   */
  if (nodeId != getOwnNodeId() &&
      tablePtr.p->m_flags & TableRecord::TR_READ_BACKUP) {
    /* Node cnt from DIH ignores primary, presumably to fit in 2 bits */
    Uint32 cnt = (Tdata2 & 3) + 1;
    for (Uint32 i = 1; i < cnt; i++) {
      jam();
      if (conf->nodes[i] == getOwnNodeId()) {
        jam();
        nodeId = getOwnNodeId();
        break;
      }
    }
    if (nodeId != getOwnNodeId()) {
      Uint32 node;
      jam();
      if ((node = check_own_location_domain(&conf->nodes[0], cnt)) != 0) {
        nodeId = node;
      }
    }
  }

  dst.fragId = conf->fragId;
  dst.fragDistKey = (Tdata2 >> 16) & 255;
  dst.receiverRef = numberToRef(get_query_block_no(nodeId),
                                getInstanceNo(nodeId, instanceKey), nodeId);

  return 0;

error:
  return err;
}

bool Dbspj::lookup_checkNode(const Ptr<Request> requestPtr,
                             const Ptr<TreeNode> treeNodePtr) {
  jam();

  /* TODO */

  return true;
}

void Dbspj::lookup_dumpNode(const Ptr<Request> requestPtr,
                            const Ptr<TreeNode> treeNodePtr) {
  jam();

  const LookupData &data = treeNodePtr.p->m_lookup_data;

  g_eventLogger->info(
      "DBSPJ %u :       LOOKUP api_resultRef 0x%x "
      "resultData %u outstanding %u",
      instance(), data.m_api_resultRef, data.m_api_resultData,
      data.m_outstanding);

  /* TODO : Dump LQHKEYREQ */
}

/**
 * END - MODULE LOOKUP
 */

/**
 * MODULE SCAN FRAGMENT
 *
 * NOTE: This may not be root-node
 */
const Dbspj::OpInfo Dbspj::g_ScanFragOpInfo = {
    &Dbspj::scanFrag_build,
    &Dbspj::scanFrag_prepare,
    &Dbspj::scanFrag_start,
    &Dbspj::scanFrag_countSignal,
    0,  // execLQHKEYREF
    0,  // execLQHKEYCONF
    &Dbspj::scanFrag_execSCAN_FRAGREF,
    &Dbspj::scanFrag_execSCAN_FRAGCONF,
    &Dbspj::scanFrag_parent_row,
    &Dbspj::scanFrag_parent_batch_complete,
    &Dbspj::scanFrag_parent_batch_repeat,
    &Dbspj::scanFrag_parent_batch_cleanup,
    &Dbspj::scanFrag_execSCAN_NEXTREQ,
    &Dbspj::scanFrag_complete,
    &Dbspj::scanFrag_abort,
    &Dbspj::scanFrag_execNODE_FAILREP,
    &Dbspj::scanFrag_cleanup,
    &Dbspj::scanFrag_checkNode,
    &Dbspj::scanFrag_dumpNode};

/**
 * cteRootShareInit, cteRootShareHolds
 *
 * Over all the workers of a query, the first scan of a CTE body
 * (T_CTE_ROOT_SHARE) must scan each fragment of its table exactly once.
 * DBTC starts a worker for each fragment of the query's routing table, or
 * for each bundle of fragsPerWorker of them, and refuses a CTE query that
 * would leave a fragment without a worker or that is pruned. The CTE
 * body's table can have another fragment count and other node groups.
 * Fragment f of it is scanned by the worker holding fragment (f % R) of
 * the routing table, R being the routing table's fragment count. A worker
 * scans none, one or several of them, on any node; when the fragment
 * counts are the same, each worker scans the fragment with its own
 * fragment id.
 *
 * cteRootShareInit records R and this request's fragments of the routing
 * table, from the start signal, when the first CTE body scan is built.
 * A fully replicated routing table is scanned on copy fragments, whose
 * partition is their fragment id modulo R (DBDIH), so the fragment ids
 * are compared modulo R. R is read from DBDIH here, while DBTC read it
 * when the scan started: an online reorganization of the routing table
 * that commits in between makes them differ, which is not handled.
 */
Uint32 Dbspj::cteRootShareInit(Ptr<Request> requestPtr,
                               const Signal *startSignal) {
  if (requestPtr.p->m_cteRootPartitionCount != 0) {
    jam();
    return 0;
  }
  const ScanFragReq *const rootReq =
      reinterpret_cast<const ScanFragReq *>(startSignal->getDataPtr());
  const Uint32 partitionCount = getPartitionCountCanFail(rootReq->tableId);
  if (unlikely(partitionCount == RNIL)) {
    jam();
    return DbspjErr::NoSuchTable;
  }
  if (ScanFragReq::getMultiFragFlag(rootReq->requestInfo)) {
    jam();
    // Unpacked into extended signal memory by execSCAN_FRAGREQ
    const Uint32 fragCnt = startSignal->theData[25];
    if (unlikely(fragCnt == 0)) {
      jam();
      return DbspjErr::InvalidRequest;
    }
    Uint32 *const fragIds = static_cast<Uint32 *>(lc_ndbd_pool_malloc(
        fragCnt * sizeof(Uint32), RG_QUERY_MEMORY, getThreadId(), false));
    if (unlikely(fragIds == nullptr)) {
      jam();
      return DbspjErr::OutOfQueryMemory;
    }
    for (Uint32 i = 0; i < fragCnt; i++) {
      /* The entry can carry the fragment's node (RONDB-1124) */
      fragIds[i] = ScanFragReq::getMultiFragEntryFragId(
                       startSignal->theData[26 + i]) %
                   partitionCount;
    }
    requestPtr.p->m_cteRootFragIds = fragIds;
    requestPtr.p->m_cteRootFragCnt = fragCnt;
  }
  requestPtr.p->m_cteRootPartitionCount = partitionCount;
  return 0;
}

/**
 * scanFrag_dropPruneKey
 *
 * Drop the prune key of a first scan, which does not prune in DBSPJ:
 * - the first scan of the main query, whose fragments DBTC gave. The NDB
 *   API sends a prune key for it when it is not operation 0, which is the
 *   case in a query with CTEs, and does not prune such a query, so a
 *   MultiFrag worker can scan several fragments with it.
 * - the first scan of a CTE body, which scans this worker's share of the
 *   fragments (T_CTE_ROOT_SHARE).
 * A constant prune key would give a CTE body's first scan one fragment,
 * or the fanout interval (T_PRUNE_INTERVAL), in every worker
 * (execDIH_SCAN_TAB_CONF). With a prune pattern, scanFrag_send would take
 * the key info of each fragment from its own handle, find none there, and
 * send and release the node's key info with the first fragment of
 * several. Without the bits the key info, the bound, is kept on the first
 * handle for all the fragments.
 */
void Dbspj::scanFrag_dropPruneKey(Ptr<Request> requestPtr,
                                  Ptr<TreeNode> treeNodePtr) {
  ScanFragData &data = treeNodePtr.p->m_scanFrag_data;
  if (treeNodePtr.p->m_bits & TreeNode::T_PRUNE_PATTERN) {
    jam();
    LocalArenaPool<DataBufferSegment<14>> pool(requestPtr.p->m_arena,
                                               m_dependency_map_pool);
    Local_pattern_store pattern(pool, data.m_prunePattern);
    pattern.release();
  } else if (treeNodePtr.p->m_bits & TreeNode::T_CONST_PRUNE) {
    jam();
    if (data.m_constPrunePtrI != RNIL) {
      jam();
      releaseSection(data.m_constPrunePtrI);
      data.m_constPrunePtrI = RNIL;
    }
  }
  treeNodePtr.p->m_bits &=
      ~Uint32(TreeNode::T_PRUNE_PATTERN | TreeNode::T_CONST_PRUNE |
              TreeNode::T_PRUNE_INTERVAL);
}

bool Dbspj::cteRootShareHolds(const Request *requestP, Uint32 fragId) const {
  ndbrequire(requestP->m_cteRootPartitionCount != 0);
  const Uint32 partitionCount = requestP->m_cteRootPartitionCount;
  const Uint32 rootFragId = fragId % partitionCount;
  if (requestP->m_cteRootFragIds == nullptr) {
    return rootFragId == requestP->m_rootFragId % partitionCount;
  }
  for (Uint32 i = 0; i < requestP->m_cteRootFragCnt; i++) {
    if (requestP->m_cteRootFragIds[i] == rootFragId) {
      return true;
    }
  }
  return false;
}

Uint32 Dbspj::scanFrag_build(Build_context &ctx, Ptr<Request> requestPtr,
                             const QueryNode *qn,
                             const QueryNodeParameters *qp) {
  Uint32 err = 0;
  Ptr<TreeNode> treeNodePtr;
  const QN_ScanFragNode *node = (const QN_ScanFragNode *)qn;
  const QN_ScanFragParameters *param = (const QN_ScanFragParameters *)qp;

  DEB_CTE(("(%u) scanFrag_build", instance()));

  do {
    jam();
    /**
     * Only scan requests can have scan-TreeNodes. The start signal of a
     * lookup request is no ScanFragReq to build from (P-23).
     */
    err = DbspjErr::InvalidRequest;
    if (unlikely(!requestPtr.p->isScan())) {
      jam();
      break;
    }

    err = DbspjErr::InvalidTreeNodeSpecification;
    DEBUG("scanFrag_build: len=" << node->len);
    if (unlikely(node->len < QN_ScanFragNode::NodeSize)) {
      jam();
      break;
    }

    err = DbspjErr::InvalidTreeParametersSpecification;
    DEBUG("param len: " << param->len);
    if (unlikely(param->len < QN_ScanFragParameters::NodeSize)) {
      jam();
      break;
    }

    err = createNode(ctx, requestPtr, treeNodePtr);
    if (unlikely(err != 0)) {
      jam();
      break;
    }
    /**
     * scanFrag_cleanup() walks the fragment list and the range keys, so
     * the scan data is constructed before the first check that can fail.
     */
    new (&treeNodePtr.p->m_scanFrag_data) ScanFragData;

    const Uint32 treeBits = node->requestInfo;
    const Uint32 paramBits = param->requestInfo;
    const Uint32 batchRows = param->batch_size_rows;
    const Uint32 batchBytes = param->batch_size_bytes;
    const Uint32 indexId = node->tableId;
    treeNodePtr.p->m_info = &g_ScanFragOpInfo;
    /* Dynamic first match asked for (dynamic_first_match_plan.md); acted
     * on by appendTreeNode only for an existence join leaf. */
    treeNodePtr.p->m_scanFrag_data.m_dfmAsked =
        (paramBits & QN_ScanFragParameters::SFP_DYNAMIC_FIRST_MATCH) != 0;
    treeNodePtr.p->m_tableOrIndexId = indexId;
    treeNodePtr.p->m_schemaVersion = node->tableVersion;

    /**
     * The table id indexes the key descriptors and the table records
     * from here on, so it is checked now and not only when the request
     * starts (P-2). An enabled table also has its key descriptor.
     */
    err = checkTableError(treeNodePtr);
    if (unlikely(err != 0)) {
      jam();
      break;
    }
    const Uint32 tableId =
        g_key_descriptor_pool.getPtr(indexId)->primaryTableId;
    treeNodePtr.p->m_primaryTableId = tableId;
    treeNodePtr.p->m_bits |= TreeNode::T_ATTR_INTERPRETED;
    treeNodePtr.p->m_batch_size = batchRows;

    ctx.m_resultData = param->resultData;

    /**
     * Parse stuff
     */
    struct DABuffer nodeDA, paramDA;
    nodeDA.ptr = node->optional;
    nodeDA.end = nodeDA.ptr + (node->len - QN_ScanFragNode::NodeSize);
    paramDA.ptr = param->optional;
    paramDA.end = paramDA.ptr + (param->len - QN_ScanFragParameters::NodeSize);

    err = parseScanFrag(ctx, requestPtr, treeNodePtr, nodeDA, treeBits, paramDA,
                        paramBits);

    if (unlikely(err != 0)) {
      jam();
      break;
    }

    if (unlikely(treeNodePtr.p->m_parentPtrI != RNIL &&
                 (treeNodePtr.p->m_bits & TreeNode::T_KEYINFO_CONSTRUCTED) ==
                     0)) {
      /**
       * A child scan gets its bounds from each parent row (linked key);
       * scanFrag_parent_row() has no support for a fixed key (P-8).
       */
      jam();
      err = flagMaliciousTreeNode(ctx, VT_SPJ_MALFORMED_REQUEST,
                                  DbspjErr::InvalidTreeNodeSpecification);
      break;
    }

    /**
     * If there exists other scan TreeNodes not being among
     * my ancestors, results from this scanFrag may be repeated
     * as part of an X-scan.
     *
     * NOTE: The scan nodes being along the left deep ancestor chain
     *       are not 'repeatable' as they are driving the
     *       repeated X-scan and are thus not repeated themself.
     */
    if (requestPtr.p->m_bits & Request::RT_REPEAT_SCAN_RESULT &&
        !treeNodePtr.p->m_ancestors.contains(ctx.m_scans) &&
        !(treeNodePtr.p->m_bits & TreeNode::T_ONE_SHOT)) {
      treeNodePtr.p->m_bits |= TreeNode::T_SCAN_REPEATABLE;
    }

    ScanFragData &data = treeNodePtr.p->m_scanFrag_data;
    data.m_maxRows = param->maxRows;
    /**
     * RONDB-1124: the parallel scans the API asks for hold for every scan
     * of the request: a scan with a parent, the first scan of a CTE body
     * and the root scan. The query may run a number of fragment scans at
     * once, counted over all its requests, and this request scans its
     * share of them at once on each of its scans. Only one scan of a
     * request runs at a time: the root scan fills a batch, the scan of a
     * child starts when the batch of its parent is complete, and the root
     * scan goes on when its children are done with the batch. So the same
     * share holds for each of them, whatever their number.
     *
     * A request that DBTC started with a SCAN_FRAGREQ got its share from
     * DBTC, which knows how many requests the query has and put the root
     * fragments into no more requests than the number allows; a request
     * with several root fragments scans them a share at a time instead of
     * all at once (SFP_PARALLEL). Without a share, from a DBTC that does
     * not know of it, the scan goes on as if not asked.
     *
     * A request that came as a key lookup is the only one of its query
     * and has the whole number: the one the API named, or the data nodes'
     * own (Dbtc::parallelScansBudget).
     */
    data.m_fixedParallelism = 0;
    if (param->parallelScans & QN_ScanFragParameters::ParallelScansAsked) {
      jam();
      if (requestPtr.p->isLookup()) {
        jam();
        data.m_fixedParallelism = c_tc->parallelScansBudget(
            QN_ScanFragParameters::getParallelScansBudget(
                param->parallelScans));
      } else {
        data.m_fixedParallelism = requestPtr.p->m_parallelScansShare;
      }
    }
    ScanFragReq *const dst =
        reinterpret_cast<ScanFragReq *>(data.m_scanFragReq);

    /**
     * The root node get most of its ScanFragReq contents readily
     * filled in from the 'start_signal'. So building the initial
     * contents of the m_scanFragReq has to be handled different
     * for the root node vs. a non-root node.
     */
    if (ctx.m_start_signal &&
        ctx.m_cteSubtreeRemaining == 0)  // Is the main query root?
    {
      jam();
      ndbassert(treeNodePtr.p->m_parentPtrI == RNIL);
      // DBTC gave the fragments: a prune key has no use here
      scanFrag_dropPruneKey(requestPtr, treeNodePtr);

      /**
       * The REQuest in 'start_signal' contains most of the m_scanFragReq
       * readilly filled in. Copy it, and modify where needed.
       */
      const Signal *signal = ctx.m_start_signal;
      const ScanFragReq *const req =
          reinterpret_cast<const ScanFragReq *>(signal->getDataPtr());
      memcpy(dst, req, sizeof(data.m_scanFragReq));

      // Assert some limitations on the SPJ supported ScanFragReq
      ndbassert(ScanFragReq::getLockMode(req->requestInfo) == 0);
      ndbassert(ScanFragReq::getHoldLockFlag(req->requestInfo) == 0);
      ndbassert(ScanFragReq::getKeyinfoFlag(req->requestInfo) == 0);
      ndbassert(ScanFragReq::getReadCommittedFlag(req->requestInfo) == 1);
      ndbassert(ScanFragReq::getLcpScanFlag(req->requestInfo) == 0);
      ndbassert(ScanFragReq::getReorgFlag(req->requestInfo) ==
                ScanFragReq::REORG_ALL);

      /**
       * 'NoDiskFlag' should agree with information in treeNode
       */
      ndbassert(ScanFragReq::getNoDiskFlag(req->requestInfo) ==
                ((treeBits & DABits::NI_LINKED_DISK) == 0 &&
                 (paramBits & DABits::PI_DISK_ATTR) == 0));

      ndbassert(dst->savePointId == ctx.m_savepointId);
      ndbassert(dst->tableId == node->tableId);
      ndbassert(dst->schemaVersion == node->tableVersion);
      ndbassert(dst->transId1 == requestPtr.p->m_transId[0]);
      ndbassert(dst->transId2 == requestPtr.p->m_transId[1]);

      treeNodePtr.p->m_bits |= TreeNode::T_ONE_SHOT;

      TableRecordPtr tablePtr;
      tablePtr.i = treeNodePtr.p->m_tableOrIndexId;
      ptrCheckGuard(tablePtr, c_tabrecFilesize, m_tableRecord);
      const bool readBackup =
          (tablePtr.p->m_flags & TableRecord::TR_READ_BACKUP) != 0;

      data.m_fragCount = 0;
      data.m_null_row_outstanding = 0;
      data.m_agg_range_cnt = 0;

      /**
       * As this is the root node, fragId is already contained in the REQuest.
       * Fill in the set of 'm_fragments' to be SCAN'ed by this REQ.
       */
      {
        Local_ScanFragHandle_list list(m_scanfraghandle_pool, data.m_fragments);

        if (ScanFragReq::getMultiFragFlag(req->requestInfo)) {
          jam();
          Uint32 variableLen = 25;
          data.m_fragCount = signal->theData[variableLen++];
          for (Uint32 i = 0; i < data.m_fragCount; i++) {
            jam();
            Ptr<ScanFragHandle> fragPtr;
            /**
             * RONDB-1124: an entry is the fragment id and, when DBTC put
             * root fragments of several data nodes into this request, the
             * node to scan the fragment on (0: this node, as always
             * before). The scan of a fragment on another node goes the
             * way of a child scan's from here on: scanFrag_send picks the
             * receiver from the node of m_ref, and a failure of that node
             * fails the request (scanFrag_execNODE_FAILREP). A node that
             * failed before this request arrived would never answer, so
             * it is refused here.
             */
            const Uint32 entry = signal->theData[variableLen++];
            const Uint32 fragId = ScanFragReq::getMultiFragEntryFragId(entry);
            const Uint32 fragNodeId =
                ScanFragReq::getMultiFragEntryNodeId(entry);
            Uint32 ref;
            if (fragNodeId == 0 || fragNodeId == getOwnNodeId()) {
              ref = numberToRef(get_query_block_no(getOwnNodeId()),
                                getInstance(req->tableId, fragId),
                                getOwnNodeId());
            } else {
              jam();
              if (unlikely(fragNodeId >= MAX_NDB_NODES)) {
                jam();
                err = DbspjErr::InvalidRequest;
                return err;
              }
              if (unlikely(!c_alive_nodes.get(fragNodeId))) {
                jam();
                err = DbspjErr::NodeFailure;
                return err;
              }
              const Uint32 instanceKey =
                  getInstanceKeyCanFail(req->tableId, fragId);
              if (unlikely(instanceKey == RNIL)) {
                jam();
                err = DbspjErr::InvalidRequest;
                return err;
              }
              ref = numberToRef(get_query_block_no(fragNodeId),
                                getInstanceNo(fragNodeId, instanceKey),
                                fragNodeId);
            }

            DEBUG("Scan build, fragId: " << fragId << ", ref: " << ref);

            if (!ERROR_INSERTED_CLEAR(17004) &&
                likely(m_scanfraghandle_pool.seize(requestPtr.p->m_arena,
                                                   fragPtr))) {
              fragPtr.p->init(fragId, readBackup);
              fragPtr.p->m_treeNodePtrI = treeNodePtr.i;
              fragPtr.p->m_ref = ref;
              fragPtr.p->m_next_ref = ref;
              list.addLast(fragPtr);
              insertGuardedPtr(requestPtr, fragPtr);
            } else {
              jam();
              err = DbspjErr::OutOfQueryMemory;
              return err;
            }
          }
        } else  // 'not getMultiFragFlag(req->requestInfo)'
        {
          jam();
          Ptr<ScanFragHandle> fragPtr;
          data.m_fragCount = 1;

          const Uint32 ref = numberToRef(
              get_query_block_no(getOwnNodeId()),
              getInstance(req->tableId, req->fragmentNoKeyLen), getOwnNodeId());

          if (!ERROR_INSERTED_CLEAR(17004) &&
              likely(m_scanfraghandle_pool.seize(requestPtr.p->m_arena,
                                                 fragPtr))) {
            jam();
            fragPtr.p->init(req->fragmentNoKeyLen, readBackup);
            fragPtr.p->m_treeNodePtrI = treeNodePtr.i;
            fragPtr.p->m_ref = ref;
            fragPtr.p->m_next_ref = ref;
            list.addLast(fragPtr);
            insertGuardedPtr(requestPtr, fragPtr);
          } else {
            jam();
            err = DbspjErr::OutOfQueryMemory;
            return err;
          }
        }
        requestPtr.p->m_rootFragCnt = data.m_fragCount;
      }
      DEB_CTE(("(%u) m_start_signal = NULL by node: %u",
        instance(), treeNodePtr.p->m_node_no));

      ctx.m_start_signal = NULL;  // Consumed by main query root

      if (ScanFragReq::getRangeScanFlag(req->requestInfo)) {
        c_Counters.incr_counter(CI_RANGE_SCANS_RECEIVED, 1);
      } else {
        c_Counters.incr_counter(CI_TABLE_SCANS_RECEIVED, 1);
      }
    } else if (ctx.m_cteSubtreeRemaining > 0 &&
               !(treeBits & DABits::NI_HAS_PARENT)) {
      /**
       * The first scan of a CTE body (no parent): over all the workers of
       * the query it must scan each fragment of its table exactly once,
       * else the workers feed duplicates into the same DBLQH hash tables,
       * or miss rows. DBTC gave each worker its fragments of the query's
       * routing table, and the CTE body's table can have another fragment
       * count and other node groups, so each worker scans its share of
       * the fragments (cteRootShareHolds), wherever they are. The scan is
       * prepared like a child scan: DIH gives the fragments and their
       * nodes, and execDIH_SCAN_TAB_CONF keeps the share, which can be
       * empty. Child scans within the CTE subtree (NI_HAS_PARENT set)
       * scan all fragments.
       *
       * A prune key would make every worker scan the same fragment, so it
       * is dropped: the bound selects the rows on each fragment of the
       * share, as before. The whole share is started at once
       * (T_SCAN_PARALLEL).
       */
      jam();
      treeNodePtr.p->m_bits |= TreeNode::T_ONE_SHOT;
      treeNodePtr.p->m_bits |= TreeNode::T_CTE_ROOT_SHARE;
      treeNodePtr.p->m_bits |= TreeNode::T_SCAN_PARALLEL;
      treeNodePtr.p->m_bits |= TreeNode::T_NEED_PREPARE;
      treeNodePtr.p->m_bits |= TreeNode::T_NEED_COMPLETE;
      requestPtr.p->m_bits |= Request::RT_NEED_PREPARE;
      requestPtr.p->m_bits |= Request::RT_NEED_COMPLETE;
      scanFrag_dropPruneKey(requestPtr, treeNodePtr);

      data.m_fragCount = 0;
      data.m_null_row_outstanding = 0;
      data.m_agg_range_cnt = 0;

      /* CTE subtrees build before the main query root consumes the
       * start_signal, so the root REQuest (and the MultiFrag fragId list
       * unpacked into extended signal memory by execSCAN_FRAGREQ) is
       * still available here. */
      ndbassert(ctx.m_start_signal != NULL);
      err = cteRootShareInit(requestPtr, ctx.m_start_signal);
      if (unlikely(err != 0)) {
        jam();
        return err;
      }

      /* Set m_rootFragCnt for CTE compound queries. Only set once
       * (first CTE root scan). This request's count of routing table
       * fragments: 1 unless fragsPerWorker bundling is in effect (the
       * main query root, built after the CTE subtrees, sets the same
       * count from the same MultiFrag list). */
      if (requestPtr.p->m_rootFragCnt == 0) {
        requestPtr.p->m_rootFragCnt =
            (requestPtr.p->m_cteRootFragIds == nullptr)
                ? 1
                : requestPtr.p->m_cteRootFragCnt;
      }

      dst->tableId = node->tableId;
      dst->schemaVersion = node->tableVersion;
      dst->fragmentNoKeyLen = 0xff;  // Set per fragment by scanFrag_send
      dst->savePointId = ctx.m_savepointId;
      dst->transId1 = requestPtr.p->m_transId[0];
      dst->transId2 = requestPtr.p->m_transId[1];

      Uint32 requestInfo = 0;
      ScanFragReq::setReadCommittedFlag(requestInfo, 1);
      ScanFragReq::setScanPrio(requestInfo, ctx.m_scanPrio);
      ScanFragReq::setNoDiskFlag(requestInfo,
                                 (treeBits & DABits::NI_LINKED_DISK) == 0 &&
                                     (paramBits & DABits::PI_DISK_ATTR) == 0);
      /* If the serialized node carries an ordered index ID (indexId != tableId),
       * set the range scan flag so DBLQH treats the tableId as an index
       * reference.  This happens when scanIndex is used as the CTE
       * materialization scan instead of scanTable. */
      if (indexId != tableId) {
        jam();
        ScanFragReq::setRangeScanFlag(requestInfo, 1);
      }
      if (paramBits & QN_ScanFragParameters::SFP_DESCENDING) {
        jam();
        ScanFragReq::setDescendingFlag(requestInfo, 1);
      }
      dst->requestInfo = requestInfo;
    } else {
      requestPtr.p->m_bits |= Request::RT_NEED_PREPARE;
      requestPtr.p->m_bits |= Request::RT_NEED_COMPLETE;

      treeNodePtr.p->m_bits |= TreeNode::T_NEED_PREPARE;
      treeNodePtr.p->m_bits |= TreeNode::T_NEED_COMPLETE;
      treeNodePtr.p->m_bits |= TreeNode::T_NEED_REPORT_BATCH_COMPLETED;

      dst->tableId = node->tableId;
      dst->schemaVersion = node->tableVersion;
      dst->fragmentNoKeyLen = 0xff;  // Filled in after 'prepare'
      dst->savePointId = ctx.m_savepointId;
      dst->transId1 = requestPtr.p->m_transId[0];
      dst->transId2 = requestPtr.p->m_transId[1];

      Uint32 requestInfo = 0;
      ScanFragReq::setReadCommittedFlag(requestInfo, 1);
      ScanFragReq::setScanPrio(requestInfo, ctx.m_scanPrio);
      ScanFragReq::setRangeScanFlag(requestInfo, 1);
      ScanFragReq::setNoDiskFlag(requestInfo,
                                 (treeBits & DABits::NI_LINKED_DISK) == 0 &&
                                     (paramBits & DABits::PI_DISK_ATTR) == 0);

      if (treeBits & DABits::NI_FIRST_MATCH && treeNodePtr.p->isLeaf()) {
        // Can only push firstMatch elimination to data nodes if results does
        // not depends of finding matches from children -> has to be a leaf
        ScanFragReq::setFirstMatchFlag(requestInfo, 1);
      }
      if (treeBits & DABits::NI_ANTI_JOIN && treeNodePtr.p->isLeaf()) {
        // ANTI_JOIN's cares about whether a match was found or not
        // Thus, returning only the first match is sufficient here as well
        ScanFragReq::setFirstMatchFlag(requestInfo, 1);
      }
      dst->requestInfo = requestInfo;
    }

    // Common part whether root or not
    dst->senderData = treeNodePtr.i;
    dst->resultRef = reference();
    dst->resultData = treeNodePtr.i;
    ScanFragReq::setCorrFactorFlag(dst->requestInfo, 1);
    ScanFragReq::setMultiFragFlag(dst->requestInfo, 0);

    dst->batch_size_rows = batchRows;
    dst->batch_size_bytes = batchBytes;

    ctx.m_scan_cnt++;
    ctx.m_scans.set(treeNodePtr.p->m_node_no);

    return 0;
  } while (0);

  return err;
}

Uint32 Dbspj::flagMaliciousTreeNode(Build_context &ctx, Uint32 violationType,
                                    Uint32 errCode) {
  // jam() is left at each call site so a crash trace still points at the exact
  // violating check. This is a pure setter; the deferred report is sent by the
  // execLQHKEYREQ / execSCAN_FRAGREQ epilogue via reportMaliciousSignal().
  ctx.m_maliciousViolationType = violationType;
  ctx.m_maliciousNodeId = refToNode(ctx.m_resultRef);
  return errCode;
}

/**
 * Read the header word of a key or prune pattern in 'tree': the length of
 * the pattern in words and its number of parameters. The header word and
 * the pattern must be inside the tree node (P-5).
 *
 * @return 0, or the error code
 */
Uint32 Dbspj::readPatternHeader(Build_context &ctx, DABuffer &tree,
                                Uint32 &len, Uint32 &cnt) {
  if (unlikely(tree.ptr >= tree.end)) {
    jam();
    return flagMaliciousTreeNode(ctx, VT_SPJ_SECTION_LENGTH_MISMATCH,
                                 DbspjErr::InvalidTreeNodeSpecification);
  }
  const Uint32 len_cnt = *tree.ptr++;
  len = len_cnt & 0xFFFF;
  cnt = len_cnt >> 16;
  if (unlikely(len > (Uint32)(tree.end - tree.ptr))) {
    jam();
    return flagMaliciousTreeNode(ctx, VT_SPJ_SECTION_LENGTH_MISMATCH,
                                 DbspjErr::InvalidTreeNodeSpecification);
  }
  return 0;
}

/**
 * build() converts the 'param_len' words of the parameters of a deprecated
 * v1 scan node in m_buffer1, a fixed part of 'nodeSize' words followed by
 * the optional part, to the current format, 'extra' words longer.
 *
 * @return 0, or the error code
 */
Uint32 Dbspj::checkV1ScanParameters(Build_context &ctx, Uint32 param_len,
                                    Uint32 nodeSize, Uint32 extra) {
  if (unlikely(param_len + extra >= NDB_ARRAY_SIZE(m_buffer1))) {
    jam();
    return DbspjErr::QueryNodeParametersTooBig;
  }
  if (unlikely(param_len < nodeSize)) {
    jam();  // The optional part, (param_len - nodeSize), would wrap (P-1)
    return flagMaliciousTreeNode(ctx, VT_SPJ_SECTION_LENGTH_MISMATCH,
                                 DbspjErr::InvalidTreeParametersSpecification);
  }
  return 0;
}

Uint32 Dbspj::parseScanFrag(Build_context &ctx, Ptr<Request> requestPtr,
                            Ptr<TreeNode> treeNodePtr, DABuffer tree,
                            Uint32 treeBits, DABuffer param, Uint32 paramBits) {
  Uint32 err = 0;

  typedef QN_ScanFragNode Node;
  typedef QN_ScanFragParameters Params;

  do {
    jam();

    // Constructed by scanFrag_build(), the only caller.
    ScanFragData &data = treeNodePtr.p->m_scanFrag_data;

    /**
     * We will need to look at the parameters again if the scan is pruned and
     * the prune key uses parameter values. Therefore, we keep a reference to
     * the start of the parameter buffer.
     */
    DABuffer origParam = param;
    err =
        parseDA(ctx, requestPtr, treeNodePtr, tree, treeBits, param, paramBits);
    if (unlikely(err != 0)) break;

    if (treeBits & Node::SF_PRUNE_PATTERN) {
      Uint32 len;  // length of pattern in words
      Uint32 cnt;  // no of parameters
      err = readPatternHeader(ctx, tree, len, cnt);
      if (unlikely(err != 0)) {
        jam();
        break;
      }

      LocalArenaPool<DataBufferSegment<14>> pool(requestPtr.p->m_arena,
                                                 m_dependency_map_pool);

      // Flag/cnt agreement check: cnt==0 must match whether SF_PRUNE_PARAMS is
      // absent from treeBits, and separately whether SFP_PRUNE_PARAMS is absent
      // from paramBits. Identical check to parseDA's key-param agreement test
      // (InvalidTreeParametersSpecificationIncorrectKeyParamCount) -- a buggy or
      // version-skewed API client could plausibly encode this mismatch, so
      // Tier B (log + count, no auto-disconnect), matching parseDA's sibling.
      if (unlikely(
              ((cnt == 0) != ((treeBits & Node::SF_PRUNE_PARAMS) == 0)) ||
              ((cnt == 0) != ((paramBits & Params::SFP_PRUNE_PARAMS) == 0)))) {
        jam();
        err = flagMaliciousTreeNode(ctx, VT_SPJ_SCAN_FRAG_FLAG_INCONSISTENCY,
                                    DbspjErr::InvalidTreeParametersSpecificationIncorrectKeyParamCount);
        break;
      }

      // cnt is passed as paramCnt into expand(), which writes cnt entries into
      // a MAX_ATTRIBUTES_IN_TABLE-sized stack array with no cap -- Tier A.
      if (unlikely(cnt > MAX_ATTRIBUTES_IN_TABLE)) {
        jam();
        err = flagMaliciousTreeNode(ctx, VT_SPJ_KEY_PARAM_COUNT_OUT_OF_BOUNDS,
                                    DbspjErr::InvalidTreeNodeSpecification);
        break;
      }

      if (treeBits & Node::SF_PRUNE_LINKED) {
        jam();
        DEBUG("LINKED-PRUNE PATTERN w/ " << cnt << " PARAM values");
        if (unlikely(len == 0)) {
          jam();  // Would build no prune key from a parent row (P-8)
          err = flagMaliciousTreeNode(ctx, VT_SPJ_MALFORMED_REQUEST,
                                      DbspjErr::InvalidPattern);
          break;
        }

        data.m_prunePattern.init();
        Local_pattern_store pattern(pool, data.m_prunePattern);

        /**
         * Expand pattern into a new pattern (with linked values)
         */
        err = expand(pattern, treeNodePtr, tree, len, origParam, cnt);
        if (unlikely(err != 0)) {
          jam();
          break;
        }
        treeNodePtr.p->m_bits |= TreeNode::T_PRUNE_PATTERN;
        c_Counters.incr_counter(CI_PRUNED_RANGE_SCANS_RECEIVED, 1);
      } else {
        jam();
        DEBUG("FIXED-PRUNE w/ " << cnt << " PARAM values");

        /**
         * Expand pattern directly into
         *   This means a "fixed" pruning from here on
         *   i.e guaranteed single partition
         */
        Uint32 prunePtrI = RNIL;
        bool hasNull;
        err = expand(prunePtrI, tree, len, origParam, cnt, hasNull);
        if (unlikely(err != 0)) {
          jam();
          releaseSection(prunePtrI);
          break;
        }

        if (unlikely(hasNull || prunePtrI == RNIL)) {
          /**
           * API should have eliminated requests w/ const-NULL keys, and
           * an empty pattern is no key at all (P-6).
           * todo: can we allow / take advantage of NULLs in range scan?
           */
          jam();
          DEBUG("BEWARE: T_CONST_PRUNE-key contain NULL values");
          releaseSection(prunePtrI);
          err = flagMaliciousTreeNode(ctx, VT_SPJ_MALFORMED_REQUEST,
                                      DbspjErr::InvalidPattern);
          break;
        }
        data.m_constPrunePtrI = prunePtrI;

        /**
         * We may not compute the partition for the hash-key here
         *   as we have not yet opened a read-view
         */
        treeNodePtr.p->m_bits |= TreeNode::T_CONST_PRUNE;
        c_Counters.incr_counter(CI_CONST_PRUNED_RANGE_SCANS_RECEIVED, 1);
      }
    }  // SF_PRUNE_PATTERN

    /**
     * Pruning on partition hash fanout tables (RONDB-1074): one base key
     * maps to the fanout fragments of the raw hash interval
     * [H, H + fanout), H being the grouped base hash, not to a single
     * fragment. A prune key from a fanout-aware API (SF_PRUNE_INTERVAL)
     * holds the base-key columns and sets T_PRUNE_INTERVAL: a constant
     * one gives the scan the fragments of its interval
     * (execDIH_SCAN_TAB_CONF), a pattern gives each parent row's range
     * the fragments of the parent row's interval (scanFrag_parent_row).
     * A prune key without SF_PRUNE_INTERVAL comes from a client that only
     * sees the distribution key flags: drop it and scan all fragments
     * (correct, unoptimized).
     */
    const bool pruneInterval = (treeBits & Node::SF_PRUNE_INTERVAL) != 0;
    if (unlikely(pruneInterval &&
                 (treeBits & Node::SF_PRUNE_PATTERN) == 0)) {
      jam();
      err = flagMaliciousTreeNode(ctx, VT_SPJ_SCAN_FRAG_FLAG_INCONSISTENCY,
                                  DbspjErr::InvalidRequest);
      break;
    }
    if ((treeNodePtr.p->m_bits &
         (TreeNode::T_PRUNE_PATTERN | TreeNode::T_CONST_PRUNE)) != 0) {
      /* Index table records carry the base table's fanout metadata */
      TableRecordPtr tablePtr;
      tablePtr.i = treeNodePtr.p->m_tableOrIndexId;
      ptrCheckGuard(tablePtr, c_tabrecFilesize, m_tableRecord);
      if (tablePtr.p->m_partition_hash_fanout <= 1) {
        if (unlikely(pruneInterval)) {
          /**
           * An interval on a table without fanout: the API and the data
           * node disagree on the table (Tier B, a version-skewed or
           * buggy client can send it).
           */
          jam();
          err = flagMaliciousTreeNode(ctx, VT_SPJ_SCAN_FRAG_FLAG_INCONSISTENCY,
                                      DbspjErr::InvalidRequest);
          break;
        }
      } else if (pruneInterval) {
        jam();
        treeNodePtr.p->m_bits |= TreeNode::T_PRUNE_INTERVAL;
      } else {
        jam();
        if (treeNodePtr.p->m_bits & TreeNode::T_PRUNE_PATTERN) {
          jam();
          LocalArenaPool<DataBufferSegment<14>> pool(requestPtr.p->m_arena,
                                                     m_dependency_map_pool);
          Local_pattern_store pattern(pool, data.m_prunePattern);
          pattern.release();
        } else if (data.m_constPrunePtrI != RNIL) {
          jam();
          releaseSection(data.m_constPrunePtrI);
          data.m_constPrunePtrI = RNIL;
        }
        treeNodePtr.p->m_bits &=
            ~Uint32(TreeNode::T_PRUNE_PATTERN | TreeNode::T_CONST_PRUNE);
      }
    }

    /* A const-pruned scan has one fragment, an interval has 'fanout' */
    if (((treeNodePtr.p->m_bits & TreeNode::T_CONST_PRUNE) == 0 ||
         (treeNodePtr.p->m_bits & TreeNode::T_PRUNE_INTERVAL) != 0) &&
        ((treeBits & Node::SF_PARALLEL) ||
         (paramBits & Params::SFP_PARALLEL))) {
      jam();
      treeNodePtr.p->m_bits |= TreeNode::T_SCAN_PARALLEL;
    }

    /**
     * SPJ implementation of sorted result is quirky, and comes with some
     * performance impact.
     *
     * Even if we can specify sorted result order for an index scan, we might
     * need multiple batch rounds to retrieve results from the scan children
     * of the ordered index scan ('MULTI_SCAN'). As the ancestor rows for such
     * MULTI_SCANs are repeated together with the newly retrieved child-rows,
     * the ordered rows will become unordered. Note that there are no such
     * problems if all children of the ordered index scan are single row lookup
     * operations, thus the 'MULTI-SCAN' flag.
     *
     * We work around this limitation by retrieving only a single row at a time
     * from the ordered index scan:
     *  - T_SORTED_ORDER is set on the ordered index scan treeNode(below)
     *  - When sending a SCAN_FRAGREQ or SCAN_NEXTREQ, 'batch_size_rows=1'
     *    is set in the REQuest if 'T_SORTED_ORDER && MULTI_SCAN'.
     *  - As an optimization we might send more SCAN_NEXTREQs when the
     *    previous REQ has completed, if there is free batch buffer space.
     *  Note:
     *  - 'Only a single row at a time' also implies that we fetch from
     *     a single fragment only.
     *  - We support T_SORTED_ORDER only for the root-treeNode
     */
    if (paramBits & Params::SFP_SORTED_ORDER) {
      jam();
      treeNodePtr.p->m_bits |= TreeNode::T_SORTED_ORDER;
    }

    return 0;
  } while (0);

  jam();
  return err;
}

void Dbspj::scanFrag_prepare(Signal *signal, Ptr<Request> requestPtr,
                             Ptr<TreeNode> treeNodePtr) {
  jam();

  if (!ERROR_INSERTED(17521))  // Avoid emulated rnd errors
  {
    // ::checkTableError() should be handled before we reach this far
    ndbassert(checkTableError(treeNodePtr) == 0);  // Handled in Dbspj::start
  }
  ndbassert(treeNodePtr.p->m_state == TreeNode::TN_BUILDING);
  treeNodePtr.p->m_state = TreeNode::TN_PREPARING;

  requestPtr.p->m_outstanding++;

  DihScanTabReq *req = (DihScanTabReq *)signal->getDataPtrSend();
  req->tableId = treeNodePtr.p->m_tableOrIndexId;
  req->schemaTransId = 0;
  req->jamBufferPtr = jamBuffer();

  if (ERROR_INSERTED(17541)) {  // See ERROR_codes.txt
    jam();
    errorInsertFired(treeNodePtr, "DIH_SCAN_TAB_REQ refused");
    DihScanTabRef *ref = (DihScanTabRef *)signal->getDataPtrSend();
    ref->tableId = treeNodePtr.p->m_tableOrIndexId;
    ref->senderData = 1;  // 1 indicates failure, as from DBDIH
    ref->error = DihScanTabRef::ErroneousTableState;
    ref->tableStatus = 0;
    ref->schemaTransId = 0;
  } else {
    EXECUTE_DIRECT_MT(DBDIH, GSN_DIH_SCAN_TAB_REQ, signal,
                      DihScanTabReq::SignalLength, 0);
  }

  DihScanTabConf *conf = (DihScanTabConf *)signal->getDataPtr();
  Uint32 senderData = conf->senderData;
  conf->senderData = treeNodePtr.i;
  /**
   * We need to introduce real-time break here for 2 reasons. The first
   * is that it is required by real-time break rules. We can start an
   * arbitrary number of prepare scans here. So it is necessary to do a
   * real-time break here to ensure that we don't execute for too long
   * without real-time breaks.
   *
   * The second reason is that the caller is looping over the list
   * of tree nodes and so we can't change this list while he is
   * looping over it. So we introduce a real-time break to ensure that
   * the caller only starts up prepare messages and don't actually
   * perform all of them.
   */
  if (senderData == 0) {
    sendSignal(reference(), GSN_DIH_SCAN_TAB_CONF, signal,
               DihScanTabConf::SignalLength, JBB);
    return;
  } else {
    sendSignal(reference(), GSN_DIH_SCAN_TAB_REF, signal,
               DihScanTabRef::SignalLength, JBB);
    return;
  }
}

void Dbspj::execDIH_SCAN_TAB_REF(Signal *signal) {
  jamEntry();
  DihScanTabRef *ref = (DihScanTabRef *)signal->getDataPtr();

  Ptr<TreeNode> treeNodePtr;
  ndbrequire(getGuardedPtr(treeNodePtr, ref->senderData));
  Ptr<Request> requestPtr;
  ndbrequire(m_request_pool.getPtr(requestPtr, treeNodePtr.p->m_requestPtrI));

  ndbrequire(requestPtr.p->isScan());
  ndbrequire(requestPtr.p->m_outstanding >= 1);
  requestPtr.p->m_outstanding -= 1;
  /**
   * ref->error is DBDIH's own code (ErroneousState 0, ErroneousTableState
   * 1), not an NDB error code; 0 would even abort without an error. DBDIH
   * refuses to scan a table that is not active.
   */
  const Uint32 errCode = DbspjErr::NoSuchTable;
  abort(signal, requestPtr, errCode);
  /**
   * As every exec<FOO> handling the request: without it, a REF of the
   * last outstanding prepare left the request waiting for DBTC's scan
   * time-out (S-2).
   */
  checkPrepareComplete(signal, requestPtr);
}

void Dbspj::execDIH_SCAN_TAB_CONF(Signal *signal) {
  jamEntry();
  DihScanTabConf *conf = (DihScanTabConf *)signal->getDataPtr();

  Ptr<TreeNode> treeNodePtr;
  ndbrequire(getGuardedPtr(treeNodePtr, conf->senderData));
  ndbrequire(treeNodePtr.p->m_info == &g_ScanFragOpInfo);

  ScanFragData &data = treeNodePtr.p->m_scanFrag_data;

  Uint32 cookie = conf->scanCookie;
  Uint32 fragCount = conf->fragmentCount;
  Uint32 schema_version_cookie = conf->scanSchemaVersionCookie;

  if (conf->reorgFlag) {
    jam();
    ScanFragReq *dst = reinterpret_cast<ScanFragReq *>(data.m_scanFragReq);
    ScanFragReq::setReorgFlag(dst->requestInfo, ScanFragReq::REORG_NOT_MOVED);
  }

  Ptr<Request> requestPtr;
  ndbrequire(m_request_pool.getPtr(requestPtr, treeNodePtr.p->m_requestPtrI));
  ndbassert(requestPtr.p->m_outstanding > 0);
  requestPtr.p->m_outstanding--;

  TableRecordPtr tablePtr;
  tablePtr.i = treeNodePtr.p->m_tableOrIndexId;
  ptrCheckGuard(tablePtr, c_tabrecFilesize, m_tableRecord);

  /**
   * The first scan of a CTE body scans this worker's share of the
   * fragments of its table (cteRootShareHolds), which can be none. It
   * has no prune key (scanFrag_build).
   */
  const bool cteRootShare =
      (treeNodePtr.p->m_bits & TreeNode::T_CTE_ROOT_SHARE) != 0;
  const Uint32 dihFragCount = fragCount;
  if (treeNodePtr.p->m_bits & TreeNode::T_CONST_PRUNE) {
    jam();
    fragCount = 1;
    if (treeNodePtr.p->m_bits & TreeNode::T_PRUNE_INTERVAL) {
      jam();
      /* One fragment for each raw hash of the fanout interval */
      fragCount = tablePtr.p->m_partition_hash_fanout;
    }
  } else if (cteRootShare) {
    jam();
    fragCount = 0;
    for (Uint32 fragNo = 0; fragNo < dihFragCount; fragNo++) {
      if (cteRootShareHolds(requestPtr.p, fragNo)) {
        fragCount++;
      }
    }
  }
  data.m_fragCount = fragCount;
  data.m_scanCookie = cookie;
  data.m_schema_version_scanCookie = schema_version_cookie;
  data.m_dihScanRegistered = true;

  const Uint32 prunemask = TreeNode::T_PRUNE_PATTERN | TreeNode::T_CONST_PRUNE;
  bool pruned = (treeNodePtr.p->m_bits & prunemask) != 0;

  const bool readBackup =
      (tablePtr.p->m_flags & TableRecord::TR_READ_BACKUP) != 0;

  // Add a skew in the fragment lists such that we don't scan
  // the same subset of frags from all SPJ requests in case of
  // the scan not being 'T_SCAN_PARALLEL'
  const Uint16 fragNoOffs =
      (fragCount == 0)
          ? 0
          : (requestPtr.p->m_rootFragId * requestPtr.p->m_rootFragCnt) %
                fragCount;
  Uint32 err = 0;

  do {
    Ptr<ScanFragHandle> fragPtr;

    /** Allocate & init all 'fragCnt' fragment descriptors */
    {
      Local_ScanFragHandle_list list(m_scanfraghandle_pool, data.m_fragments);

      err = checkTableError(treeNodePtr);
      if (unlikely(err != 0)) {
        jam();
        break;
      }
      if (unlikely(fragCount > dihFragCount)) {
        /**
         * Only an interval can get here: DBDICT keeps the fanout of a
         * table at most its fragment count, and DIH disagrees.
         */
        jam();
        err = DbspjErr::InternalError;
        break;
      }
      Uint32 shareFragNo = 0;  // The next fragment to test for the share
      for (Uint32 i = 0; i < fragCount; i++) {
        Ptr<ScanFragHandle> fragPtr;
        Uint16 fragNo;
        if (cteRootShare) {
          // fragCount counted the fragments of the share: one is left
          while (!cteRootShareHolds(requestPtr.p, shareFragNo)) {
            shareFragNo++;
          }
          fragNo = static_cast<Uint16>(shareFragNo);
          shareFragNo++;
        } else {
          fragNo = (fragNoOffs + i) % fragCount;
        }

        if (!ERROR_INSERTED_CLEAR(17012) &&
            likely(
                m_scanfraghandle_pool.seize(requestPtr.p->m_arena, fragPtr))) {
          jam();
          fragPtr.p->init(fragNo, readBackup);
          fragPtr.p->m_treeNodePtrI = treeNodePtr.i;
          list.addLast(fragPtr);
          insertGuardedPtr(requestPtr, fragPtr);
        } else {
          jam();
          err = DbspjErr::OutOfQueryMemory;
          goto error;
        }
      }
      list.first(fragPtr);  // Needed if T_CONST_PRUNE
    }                       // end 'Alloc scope'

    if (treeNodePtr.p->m_bits & TreeNode::T_CONST_PRUNE) {
      jam();

      // TODO we need a different variant of computeHash here,
      // since m_constPrunePtrI does not contain full primary key
      // but only parts in distribution key

      BuildKeyReq tmp;
      Uint32 tableId = treeNodePtr.p->m_primaryTableId;
      const bool interval =
          (treeNodePtr.p->m_bits & TreeNode::T_PRUNE_INTERVAL) != 0;
      if (interval) {
        jam();
        err = computeBasePartitionHash(signal, tmp, tableId,
                                       data.m_constPrunePtrI);
      } else {
        jam();
        err = computePartitionHash(signal, tmp, tableId, data.m_constPrunePtrI);
      }
      if (unlikely(err != 0)) {
        jam();
        break;
      }

      releaseSection(data.m_constPrunePtrI);
      data.m_constPrunePtrI = RNIL;

      if (!interval) {
        jam();
        err = getNodes(signal, tmp, tableId);
        if (unlikely(err != 0)) {
          jam();
          break;
        }

        fragPtr.p->m_fragId = tmp.fragId;
        fragPtr.p->m_ref = tmp.receiverRef;
        fragPtr.p->m_next_ref = tmp.receiverRef;
        ndbassert(data.m_fragCount == 1);
      } else {
        /**
         * Map the raw hashes H, H + 1, ..., H + fanout - 1 to the
         * fragments of the interval, one handle each, as DBTC does for a
         * root scan with the interval flag (Uint32 addition may wrap,
         * which is fine for hashes). The hash map bucket count is a
         * multiple of the fanout, so they are 'fanout' distinct
         * fragments. The ranges stay on the first handle, shared by all
         * of them (T_PRUNE_INTERVAL in Dbspj.hpp).
         */
        jam();
        const Uint32 firstHash = tmp.hashInfo[1];
        Local_ScanFragHandle_list list(m_scanfraghandle_pool, data.m_fragments);
        Uint32 i = 0;
        for (list.first(fragPtr); !fragPtr.isNull(); list.next(fragPtr)) {
          tmp.hashInfo[1] = firstHash + i;
          err = getNodes(signal, tmp, tableId);
          if (unlikely(err != 0)) {
            jam();
            break;
          }
          fragPtr.p->m_fragId = tmp.fragId;
          fragPtr.p->m_ref = tmp.receiverRef;
          fragPtr.p->m_next_ref = tmp.receiverRef;
          i++;
        }
        if (unlikely(err != 0)) {
          jam();
          break;
        }
        ndbassert(i == data.m_fragCount);
      }
    } else if (fragCount == 1 && !cteRootShare) {
      jam();
      /**
       * This is roughly equivalent to T_CONST_PRUNE
       *   pretend that it is const-pruned
       */
      if (treeNodePtr.p->m_bits & TreeNode::T_PRUNE_PATTERN) {
        jam();
        LocalArenaPool<DataBufferSegment<14>> pool(requestPtr.p->m_arena,
                                                   m_dependency_map_pool);
        Local_pattern_store pattern(pool, data.m_prunePattern);
        pattern.release();
      }
      data.m_constPrunePtrI = RNIL;
      // One fragment: no interval either (fanout tables have more)
      Uint32 clear = TreeNode::T_PRUNE_PATTERN | TreeNode::T_SCAN_PARALLEL |
                     TreeNode::T_PRUNE_INTERVAL;
      treeNodePtr.p->m_bits &= ~clear;
      treeNodePtr.p->m_bits |= TreeNode::T_CONST_PRUNE;

      /**
       * We must get fragPtr.p->m_ref...so set pruned=false
       */
      pruned = false;
    }
    data.m_frags_complete = data.m_fragCount;
    data.m_null_row_outstanding = 0;
    data.m_agg_range_cnt = 0;

    DEB_CTE(("(%u) frags_complete: %u in node: %u",
      instance(), data.m_frags_complete, treeNodePtr.p->m_node_no));

    if (data.m_fragCount == 0) {
      jam();
      // An empty share of a CTE body's first scan: no nodes to ask for
      ndbassert(cteRootShare);
      treeNodePtr.p->m_state = TreeNode::TN_INACTIVE;
    } else if (!pruned) {
      /** Start requesting node info from DIH */
      jam();
      ndbassert(data.m_frags_outstanding == 0);
      data.m_frags_outstanding = data.m_fragCount;
      requestPtr.p->m_outstanding++;

      err = scanFrag_sendDihGetNodesReq(signal, requestPtr, treeNodePtr);
      if (unlikely(err != 0)) {
        jam();
        break;
      }
    } else {
      jam();
      treeNodePtr.p->m_state = TreeNode::TN_INACTIVE;
    }

    ndbassert(err == 0);
    checkPrepareComplete(signal, requestPtr);
    return;
  } while (0);

error:
  jam();
  ndbassert(err != 0);
  abort(signal, requestPtr, err);
  checkBatchComplete(signal, requestPtr);
}

/**
 * Error inserts 17538 and 17539 (ERROR_codes.txt): whether the
 * DIGETNODESREQ of 'fragPtr' in 'list' fails. 'fragCnt' is the number of
 * DIGETNODESREQs sent by this call before it, always 0 with 17539 (one
 * per call). The call is a CONTINUEB round if a fragment before 'fragPtr'
 * was resolved by an earlier call.
 */
bool Dbspj::fiDiGetNodesFails(Local_ScanFragHandle_list &list,
                              Ptr<ScanFragHandle> fragPtr, Uint32 fragCnt) {
  bool continuedRound = false;
  Ptr<ScanFragHandle> prevPtr;
  for (list.first(prevPtr); prevPtr.i != fragPtr.i; list.next(prevPtr)) {
    if (prevPtr.p->m_ref != 0) continuedRound = true;
  }
  if (ERROR_INSERTED(17538)) {
    return fragCnt == 0 && !continuedRound;
  }
  return continuedRound;  // 17539
}

/**
 * Will check the fragment list for fragments which need to
 * get node info to construct 'fragPtr.p->m_ref' from DIH.
 *
 * In order to avoid CPU starvation, or unmanagable huge FragItem[],
 * max MAX_DIH_FRAG_REQS are requested in a single signal.
 * If there are more fragments, we have to repeatable call this
 * function when CONF for the first fragment set is received.
 */
Uint32 Dbspj::scanFrag_sendDihGetNodesReq(Signal *signal,
                                          Ptr<Request> requestPtr,
                                          Ptr<TreeNode> treeNodePtr) {
  jam();
  Uint32 err = 0;
  ScanFragData &data = treeNodePtr.p->m_scanFrag_data;
  Uint32 tableId = treeNodePtr.p->m_tableOrIndexId;
  TableRecordPtr tablePtr;
  Ptr<ScanFragHandle> fragPtr;
  Local_ScanFragHandle_list list(m_scanfraghandle_pool, data.m_fragments);
  tablePtr.i = tableId;
  ptrCheckGuard(tablePtr, c_tabrecFilesize, m_tableRecord);
  Uint32 readAny =
      tablePtr.p->m_flags & TableRecord::TR_FULLY_REPLICATED ? 1 : 0;

  ndbassert(data.m_frags_outstanding > 0);

  Uint32 fragCnt = 0;
  for (list.first(fragPtr); !fragPtr.isNull(); list.next(fragPtr)) {
    jam();
    ndbassert(requestPtr.p->m_outstanding > 0);
    ndbassert(data.m_frags_outstanding > 0);

    if (fragCnt >= DiGetNodesReq::MAX_DIGETNODESREQS ||
        ((ERROR_INSERTED(17131) || ERROR_INSERTED(17539)) && fragCnt >= 1)) {
      jam();
      signal->theData[0] = 3;
      signal->theData[1] = treeNodePtr.i;
      sendSignal(reference(), GSN_CONTINUEB, signal, 2, JBB);
      break;  // to exit
    }

    if (fragPtr.p->m_ref == 0)  // Need GSN_DIGETNODRESREQ
    {
      jam();
      DiGetNodesReq *const req = (DiGetNodesReq *)&signal->theData[0];

      req->tableId = treeNodePtr.p->m_tableOrIndexId;
      req->hashValue = fragPtr.p->m_fragId;
      req->distr_key_indicator = ZTRUE;
      req->scan_indicator = ZTRUE;
      req->anyNode = readAny;
      req->get_next_fragid_indicator = 0;
      req->jamBufferPtr = jamBuffer();

      EXECUTE_DIRECT_MT(DBDIH, GSN_DIGETNODESREQ, signal,
                        DiGetNodesReq::SignalLength, 0);

      if ((ERROR_INSERTED(17538) || ERROR_INSERTED(17539)) &&
          fiDiGetNodesFails(list, fragPtr, fragCnt)) {
        jam();
        errorInsertFired(treeNodePtr, "DIGETNODESREQ fails with 311");
        // As DBDIH reports a failure: DiGetNodesConf::zero = 1, and error
        // code 311 (ZUNDEFINED_FRAGMENT_ERROR) in theData[1]
        signal->theData[0] = 1;
        signal->theData[1] = 311;
      }

      // DBDIH sets theData[0] (DiGetNodesConf::zero) on an error and puts
      // the error code in theData[1], as read by getNodes() (R-6)
      const Uint32 errCode = signal->theData[0] ? signal->theData[1] : 0;

      if (ERROR_INSERTED_CLEAR(17130) && requestPtr.p->m_outstanding == 1) {
        jamEntry();
        data.m_frags_outstanding = 0;
        err = DbspjErr::OutOfSectionMemory;
        break;
      } else if (unlikely(errCode)) {
        jamEntry();
        data.m_frags_outstanding = 0;
        err = errCode;
        break;
      }

      const DiGetNodesConf *conf = (DiGetNodesConf *)&signal->theData[0];
      // if (!errCode)
      {
        /**
         * Get instance key from upper bits except most significant bit which
         * is used reorg moving flag.
         */
        jamEntry();
        /* Node cnt from DIH ignores primary, presumably to fit in 2 bits */
        Uint32 cnt = (conf->reqinfo & 3) + 1;
        Uint32 instanceKey = conf->instanceKey;
        ndbrequire(instanceKey > 0);
        NodeId nodeId = conf->nodes[0];
        if (nodeId != getOwnNodeId() && fragPtr.p->m_readBackup) {
          for (Uint32 i = 1; i < cnt; i++) {
            jam();
            if (conf->nodes[i] == getOwnNodeId()) {
              jam();
              nodeId = getOwnNodeId();
              break;
            }
          }
          if (nodeId != getOwnNodeId()) {
            Uint32 node;
            jam();
            if ((node = check_own_location_domain(&conf->nodes[0], cnt)) != 0) {
              nodeId = node;
            }
          }
        }
        Uint32 instanceNo = getInstanceNo(nodeId, instanceKey);
        Uint32 blockNo = get_query_block_no(nodeId);
        fragPtr.p->m_ref = numberToRef(blockNo, instanceNo, nodeId);
        fragPtr.p->m_next_ref = fragPtr.p->m_ref;
        /**
         * For Fully replicated tables we can change the fragment id to a local
         * fragment as part of DIGETNODESREQ. So set it again here.
         */
        fragPtr.p->m_fragId = conf->fragId;
      }

      fragCnt++;
      ndbassert(data.m_frags_outstanding > 0);
      ndbassert(treeNodePtr.p->m_state != TreeNode::TN_INACTIVE);
      data.m_frags_outstanding--;
    }
  }
  jam();

  if (data.m_frags_outstanding == 0) {
    jam();
    treeNodePtr.p->m_state = TreeNode::TN_INACTIVE;
    requestPtr.p->m_outstanding--;
  }
  return err;
}  // Dbspj::scanFrag_sendDihGetNodesReq

void Dbspj::scanFrag_start(Signal *signal, Ptr<Request> requestPtr,
                           Ptr<TreeNode> treeNodePtr) {
  jam();
  ScanFragData &data = treeNodePtr.p->m_scanFrag_data;
  DEB_CTE(("(%u) scanFrag_start: node=%u T_CTE_SCAN=%d "
           "fragCount=%u, frags_complete: %u",
           instance(), treeNodePtr.p->m_node_no,
           !!(treeNodePtr.p->m_bits & TreeNode::T_CTE_SCAN),
           data.m_fragCount,
           data.m_frags_complete));

  if (treeNodePtr.p->m_bits & TreeNode::T_CTE_ROOT_SHARE) {
    jam();
    /**
     * The first scan of a CTE body was prepared like a child scan, and
     * its fragments are this worker's share (execDIH_SCAN_TAB_CONF).
     * With an empty share there is nothing to scan: the scan never
     * becomes active, and batchComplete() reports the CTE done on this
     * worker once the request is idle.
     */
    ndbassert(treeNodePtr.p->m_state == TreeNode::TN_INACTIVE);
    ndbassert(data.m_frags_complete == data.m_fragCount);
    if (data.m_fragCount == 0) {
      jam();
      return;
    }
    data.m_frags_complete = 0;
  } else {
    ndbassert(data.m_fragCount > 0);
    ndbassert(data.m_frags_complete == 0);
    ndbassert(treeNodePtr.p->m_state == TreeNode::TN_BUILDING);
  }
  ndbassert(data.m_frags_outstanding == 0);
  data.m_frags_not_started = data.m_fragCount;
  treeNodePtr.p->m_state = TreeNode::TN_INACTIVE;

  scanFrag_send(signal, requestPtr, treeNodePtr);
  // Register node which started the scan (reflect client expectations)
  requestPtr.p->m_active_tree_nodes.set(treeNodePtr.p->m_node_no);
}  // Dbspj::scanFrag_start

Uint32 Dbspj::scanFrag_findFrag(Local_ScanFragHandle_list &list,
                                Ptr<ScanFragHandle> &fragPtr, Uint32 fragId) {
  for (list.first(fragPtr); !fragPtr.isNull(); list.next(fragPtr)) {
    jam();
    if (fragPtr.p->m_fragId == fragId) {
      jam();
      return 0;
    }
  }

  return DbspjErr::IndexFragNotFound;
}

/**
 * scanFrag_nullKeyParentRow
 *
 * The key, or the prune key, built from a parent row has a NULL:
 * 'NULL = <column>' never matches, so the parent row adds no range to
 * the scan. An outer-joined aggregate leaf still has to count the parent
 * row once, with a NULL-extended row, and an outer-joined ancestor of an
 * aggregate leaf has to pass the NULL row down to it.
 */
Uint32 Dbspj::scanFrag_nullKeyParentRow(Signal *signal,
                                        Ptr<Request> requestPtr,
                                        Ptr<TreeNode> treeNodePtr,
                                        const RowPtr &rowRef) {
  // Outer join aggregation needs null row for unmatched parent
  if ((treeNodePtr.p->m_bits & TreeNode::T_AGGREGATE_LEAF) &&
      !(treeNodePtr.p->m_bits & TreeNode::T_INNER_JOIN)) {
    jam();
    const Uint32 err =
        sendJoinAggNullRow(signal, requestPtr, treeNodePtr, rowRef);
    if (unlikely(err != 0)) {
      jam();
      return err;
    }
  }
  // Intermediate outer join ancestor: propagate null down to leaf
  if ((treeNodePtr.p->m_bits & TreeNode::T_AGGREGATE_ANCESTOR) &&
      !(treeNodePtr.p->m_bits & TreeNode::T_INNER_JOIN)) {
    jam();
    return propagateNullToAggLeaf(signal, requestPtr, treeNodePtr, rowRef);
  }
  return 0;
}

void Dbspj::scanFrag_parent_row(Signal *signal, Ptr<Request> requestPtr,
                                Ptr<TreeNode> treeNodePtr,
                                const RowPtr &rowRef) {
  jam();
  ndbassert(treeNodePtr.p->m_parentPtrI != RNIL);
  DEBUG("::scanFrag_parent_row"
        << ", node: " << treeNodePtr.p->m_node_no);
  DEB_SCAN_PR(("(%u)DBSPJ scanFrag_parent_row ENTER reqPtrI: %u, node=%u"
               " corr=0x%x state=%u agg_leaf=%u",
               instance(),
               requestPtr.i,
               treeNodePtr.p->m_node_no,
               rowRef.m_src_correlation,
               treeNodePtr.p->m_state,
               !!(treeNodePtr.p->m_bits & TreeNode::T_AGGREGATE_LEAF)));

  Uint32 err;
  ScanFragData &data = treeNodePtr.p->m_scanFrag_data;

  /**
   * Construct range definition,
   *   and if prune pattern enabled
   *   stuff it onto correct scanFrag
   */
  do {
    Ptr<ScanFragHandle> fragPtr;
    Local_ScanFragHandle_list list(m_scanfraghandle_pool, data.m_fragments);
    LocalArenaPool<DataBufferSegment<14>> pool(requestPtr.p->m_arena,
                                               m_dependency_map_pool);

    err = checkTableError(treeNodePtr);
    if (unlikely(err != 0)) {
      jam();
      break;
    }

    /**
     * A prune pattern with T_PRUNE_INTERVAL builds the parent row's base
     * key, and tmp.hashInfo[1] gets its grouped base hash H: the range
     * goes to the fragments of the raw hashes [H, H + fanout), found
     * below once the range is built. (A constant interval keeps its
     * ranges on the first handle, as any scan without a prune pattern.)
     */
    const Uint32 intervalBits =
        TreeNode::T_PRUNE_PATTERN | TreeNode::T_PRUNE_INTERVAL;
    const bool interval =
        (treeNodePtr.p->m_bits & intervalBits) == intervalBits;
    const Uint32 tableId = treeNodePtr.p->m_primaryTableId;
    BuildKeyReq tmp;

    if (treeNodePtr.p->m_bits & TreeNode::T_PRUNE_PATTERN) {
      jam();

      /**
       * TODO: Expand into linear memory instead
       *       of expanding into sections, and then copy
       *       section into linear
       */
      Local_pattern_store pattern(pool, data.m_prunePattern);
      Uint32 pruneKeyPtrI = RNIL;
      bool hasNull;
      err = expand(pruneKeyPtrI, pattern, rowRef, hasNull);
      if (unlikely(err != 0)) {
        jam();
        releaseSection(pruneKeyPtrI);
        break;
      }

      if (unlikely(hasNull)) {
        jam();
        DEBUG("T_PRUNE_PATTERN-key contain NULL values");
        DEB_SCAN_PR(("(%u)DBSPJ scanFrag_parent_row reqPtrI: %u, node=%u "
                     "PRUNE NULL key SKIP corr=0x%x agg_leaf=%u",
                     instance(),
                     requestPtr.i,
                     treeNodePtr.p->m_node_no,
                     rowRef.m_src_correlation,
                     !!(treeNodePtr.p->m_bits & TreeNode::T_AGGREGATE_LEAF)));

        // Ignore this request as 'NULL == <column>' will never give a match
        releaseSection(pruneKeyPtrI);
        /**
         * The prune key columns are key columns too, so the key has the
         * NULL as well: handle it as the NULL key below does, or an outer
         * joined aggregate leaf loses this parent row.
         */
        err = scanFrag_nullKeyParentRow(signal, requestPtr, treeNodePtr,
                                        rowRef);
        if (unlikely(err != 0)) {
          jam();
          break;
        }
        return;  // Bailout, SCANREQ would have returned 0 rows anyway
      }

      if (interval) {
        jam();
        err = computeBasePartitionHash(signal, tmp, tableId, pruneKeyPtrI);
        releaseSection(pruneKeyPtrI);
        if (unlikely(err != 0)) {
          jam();
          break;
        }
        fragPtr.setNull();  // The fragments of the interval, below
      } else {
        jam();
        err = computePartitionHash(signal, tmp, tableId, pruneKeyPtrI);
        releaseSection(pruneKeyPtrI);
        if (unlikely(err != 0)) {
          jam();
          break;
        }

        err = getNodes(signal, tmp, tableId);
        if (unlikely(err != 0)) {
          jam();
          break;
        }

        err = scanFrag_findFrag(list, fragPtr, tmp.fragId);
        if (unlikely(err != 0)) {
          DEBUG_CRASH();
          break;
        }

        /**
         * NOTE: We can get different receiverRef's here
         *       for different keys. E.g during node-recovery where
         *       primary-fragment is switched.
         *
         *       Use latest that we receive
         *
         * TODO: Also double check table-reorg
         */
        fragPtr.p->m_ref = tmp.receiverRef;
        fragPtr.p->m_next_ref = tmp.receiverRef;
      }
    } else {
      jam();
      /**
       * If const prune, or no-prune, store on first fragment,
       * and send to 1 or all resp.
       */
      list.first(fragPtr);
    }

    if (treeNodePtr.p->m_bits & TreeNode::T_KEYINFO_CONSTRUCTED) {
      jam();
      Local_pattern_store pattern(pool, treeNodePtr.p->m_keyPattern);

      /**
       * Test execution terminated due to 'OutOfSectionMemory':
       * - 17060: Fail on scanFrag_parent_row at first call
       * - 17061: Fail on scanFrag_parent_row if 'isLeaf'
       * - 17062: Fail on scanFrag_parent_row if treeNode not root
       * - 17063: Fail on scanFrag_parent_row at a random node of the query tree
       */
      if (ERROR_INSERTED(17060) ||
          (ERROR_INSERTED(17061) && (treeNodePtr.p->isLeaf())) ||
          (ERROR_INSERTED(17062) && (treeNodePtr.p->m_parentPtrI != RNIL)) ||
          (ERROR_INSERTED(17063) && (rand() % 7) == 0)) {
        jam();
        CLEAR_ERROR_INSERT_VALUE;
        g_eventLogger->info(
            "Injecting OutOfSectionMemory error at line %d file %s", __LINE__,
            __FILE__);
        err = DbspjErr::OutOfSectionMemory;
        break;
      }

      bool hasNull = false;
      Uint32 keyPtrI = RNIL;
      err = expand(keyPtrI, pattern, rowRef, hasNull);
      if (unlikely(err != 0)) {
        jam();
        break;
      }
#ifdef DEBUG_CTE_INDEX
      {
        Uint32 keyWords = 0;
        if (keyPtrI != RNIL) {
          SegmentedSectionPtr keyPtr;
          getSection(keyPtr, keyPtrI);
          keyWords = keyPtr.sz;
        }
        DEB_CTE_INDEX((
            "(%u)DBSPJ cte-index parent_row expanded reqPtrI=%u node=%u "
            "corr=0x%x keyPtrI=%u keyWords=%u hasNull=%u aggLeaf=%u "
            "inner=%u",
            instance(),
            requestPtr.i,
            treeNodePtr.p->m_node_no,
            rowRef.m_src_correlation,
            keyPtrI,
            keyWords,
            hasNull ? 1 : 0,
            (treeNodePtr.p->m_bits & TreeNode::T_AGGREGATE_LEAF) ? 1 : 0,
            (treeNodePtr.p->m_bits & TreeNode::T_INNER_JOIN) ? 1 : 0));
      }
#endif
      if (hasNull) {
        jam();
        DEBUG("Key contain NULL values, ignoring it");
        DEB_MATCH(("(%u)DBSPJ scanFrag_parent_row: hasNull key for "
                   "reqPtrI: %u, treeNode=%u corr=0x%x AGG_LEAF=%u INNER=%u",
                   instance(),
                   requestPtr.i,
                   treeNodePtr.p->m_node_no,
                   rowRef.m_src_correlation,
                   !!(treeNodePtr.p->m_bits & TreeNode::T_AGGREGATE_LEAF),
                   !!(treeNodePtr.p->m_bits & TreeNode::T_INNER_JOIN)));
        ndbassert((treeNodePtr.p->m_bits & TreeNode::T_ONE_SHOT) == 0);
        // Ignore this request as 'NULL == <column>' will never give a match
        releaseSection(keyPtrI);
        err = scanFrag_nullKeyParentRow(signal, requestPtr, treeNodePtr,
                                        rowRef);
        if (unlikely(err != 0)) {
          jam();
          break;
        }
        return;  // Bailout, SCANREQ would have returned 0 rows anyway
      }
      Uint32 fixupCorr = rowRef.m_src_correlation;
      // For outer join agg leaf: use sequential range_no so match bits
      // stay within the allocated bitmask capacity and align with the
      // sequential iteration during null row injection.
      if ((treeNodePtr.p->m_bits & TreeNode::T_AGGREGATE_LEAF) &&
          !(treeNodePtr.p->m_bits & TreeNode::T_INNER_JOIN)) {
        jam();
        ScanFragData &data = treeNodePtr.p->m_scanFrag_data;
        Uint32 range_idx = data.m_agg_range_cnt++;
        fixupCorr = range_idx;

        // Record parent correlation in range_no order for NULL injection.
        // handleAggLeafScanComplete needs to iterate parent rows in the
        // same order as range_no assignment, but the parent's row buffer
        // (COLLECTION_MAP) iterates in hash order, not insertion order.
        if (data.m_agg_range_corrs == nullptr) {
          data.m_agg_range_corrs = (Uint32 *)lc_ndbd_pool_malloc(
              MaxCorrelationId * sizeof(Uint32),
              RG_QUERY_MEMORY, getThreadId(), false);
          if (unlikely(data.m_agg_range_corrs == nullptr)) {
            jam();
            err = DbspjErr::OutOfQueryMemory;
            break;
          }
        }
        ndbrequire(range_idx < MaxCorrelationId);
        data.m_agg_range_corrs[range_idx] = rowRef.m_src_correlation;
      }
      DEB_MATCH(("(%u)DBSPJ scanFrag_parent_row: reqPtrI: %u, node=%u"
                 " corrVal=0x%x fixupCorr=0x%x interval=%u",
                 instance(),
                 requestPtr.i,
                 treeNodePtr.p->m_node_no,
                 rowRef.m_src_correlation,
                 fixupCorr,
                 interval ? 1 : 0));
      scanFrag_fixupBound(keyPtrI, fixupCorr);

      if (!interval) {
        jam();
        err = scanFrag_appendRange(requestPtr, treeNodePtr, fragPtr, keyPtrI,
                                   rowRef);
      } else {
        jam();
        /**
         * The rows of the parent row's base key are in the fragments of
         * the raw hashes [H, H + fanout): each gets a copy of the range,
         * with the same correlation (or aggregation range number), and
         * of the parameters. As for a constant interval
         * (execDIH_SCAN_TAB_CONF) and for the interval of a root scan
         * (DBTC), the hash map bucket count is a multiple of the fanout,
         * so these are 'fanout' distinct fragments. Parent rows whose
         * intervals overlap add ranges to the same handles, as two
         * parent rows of one fragment do without fanout.
         */
        TableRecordPtr tablePtr;
        tablePtr.i = treeNodePtr.p->m_tableOrIndexId;
        ptrCheckGuard(tablePtr, c_tabrecFilesize, m_tableRecord);
        const Uint32 fanout = tablePtr.p->m_partition_hash_fanout;
        const Uint32 firstHash = tmp.hashInfo[1];
        for (Uint32 i = 0; i < fanout; i++) {
          jam();
          /**
           * 17542: OutOfSectionMemory after the range went to the first
           * fragment of the interval, so one handle holds a copy of it
           * when the request is aborted.
           */
          if (i == 1 && ERROR_INSERTED(17542)) {
            jam();
            CLEAR_ERROR_INSERT_VALUE;
            g_eventLogger->info(
                "Injecting OutOfSectionMemory error at line %d file %s",
                __LINE__, __FILE__);
            err = DbspjErr::OutOfSectionMemory;
            break;
          }
          tmp.hashInfo[1] = firstHash + i;  // May wrap, fine for hashes
          err = getNodes(signal, tmp, tableId);
          if (unlikely(err != 0)) {
            jam();
            break;
          }
          err = scanFrag_findFrag(list, fragPtr, tmp.fragId);
          if (unlikely(err != 0)) {
            DEBUG_CRASH();
            break;
          }
          // Latest receiverRef, as for a prune key without the interval
          fragPtr.p->m_ref = tmp.receiverRef;
          fragPtr.p->m_next_ref = tmp.receiverRef;
          err = scanFrag_appendRange(requestPtr, treeNodePtr, fragPtr,
                                     keyPtrI, rowRef);
          if (unlikely(err != 0)) {
            jam();
            break;
          }
        }
      }
      releaseSection(keyPtrI);
      if (unlikely(err != 0)) {
        jam();
        break;
      }
    } else {
      jam();
      // Fixed key...fix later...
      ndbabort();
    }

    if (treeNodePtr.p->m_bits & TreeNode::T_ONE_SHOT) {
      jam();
      /**
       * We being a T_ONE_SHOT means that we're only be called
       *   with parent_row once, i.e batch is complete
       */
      scanFrag_parent_batch_complete(signal, requestPtr, treeNodePtr);
    }

    return;
  } while (0);

  ndbrequire(err);
  jam();
  abort(signal, requestPtr, err);
}

/**
 * scanFrag_appendRange
 *
 * Append a copy of the range 'keyPtrI', built from the parent row
 * 'rowRef', to the ranges of 'fragPtr', and the parameters built from
 * 'rowRef' to its parameters (T_ATTRINFO_CONSTRUCTED). The range of a
 * prune interval goes to the handle of each fragment of the interval
 * (scanFrag_parent_row), so every handle owns its own copies, which
 * scanFrag_release_rangekeys / scanFrag_cleanup release. 'keyPtrI' stays
 * with the caller.
 */
Uint32 Dbspj::scanFrag_appendRange(Ptr<Request> requestPtr,
                                   Ptr<TreeNode> treeNodePtr,
                                   Ptr<ScanFragHandle> fragPtr,
                                   Uint32 keyPtrI, const RowPtr &rowRef) {
  SectionReader key(keyPtrI, getSectionSegmentPool());
  DEB_CTE_INDEX((
      "(%u)DBSPJ cte-index parent_row fixed reqPtrI=%u node=%u "
      "corr=0x%x keyWords=%u rangeCntBefore=%u frag=%u",
      instance(),
      requestPtr.i,
      treeNodePtr.p->m_node_no,
      rowRef.m_src_correlation,
      key.getSize(),
      fragPtr.p->m_rangeCnt,
      fragPtr.p->m_fragId));
  Uint32 err =
      appendReaderToSection(fragPtr.p->m_rangePtrI, key, key.getSize());
  fragPtr.p->m_rangeCnt++;
  DEB_CTE_INDEX((
      "(%u)DBSPJ cte-index parent_row stored reqPtrI=%u node=%u "
      "rangeCntAfter=%u rangePtrI=%u err=%u",
      instance(),
      requestPtr.i,
      treeNodePtr.p->m_node_no,
      fragPtr.p->m_rangeCnt,
      fragPtr.p->m_rangePtrI,
      err));
  if (unlikely(err != 0)) {
    jam();
    return err;
  }

  if (treeNodePtr.p->m_bits & TreeNode::T_ATTRINFO_CONSTRUCTED) {
    jam();
    // Append to fragPtr's parameter set
    // Build with the 'attrParamPattern' applied to the parent rowRef
    DEBUG("parent_row w/ T_ATTRINFO_CONSTRUCTED");
    Uint32 paramPtrI = fragPtr.p->m_paramPtrI;
    Uint32 org_size = 0;
    if (paramPtrI != RNIL) {
      // Get current end of parameter section
      SegmentedSectionPtr ptr;
      getSection(ptr, paramPtrI);
      org_size = ptr.sz;
    }
    Uint32 paramLen = 0;  // Set paramLen after it has been expanded
    if (unlikely(!appendToSection(paramPtrI, &paramLen, 1))) {
      jam();
      return DbspjErr::OutOfSectionMemory;
    }
    // The handle owns the section from here, also if expand() fails
    fragPtr.p->m_paramPtrI = paramPtrI;
    bool hasNull = false;
    LocalArenaPool<DataBufferSegment<14>> pool(requestPtr.p->m_arena,
                                               m_dependency_map_pool);
    Local_pattern_store pattern(pool, treeNodePtr.p->m_attrParamPattern);
    err = expand(paramPtrI, pattern, rowRef, hasNull,
                 true /* addTableMeta for linked attr params */);
    fragPtr.p->m_paramPtrI = paramPtrI;
    if (unlikely(err != 0)) {
      jam();
      return err;
    }

    /**
     * Set size of this parameter. Note that parameter 'isNull' is OK.
     */
    Uint32 paramWords = 0;
    {
      SegmentedSectionPtr ptr;
      getSection(ptr, paramPtrI);
      paramWords = ptr.sz;
      paramLen = ptr.sz - org_size;
    }
    writeToSection(paramPtrI, org_size, &paramLen, 1);

    /* The request of this fragment will have the scan's own attribute
     * information and these blocks (scanFrag_send).  Stop here when that
     * is more than DBTUP takes (MaxScanAttrInfoWords). */
    Uint32 programWords = 0;
    if (treeNodePtr.p->m_send.m_attrInfoPtrI != RNIL) {
      SegmentedSectionPtr attrInfoPtr;
      getSection(attrInfoPtr, treeNodePtr.p->m_send.m_attrInfoPtrI);
      programWords = attrInfoPtr.sz;
    }
    if (unlikely(programWords + paramWords >= MaxScanAttrInfoWords)) {
      jam();
      return ScanAttrInfoTooLongError;
    }
  }
  return 0;
}

void Dbspj::scanFrag_fixupBound(Uint32 ptrI, Uint32 corrVal) {
  /**
   * Index bounds...need special tender and care...
   *
   * 1) Set #bound no, bound-size, and renumber attributes
   */
  SectionReader r0(ptrI, getSectionSegmentPool());
  const Uint32 boundsz = r0.getSize();
  DEB_CTE_INDEX(("(%u)DBSPJ cte-index fixupBound begin ptrI=%u "
                 "boundsz=%u corrVal=0x%x",
                 instance(), ptrI, boundsz, corrVal));

  Uint32 tmp;
  ndbrequire(r0.peekWord(&tmp));
#ifdef DEBUG_CTE_INDEX
  const Uint32 firstWordBefore = tmp;
#endif
  ndbassert((corrVal & 0xFFFF) < MaxCorrelationId);
  tmp |= (boundsz << 16) | ((corrVal & 0xFFF) << 4);
  ndbrequire(r0.updateWord(tmp));
  DEB_CTE_INDEX(("(%u)DBSPJ cte-index fixupBound firstWord "
                 "before=0x%x after=0x%x",
                 instance(), firstWordBefore, tmp));
  // Renumber attribute ids in bound entries.
  // Each entry is: BoundType(1) + AttributeHeader(1) + Data(len32).
  // For EQ bounds (BoundEQ=4), one entry per column → id advances.
  // For range bounds, lower (BoundLE=0/BoundLT=1) advances id; an
  // upper (BoundGE=2/BoundGT=3) reuses the preceding id ONLY when the
  // preceding entry was a lower for the same column (the low+high pair
  // shape).  An upper-only tail (EQ,...,EQ,upper — e.g. a child bound
  // `col <= const` after the equality join-key prefix) has no
  // preceding lower and must advance to its own column id; the old
  // unconditional `id - 1` stamped it with the previous column's id,
  // producing conflicting bounds on that column.
  Uint32 boundType;
  ndbrequire(r0.peekWord(&boundType));
  ndbrequire(r0.step(1));  // Skip first BoundType

  Uint32 id = 0;
  Uint32 len32;
  bool prevWasLower = false;
  do {
    // BoundLE=0, BoundLT=1 (lower), BoundGE=2, BoundGT=3 (upper), BoundEQ=4
    Uint32 thisId;
    bool isUpperBound = (boundType == 2 || boundType == 3);
    if (isUpperBound && prevWasLower) {
      ndbassert(id > 0);
      thisId = id - 1;  // Second half of a low+high pair on one column
    } else {
      thisId = id++;    // Advance to next column
    }
    prevWasLower = (boundType == 0 || boundType == 1);

    ndbrequire(r0.peekWord(&tmp));
    AttributeHeader ah(tmp);
    const Uint32 len = ah.getByteSize();
    AttributeHeader::init(&tmp, thisId, len);
    ndbrequire(r0.updateWord(tmp));
    DEB_CTE_INDEX(("(%u)DBSPJ cte-index fixupBound entry "
                   "boundType=%u oldAh=0x%x oldAttr=%u len=%u newAttr=%u",
                   instance(), boundType, ah.m_value,
                   AttributeHeader::getAttributeId(ah.m_value), len, thisId));
    len32 = (len + 3) >> 2;
    // Step past data to next BoundType, and read it
    if (!r0.step(1 + len32)) break;  // Past AttributeHeader + data
    ndbrequire(r0.peekWord(&boundType));
    // Step past the BoundType word
  } while (r0.step(1));
}

void Dbspj::scanFrag_parent_batch_complete(Signal *signal,
                                           Ptr<Request> requestPtr,
                                           Ptr<TreeNode> treeNodePtr) {
  jam();
  ndbassert(treeNodePtr.p->m_parentPtrI != RNIL);

  DEB_CTE(("(%u) scanFrag_parent_batch_complete node: %u",
    instance(), treeNodePtr.p->m_node_no));

  ScanFragData &data = treeNodePtr.p->m_scanFrag_data;

  /**
   * If there are outstanding JOIN_AGG_NULL_ROW_REQ operations for this
   * scan node, defer the restart. Restarting now would reset
   * m_frags_complete to 0, and when the NULL_ROW_CONFs arrive, the
   * CONF handler could prematurely re-set the completed_tree_nodes bit,
   * causing an assert failure when the restarted scan's SCAN_FRAGCONFs
   * arrive.
   *
   * The restart is triggered from execJOIN_AGG_NULL_ROW_CONF when
   * m_null_row_outstanding reaches 0.
   */
  if (data.m_null_row_outstanding > 0) {
    jam();
    jamDataDebug(data.m_null_row_outstanding);
    treeNodePtr.p->m_bits |= TreeNode::T_NULL_ROW_DEFERRED_RESTART;
    DEB_MATCH(("(%u)DBSPJ scanFrag_parent_batch_complete: node=%u "
               "deferred restart, %u null rows outstanding",
               instance(),
               treeNodePtr.p->m_node_no,
               data.m_null_row_outstanding));
    return;
  }

  ndbassert(treeNodePtr.p->m_state == TreeNode::TN_INACTIVE);
  ndbassert(data.m_frags_complete == data.m_fragCount);

  /**
   * Update the fragments 'm_state' and the aggregated TreeNode::m_frag_*
   * counters to reflect which fragments we should now start scanning.
   * NOTE: 'm_state' is not maintained if all 'complete' - node becomes
   * inactive
   */
  {
    Local_ScanFragHandle_list list(m_scanfraghandle_pool, data.m_fragments);
    Ptr<ScanFragHandle> fragPtr;
    list.first(fragPtr);
    data.m_frags_complete = 0;

    if ((treeNodePtr.p->m_bits & TreeNode::T_PRUNE_PATTERN) == 0) {
      /* No pruning, first fragment in list contains any range info */
      if (fragPtr.p->m_rangePtrI != RNIL) {
        /* All fragments to be scanned with range info */
        while (!fragPtr.isNull()) {
          ndbassert(fragPtr.p->m_state == ScanFragHandle::SFH_NOT_STARTED ||
                    fragPtr.p->m_state == ScanFragHandle::SFH_COMPLETE);
          fragPtr.p->m_state = ScanFragHandle::SFH_NOT_STARTED;
          list.next(fragPtr);
        }
      } else {
        /* No range info therefore empty result set. */
        jam();
        data.m_frags_complete = data.m_fragCount;
      }
    } else {
      /* Per fragment pruning, mark and count pruned-out
       * (rangeless) fragments as completed
       */
      while (!fragPtr.isNull()) {
        fragPtr.p->m_state = ScanFragHandle::SFH_NOT_STARTED;
        if (fragPtr.p->m_rangePtrI == RNIL) {
          jam();
          /**
           * This is a pruned scan, so we only scan those fragments that
           * some distribution key hashed to.
           */
          fragPtr.p->m_state = ScanFragHandle::SFH_COMPLETE;
          data.m_frags_complete++;
        }
        list.next(fragPtr);
      }
    }
    data.m_frags_not_started = data.m_fragCount - data.m_frags_complete;
  }

  if (data.m_frags_complete == data.m_fragCount) {
    jam();
    /**
     * No keys was produced...
     */
    return;
  }

  /**
   * When parent's batch is complete, we send our batch
   */
  scanFrag_send(signal, requestPtr, treeNodePtr);
}

/**
 * scanFrag_getBatchSize()
 *
 * Estimate how many more rows we may fetch into the available client batch
 * buffers, given the configured 'bytes' and 'rows' available. We are also
 * limited by the 12-bit correlation id range. Note that some 'bytes', 'rows'
 * and 'correlationIds' may already have been used up as reflected in 'data'.
 *
 * The collected 'record size'-statistic is used to estimate how many 'rows'
 * we may fit in the available batch bytes. The most restrictive limitation
 * of 'bytes', 'rows' and 'correlationId' is used to calculate the 'BatchSize'
 * we may use
 *
 * Sets the remaining 'available' bytes/rows upon return.
 */
Uint32 Dbspj::scanFrag_getBatchSize(Ptr<TreeNode> treeNodePtr,
                                    Uint32 &availableBatchBytes,
                                    Uint32 &availableBatchRows) {
  jam();
  const ScanFragData &data = treeNodePtr.p->m_scanFrag_data;
  const ScanFragReq *org =
      reinterpret_cast<const ScanFragReq *>(data.m_scanFragReq);

  /**
   * Available 'Batch Rows' is limited both by the max specified
   * batch size, and by the correlation ids left in this batch
   * (scanFrag_corrIdLimit): for any node being a parent node the
   * 12-bit parent correlation ids, for a leaf whose rows go to the API
   * the ids below MaxLeafCorrelationId.  Every fragment request of a
   * batch takes its quota of ids however few rows it returns, so a leaf
   * that started its fragments over several rounds of one batch could
   * hand the API ids of 0x8000 and more (TPC-H Q13 pushed by MySQL:
   * the NdbResultStream::buildResultCorrelations assert).
   */
  availableBatchRows = org->batch_size_rows - data.m_totalRows;
  const Uint32 corrIdLimit = scanFrag_corrIdLimit(treeNodePtr);
  if (corrIdLimit != 0) {
    const Uint32 availableCorrIds = (data.m_corrIdStart < corrIdLimit)
                                        ? (corrIdLimit - data.m_corrIdStart)
                                        : 0;
    availableBatchRows = MIN(availableBatchRows, availableCorrIds);
  }
  availableBatchBytes = org->batch_size_bytes - data.m_totalBytes;

  /**
   * Number of rows in batch could effectively be limited by
   * the 'bytes' limit being exhausted first.
   */
  Uint32 batchSizeRows = availableBatchRows;
  if (data.m_recSizeStat.isValid()) {
    const double estmRecSize = data.m_recSizeStat.getUpperEstimate();
    const Uint32 batchLimitedByBytes = availableBatchBytes / estmRecSize;
    if (batchSizeRows > batchLimitedByBytes)
      batchSizeRows = batchLimitedByBytes;
  }
  return batchSizeRows;
}

/**
 * The correlation ids the rows of a scan may take in one batch, from
 * corrIdStart 0: MaxCorrelationId for a parent node (its ids are the
 * 12-bit parent ids of its children's rows), MaxLeafCorrelationId for a
 * leaf whose rows go to the API.  0, no limit, for a leaf whose rows
 * stay in the data node: an aggregation leaf (fed to its aggregation in
 * DBLQH) and a CTE materialization scan (fed to the CTE's state); no
 * API receives their ids.
 */
Uint32 Dbspj::scanFrag_corrIdLimit(Ptr<TreeNode> treeNodePtr) const {
  if (!treeNodePtr.p->isLeaf()) {
    return MaxCorrelationId;
  }
  if (treeNodePtr.p->m_bits &
      (TreeNode::T_AGGREGATE_LEAF | TreeNode::T_CTE_SCAN)) {
    return 0;
  }
  return MaxLeafCorrelationId;
}

/**
 * scanFrag_parallelism()
 *
 * Calculate the fragment parallelism to be used in the next scan
 * when the estimated number of 'batchSizeRows' can be returned to the
 * client side.
 * Use scanFrag_getBatchSize() to calculate 'batchSizeRows'.
 *
 * Return parallelism = 0 if parallelism could not be estimated.
 */
Uint32 Dbspj::scanFrag_parallelism(Ptr<Request> requestPtr,
                                   Ptr<TreeNode> treeNodePtr,
                                   Uint32 batchSizeRows) {
  jam();
  ndbassert(batchSizeRows > 0);
  if (unlikely(batchSizeRows == 0)) {  // Should not happen
    jam();
    return 0;
  }
  const ScanFragData &data = treeNodePtr.p->m_scanFrag_data;

  const Uint32 frags_not_complete = data.m_fragCount - data.m_frags_complete;
  const Uint32 maxParallelism = MIN(batchSizeRows, frags_not_complete);
  const Uint32 minParallelism =
      MIN(requestPtr.p->m_rootFragCnt, maxParallelism);

  if (data.m_fixedParallelism != 0) {
    /**
     * RonDB: the API asked for parallel scans, and this is the request's
     * share of them (scanFrag_build). It goes before T_SCAN_PARALLEL: a
     * root scan with more fragments than the share scans them a share at
     * a time.
     * The estimate below keeps a scan whose rows go on to a child at one
     * fragment when the keys of a batch select more rows than the batch
     * takes, and its children then wait for one fragment at a time.
     *
     * The share is a limit, and nothing goes above it: a scan pruned to a
     * partition hash fanout interval (T_PRUNE_INTERVAL), which without
     * the parallel scans asked for starts at least one whole interval
     * (below), reads the interval a share at a time when the share is
     * smaller than the fanout.
     */
    jam();
    Uint32 share = data.m_fixedParallelism;
    if (treeNodePtr.p->m_cteId != RNIL) {
      /* A scan of a CTE body: the bodies the request runs now divide
       * the share. */
      jam();
      share = cteBodyParallelScansShare(requestPtr.p, share);
    }
    return MIN(share, maxParallelism);
  }
  /**
   * A dynamic first match leaf (dynamic_first_match_plan.md) sends its
   * later round to all the fragments left at once: scanFrag_send() starts
   * each batch on one fragment, and its later rounds must be sent in
   * scanFrag_execSCAN_FRAGCONF, in the batch, where the batch's range
   * count is still known (scanFrag_execSCAN_NEXTREQ resets it).
   */
  if ((treeNodePtr.p->m_bits & TreeNode::T_SCAN_PARALLEL) ||
      isDynamicFirstMatchLeaf(treeNodePtr.p)) {
    jam();
    return maxParallelism;
  }
  if (!data.m_recsPrKeyStat.isValid()) {
    jam();
    if (treeNodePtr.p->m_bits & TreeNode::T_PRUNE_INTERVAL) {
      /**
       * RonDB: a scan pruned to the fragments of a partition hash fanout
       * interval (T_PRUNE_INTERVAL) starts, without statistics, at least
       * one whole interval. The rows of one base key are spread over the
       * 'fanout' fragments of its interval so that they can be read in
       * parallel. Starting fewer, as m_rootFragCnt gives when the root is
       * a lookup or is pruned to one fragment, reads them one round after
       * the other: two rounds of half the rows for a fanout of 2, which is
       * slower than one fragment holding all of them. The statistics,
       * valid after the first fragment completes, decide the later rounds
       * as for any scan.
       */
      jam();
      TableRecordPtr tablePtr;
      tablePtr.i = treeNodePtr.p->m_tableOrIndexId;
      ptrCheckGuard(tablePtr, c_tabrecFilesize, m_tableRecord);
      const Uint32 fanout = tablePtr.p->m_partition_hash_fanout;
      return MIN(MAX(minParallelism, fanout), maxParallelism);
    }
    return minParallelism;
  }

  /**
   * We usually use 'Record Pr Key' fanout statistics from previous runs
   * of this operation to estimate a parallelism for the fragment scans.
   *
   * Upper 95% percentile of estimated rows to be returned is calculated
   * and transformed into 'parallelism', given the available batch size.
   * Note that we prefer erring with a too low parallelism, as we else
   * would have to send more NEXTREQs to the fragment which didn't
   * complete in this round. (Which would have been more costly)
   */
  const double estmRecsPrKey = data.m_recsPrKeyStat.getUpperEstimate();
  const Uint32 estmRowsSelected =
      MAX(static_cast<Uint32>(data.m_keysToSend * estmRecsPrKey), 1);
  Uint32 parallelism =
      (batchSizeRows * data.m_frags_not_started) / estmRowsSelected;

  if (parallelism < minParallelism) {
    parallelism = minParallelism;
  } else if (parallelism >= maxParallelism) {
    parallelism = maxParallelism;
  } else if (maxParallelism % parallelism != 0) {
    /**
     * Set parallelism such that we can expect to have similar
     * parallelism in each batch. For example if there are 8 remaining
     * fragments, then we should fetch 2 times 4 fragments rather than
     * 7+1.
     * Note this this might result in 'parallelism < minParallelism'.
     * minParallelism is not a hard limit though, so it is OK
     */
    const Uint32 roundTrips = 1 + (maxParallelism / parallelism);
    parallelism = (maxParallelism + roundTrips - 1) / roundTrips;
  }

  /**
   * Parallelism must be increased if we otherwise would be limited
   * by the MAX_PARALLEL_OP_PER_SCAN_SPJ limitation in the SCAN_FRAGREQs
   */
  const ScanFragReq *req =
      reinterpret_cast<const ScanFragReq *>(data.m_scanFragReq);
  const Uint32 availableBatchRows = req->batch_size_rows - data.m_totalRows;

  ndbrequire(availableBatchRows >= batchSizeRows);
  if ((availableBatchRows / parallelism) > MAX_PARALLEL_OP_PER_SCAN_SPJ) {
    jam();
    parallelism = MIN((availableBatchRows + MAX_PARALLEL_OP_PER_SCAN_SPJ - 1) /
                          MAX_PARALLEL_OP_PER_SCAN_SPJ,
                      data.m_frags_not_started);
  }

  return parallelism;
}  // scanFrag_parallelism

/**
 * Estimate how many keys we can supply in a REQuest to the treeNode branch
 * before overflowing the available batch buffer space in any of the
 * (child-) treenodes in the branch. For non pruned scans we asssume that
 *  fragments scan requests are sent to all of the fragments.
 */
double Dbspj::estmMaxKeys(Ptr<Request> requestPtr, Ptr<TreeNode> treeNodePtr,
                          double fanout) {
  double maxKeys = 99999.99;

  if (treeNodePtr.p->isScan()) {
    /**
     * Multiply the fanout with 'records pr key' estimate for this treeNode.
     * Note that for a lookup the 'records pr key' is assumed to be 1::1.
     * (It can be lower, we do not collect that statistic (yet) though)
     */
    const ScanFragData &data = treeNodePtr.p->m_scanFrag_data;
    if (data.m_recsPrKeyStat.isValid()) {
      if (treeNodePtr.p->isLeaf())
        fanout *= data.m_recsPrKeyStat.getUpperEstimate();
      else
        fanout *= data.m_recsPrKeyStat.getMean();
    }
    /**
     * Fanout statistics is pr. fragment we scan. Without a prune pattern
     * every key goes to all m_fragCount fragments: 1 for a const prune,
     * the fanout for a const interval. With a prune pattern a key goes
     * to one fragment, or to the fanout fragments of its interval.
     */
    if ((treeNodePtr.p->m_bits & TreeNode::T_PRUNE_PATTERN) == 0) {
      fanout *= data.m_fragCount;
    } else if (treeNodePtr.p->m_bits & TreeNode::T_PRUNE_INTERVAL) {
      TableRecordPtr tablePtr;
      tablePtr.i = treeNodePtr.p->m_tableOrIndexId;
      ptrCheckGuard(tablePtr, c_tabrecFilesize, m_tableRecord);
      fanout *= tablePtr.p->m_partition_hash_fanout;
    }

    Uint32 availableBatchRows, availableBatchBytes;  // Unused
    const Uint32 batchRows = scanFrag_getBatchSize(
        treeNodePtr, availableBatchBytes, availableBatchRows);
    maxKeys = static_cast<double>(batchRows) / fanout;
  }

  LocalArenaPool<DataBufferSegment<14>> pool(requestPtr.p->m_arena,
                                             m_dependency_map_pool);
  Local_dependency_map const childList(pool, treeNodePtr.p->m_child_nodes);
  Dependency_map::ConstDataBufferIterator it;
  for (childList.first(it); !it.isNull(); childList.next(it)) {
    jam();
    Ptr<TreeNode> childPtr;
    ndbrequire(m_treenode_pool.getPtr(childPtr, *it.data));

    const double estmKeys = estmMaxKeys(requestPtr, childPtr, fanout);
    if (estmKeys < maxKeys) maxKeys = estmKeys;
  }
  return maxKeys;
}

void Dbspj::scanFrag_send(Signal *signal, Ptr<Request> requestPtr,
                          Ptr<TreeNode> treeNodePtr) {
  jam();
  ndbassert(treeNodePtr.p->m_state == TreeNode::TN_INACTIVE);
  ScanFragData &data = treeNodePtr.p->m_scanFrag_data;
  ndbassert(data.m_frags_outstanding == 0);
  ndbassert(data.m_frags_not_started ==
            (data.m_fragCount - data.m_frags_complete));

  /**
   * Sum up the total number of key ranges to request rows from when
   * scanning all the fragments we are going to retrieve rows from.
   * Later used together with the 'RecsPrKey' statistis to estimate number
   * of rows to be returned.
   */
  {
    /**
     * Only a prune pattern gives each fragment its own ranges. A const
     * prune (one fragment) or a const interval keeps them on the first.
     */
    const bool pruned =
        (treeNodePtr.p->m_bits & TreeNode::T_PRUNE_PATTERN) != 0;

    Local_ScanFragHandle_list list(m_scanfraghandle_pool, data.m_fragments);
    Ptr<ScanFragHandle> fragPtr;
    list.first(fragPtr);

    Uint32 keysToSend = 0;
    if (!pruned) {
      /**
       * if not 'pruned', keyInfo is only set in first fragPtr,
       *   even if it is valid for all of them. (save some mem.)
       */
      keysToSend = fragPtr.p->m_rangeCnt * data.m_frags_not_started;
    } else  // Sum the total pruned scan keys to be sent
    {
      while (!fragPtr.isNull()) {
        keysToSend += fragPtr.p->m_rangeCnt;
        list.next(fragPtr);
      }
    }
    data.m_keysToSend = keysToSend;
  }

  data.m_rows_received = 0;
  data.m_rows_expecting = 0;

  Uint32 availableBatchRows, availableBatchBytes;
  const Uint32 batchRows = scanFrag_getBatchSize(
      treeNodePtr, availableBatchBytes, availableBatchRows);

  // No batch buffer left
  if (unlikely(batchRows == 0)) {
    jam();
    DEB_CTE(("(%u) scanFrag_send: node=%u "
             "batchRows=0 — SKIP",
             instance(), treeNodePtr.p->m_node_no));
    return;
  }
  data.m_parallelism = scanFrag_parallelism(requestPtr, treeNodePtr, batchRows);

  if (unlikely(data.m_parallelism == 0)) {
    jam();
    DEB_CTE(("(%u) scanFrag_send: node=%u "
             "parallelism=0 batchRows=%u "
             "frags_not_started=%u — SKIP",
             instance(), treeNodePtr.p->m_node_no,
             batchRows,
             data.m_frags_not_started));
    return;
  }

  /**
   * Dynamic first match (dynamic_first_match_plan.md, D2): the first round
   * of a batch goes to one fragment. When it has closed,
   * scanFrag_execSCAN_FRAGCONF takes the keys it matched out of the key
   * set (removeMatchedKeys) and sends the others to the fragments left.
   */
  if (isDynamicFirstMatchLeaf(treeNodePtr.p) &&
      data.m_frags_not_started > 1) {
    jam();
    data.m_parallelism = 1;
    data.m_statDfmBatches++;
  }

  // Cap batchSize-rows to avoid exceeding MAX_PARALLEL_OP_PER_SCAN_SPJ
  const Uint32 bs_rows =
      MIN(availableBatchRows / data.m_parallelism,
          MAX_PARALLEL_OP_PER_SCAN_SPJ);
  const Uint32 bs_bytes = availableBatchBytes / data.m_parallelism;
  ndbassert(bs_rows > 0);
  ndbassert(bs_bytes > 0);

#ifdef DEBUG_SCAN_FRAGREQ
  DEBUG("::scanFrag_send(), starting fragment scan with parallelism="
        << data.m_parallelism);
#endif

  Uint32 err = 0;
  Uint32 frags_started =
      scanFrag_send(signal, requestPtr, treeNodePtr, data.m_parallelism,
                    bs_bytes, bs_rows, err);

  /**
   * scanFrag_send might fail to send (errors?):
   * Check that we really did send something before
   * updating outstanding & active.
   */
  if (likely(frags_started > 0)) {
    jam();
    ndbrequire(static_cast<Uint32>(data.m_frags_outstanding +
                                   data.m_frags_complete) <= data.m_fragCount);

    data.m_batch_chunks = 1;
    data.m_statStarts++;
    INC_CNT_ACTIVE(requestPtr.p, "scanFrag_send", treeNodePtr.p->m_node_no);
    requestPtr.p->m_outstanding++;
    requestPtr.p->m_completed_tree_nodes.clear(treeNodePtr.p->m_node_no);
    treeNodePtr.p->m_state = TreeNode::TN_ACTIVE;
  }
  if (unlikely(err != 0)) {
    jam();  // Now TN_ACTIVE, so the abort closes the started fragments
    abort(signal, requestPtr, err);
  }
}

/**
 * Ask for the first batch for a number of fragments.
 *
 * Returns how many fragments we did request the
 * 'first batch' from. (<= noOfFrags)
 */
Uint32 Dbspj::scanFrag_send(Signal *signal, Ptr<Request> requestPtr,
                            Ptr<TreeNode> treeNodePtr, Uint32 noOfFrags,
                            Uint32 bs_bytes, Uint32 bs_rows,
                            Uint32 &errOut) {
  jam();
  ndbassert(bs_bytes > 0);
  ndbassert(bs_rows > 0);
  ndbassert(bs_rows <= bs_bytes);
#ifdef SPJ_TRACE_TIME
  traceSend(requestPtr, treeNodePtr);
#endif
  /**
   * if (m_bits & T_PRUNE_PATTERN):
   * - Range keys sliced out to each ScanFragHandle
   * - Else, range keys kept on the first ScanFragHandle, the only one of
   *   a const prune, shared by all of a const interval or of a scan
   *   without pruning
   */
  const bool prune = (treeNodePtr.p->m_bits & TreeNode::T_PRUNE_PATTERN) != 0;

  /**
   * If scan is repeatable, we must make sure not to release range keys so
   * that we can use them again in the next repetition.
   */
  const bool repeatable =
      (treeNodePtr.p->m_bits & TreeNode::T_SCAN_REPEATABLE) != 0;

  ScanFragData &data = treeNodePtr.p->m_scanFrag_data;
  ndbassert(noOfFrags > 0);
  ndbassert(noOfFrags <= data.m_frags_not_started);
  ScanFragReq *const req =
      reinterpret_cast<ScanFragReq *>(signal->getDataPtrSend());
  const ScanFragReq *const org =
      reinterpret_cast<ScanFragReq *>(data.m_scanFragReq);

  memcpy(req, org, sizeof(data.m_scanFragReq));
  /*
   * Clear JoinAggFlag for root scan to DBLQH.  The flag was set by DBTC
   * to indicate the DBTC→DBSPJ request carries aggStateKeys (in a
   * section).  The root scan itself does not aggregate.
   *
   * For child scans that are aggregation leaves (T_AGGREGATE_LEAF),
   * re-enable JoinAggFlag and pass the per-node aggStateKey in
   * variableData[var_index + 2] (after corrIdStart + rootResultData).
   */
  ScanFragReq::setJoinAggFlag(req->requestInfo, 0);
  ScanFragReq::setOuterJoinAggFlag(req->requestInfo, 0);
  /**
   * RONDB-1167: an anti-join as the aggregation leaf is the leaf of an
   * existence join, NOT EXISTS: the aggregation gets the parent rows
   * without a match (handleAggLeafScanComplete) and no row of this scan.
   * It goes with the OuterJoinAggFlag, which an anti-join leaf always has
   * when it has a parent: it is never T_INNER_JOIN.
   */
  const Uint32 existenceLeaf =
      ((treeNodePtr.p->m_bits & TreeNode::T_AGGREGATE_LEAF) &&
       (treeNodePtr.p->m_bits & TreeNode::T_ANTI_JOIN)) ? 1 : 0;
  Uint32 agg_extra = 0;
  if ((treeNodePtr.p->m_bits & TreeNode::T_CTE_SCAN) &&
      !(treeNodePtr.p->m_bits & TreeNode::T_CTE_INDIRECT_FEED)) {
    jam();
    /**
     * CTE materialization scan: set JoinAggFlag so DBLQH routes rows
     * through the aggregation engine into the CTE hash table.
     * The CTE aggStateKey is set per-fragment below (where nodeId is known).
     *
     * Skipped when T_CTE_INDIRECT_FEED is set — those subtrees feed
     * the aggregator from a nested CTE_LOOKUP's result, not the base
     * scan's rows.
     */
    ScanFragReq::setJoinAggFlag(req->requestInfo, 1);
    agg_extra = 1;
    if (likely(requestPtr.p->m_joinAggQueryTag <= 0xFFFF)) {
      jam();
      /* RONDB-1120 P3: the identity word REPLACES the key word —
       * still exactly one agg word. */
      ScanFragReq::setJoinAggIdentityFlag(req->requestInfo, 1);
    }
    /**
     * An outer-joined aggregate leaf of a CTE body reports which parent
     * rows it matched, as a main-query leaf does below, so that
     * handleAggLeafScanComplete can send a NULL-extended row for each
     * of the others.  Without the range count DBLQH returned no match
     * bitmask, m_agg_num_ranges stayed 0 and the parents without a
     * match got no NULL row (S-6b).  Only a scan with a parent has
     * ranges (scanFrag_parent_row counts them).
     */
    if ((treeNodePtr.p->m_bits & TreeNode::T_AGGREGATE_LEAF) &&
        !(treeNodePtr.p->m_bits & TreeNode::T_INNER_JOIN) &&
        treeNodePtr.p->m_parentPtrI != RNIL) {
      jam();
      ScanFragReq::setOuterJoinAggFlag(req->requestInfo, 1);
      agg_extra += 1;  // + rangeCount
    }
  } else if (treeNodePtr.p->m_bits & TreeNode::T_AGGREGATE_LEAF) {
    jam();
    ScanFragReq::setJoinAggFlag(req->requestInfo, 1);
    agg_extra = 1;
    if (likely(requestPtr.p->m_joinAggQueryTag <= 0xFFFF)) {
      jam();
      /* RONDB-1120 P3: identity word replaces the key word. */
      ScanFragReq::setJoinAggIdentityFlag(req->requestInfo, 1);
    }
    if (!(treeNodePtr.p->m_bits & TreeNode::T_INNER_JOIN)) {
      jam();
      ScanFragReq::setOuterJoinAggFlag(req->requestInfo, 1);
      agg_extra += 1;  // + rangeCount
      DEB_MATCH(("(%u)DBSPJ scanFrag_send: OuterJoinAggFlag=1 "
                 "reqPtrI: %u, treeNode=%u rangeCount=%u",
                 instance(),
                 requestPtr.i,
                 treeNodePtr.p->m_node_no,
                 data.m_agg_range_cnt));
    }
  }
  // req->variableData[0] // set below
  Uint32 var_index = 0;
  if (requestPtr.p->m_user_id != RNIL) {
    req->variableData[0] = requestPtr.p->m_user_id;
    ScanFragReq::setUserIdFlag(req->requestInfo, 1);
    var_index++;
  }
  req->variableData[var_index + 1] = requestPtr.p->m_rootResultData;
  req->batch_size_bytes = bs_bytes;
  req->batch_size_rows = MIN(bs_rows, MAX_PARALLEL_OP_PER_SCAN_SPJ);

  /**
   * A SORTED_ORDER scan need to fetch one row at a time from the treeNode
   * to be ordered - See reasoning where we set the T_SORTED_ORDER bit.
   */
  if (treeNodePtr.p->m_bits & TreeNode::T_SORTED_ORDER &&
      requestPtr.p->m_bits & Request::RT_MULTI_SCAN) {
    jam();
    req->batch_size_rows = bs_rows = 1;
    ndbrequire(data.m_parallelism == 1);
  }

  Uint32 requestsSent = 0;
  Uint32 err = checkTableError(treeNodePtr);
  if (likely(err == 0)) {
    Local_ScanFragHandle_list list(m_scanfraghandle_pool, data.m_fragments);
    Ptr<ScanFragHandle> fragPtr;
    list.first(fragPtr);
    bool handleLocalFrags = true;

    /**
     * Iterate over the list of fragments until we have sent as many
     * SCAN_FRAGREQs as we should.
     */
    while (requestsSent < noOfFrags) {
      jam();
      if (handleLocalFrags) {
        if (fragPtr.isNull()) {
          // We might have skipped to end of the fragment list while first
          // sending requests to only the local fragments, start over
          handleLocalFrags = false;
          list.first(fragPtr);
          continue;
        }
        if (refToNode(fragPtr.p->m_ref) != getOwnNodeId()) {
          // Skip non local fragments
          list.next(fragPtr);
          continue;
        }
      }
      ndbassert(!fragPtr.isNull());

      /**
       * There is a 12-bit implementation limit on how large
       * the 'parent-row-correlation-id' may be. Thus, if rows
       * from this scan may be 'parents', number of rows in batch
       * should not exceed what could be represented in 12 bits.
       * See also Dbspj::scanFrag_fixupBound().  The rows of a leaf
       * that go to the API stay below MaxLeafCorrelationId
       * (scanFrag_corrIdLimit, scanFrag_getBatchSize).
       */
      ndbassert(scanFrag_corrIdLimit(treeNodePtr) == 0 ||
                data.m_corrIdStart + bs_rows <=
                    scanFrag_corrIdLimit(treeNodePtr));

      if (fragPtr.p->m_state != ScanFragHandle::SFH_NOT_STARTED) {
        // Skip forward to the frags that we should send.
        jam();
        list.next(fragPtr);
        continue;
      }

      if (ERROR_INSERTED(17535) && requestsSent > 0 &&  // ERROR_codes.txt
          treeNodePtr.p->m_parentPtrI != RNIL &&
          treeNodePtr.p->m_state == TreeNode::TN_INACTIVE) {
        jam();
        errorInsertFired(treeNodePtr, "OutOfSectionMemory in the first batch");
        err = DbspjErr::OutOfSectionMemory;
        break;
      }

      /**
       * Set data specific for this fragment
       */
      req->senderData = fragPtr.i;
      req->fragmentNoKeyLen = fragPtr.p->m_fragId;
      req->variableData[var_index] = data.m_corrIdStart;
      fragPtr.p->m_bsRows = req->batch_size_rows;
      fragPtr.p->m_bsBytes = req->batch_size_bytes;

      /**
       * Set up the key-/attrInfo to be sent with the SCAN_FRAGREQ.
       * Determine whether these should released as part of the
       * send or not. We try to 'release' whenever possible in order
       * to avoid copying them when sent locally. However, we need
       * to make sure that the key/attr will not be reused before
       * they can be released. Note:
       *
       * - Only the rootNode is ONE_SHOT.
       * - keyInfo comes from either m_send.m_keyInfoPtrI or
       *   fragPtr.p->m_rangePtrI (not both! - 'XOR').
       * - If the child scan is pruned, a separate 'rangePtr' is
       *   build for each frag - Non-pruned scan store the 'rangePtr'
       *   in the first frag, which is reused for all the frags.
       * - Child nodes can possibly be 'repeatable', which implies
       *   that m_rangePtrI can't be released yet.
       * - attrInfo is always taken from m_send.m_attrInfoPtrI, possibly
       *   with constructed parameters appended. It is reused from
       *   all frag scans, either repeated or not!
       *
       * Note the somewhat different lifetime of key- vs attrInfo:
       * Except for the ONE_SHOT rootNode, the attrInfo always has
       * to be kept longer than 'key' before released.
       * As sendSignal() either release both or none, we can't
       * set 'releaseAtSend' to suite both key- and attrInfo
       * lifetime.
       *
       * Thus, we set 'releaseAtSend' to suite the shorter lifecycle
       * of the 'range' keys. attrInfo is duplicated whenever needed
       * such that a copy can be released together with the keyInfo.
       */
      Uint32 attrInfoPtrI = treeNodePtr.p->m_send.m_attrInfoPtrI;
      Uint32 keyInfoPtrI = treeNodePtr.p->m_send.m_keyInfoPtrI;
      bool releaseAtSend = false;

      if (treeNodePtr.p->m_bits & TreeNode::T_ONE_SHOT &&
          data.m_frags_not_started == 1 &&
          !repeatable) {
        jam();
        ndbassert(fragPtr.p->m_rangePtrI == RNIL);
        ndbassert(fragPtr.p->m_paramPtrI == RNIL);
        /**
         * Pass sections to send and release them (root only)
         */
        treeNodePtr.p->m_send.m_attrInfoPtrI = RNIL;
        treeNodePtr.p->m_send.m_keyInfoPtrI = RNIL;
        releaseAtSend = true;
      } else {
        jam();
        Ptr<ScanFragHandle> fragWithRangePtr;
        if (prune) {
          jam();
          fragWithRangePtr = fragPtr;
          releaseAtSend = !repeatable;
        } else {
          /**
           * Note: if not 'prune', keyInfo is only set in first fragPtr,
           *   even if it is valid for all of them. (save some mem.)
           */
          jam();
          list.first(fragWithRangePtr);
          releaseAtSend = (!repeatable && data.m_frags_not_started == 1);
        }
        if (fragWithRangePtr.p->m_rangePtrI != RNIL) {
          ndbassert(keyInfoPtrI == RNIL);  // Not both keyInfo and 'range'
          keyInfoPtrI = fragWithRangePtr.p->m_rangePtrI;
          fragPtr.p->m_keysSent = fragWithRangePtr.p->m_rangeCnt;
          data.m_keysToSend -= fragPtr.p->m_keysSent;
        }
        DEB_CTE_INDEX((
            "(%u)DBSPJ cte-index scanFrag_send range select reqPtrI=%u "
            "node=%u frag=%u prune=%u sourceFrag=%u rangeCnt=%u "
            "rangePtrI=%u keyInfoPtrI=%u keysSent=%u keysToSendLeft=%u",
            instance(),
            requestPtr.i,
            treeNodePtr.p->m_node_no,
            fragPtr.p->m_fragId,
            prune ? 1 : 0,
            fragWithRangePtr.p->m_fragId,
            fragWithRangePtr.p->m_rangeCnt,
            fragWithRangePtr.p->m_rangePtrI,
            keyInfoPtrI,
            fragPtr.p->m_keysSent,
            data.m_keysToSend));
        /**
         * 'releaseAtSend' is set above based on the keyInfo lifetime.
         * Copy the attrInfo (comment above) whenever needed.
         * If the attrInfo is constructed it has to be duplicated as well
         * in preparation for the parameter to be appended
         */
        if (releaseAtSend ||
            treeNodePtr.p->m_bits & TreeNode::T_ATTRINFO_CONSTRUCTED) {
          jam();
          /**
           * Test execution terminated due to 'OutOfSectionMemory' which
           * may happen for different treeNodes in the request:
           * - 17090: Fail on any scanFrag_send()
           * - 17091: Fail after sending SCAN_FRAGREQ to some fragments
           * - 17092: Fail on scanFrag_send() if 'isLeaf'
           * - 17093: Fail on scanFrag_send() if treeNode not root
           */
          if (ERROR_INSERTED(17090) ||
              (ERROR_INSERTED(17091) && requestsSent > 1) ||
              (ERROR_INSERTED(17092) && treeNodePtr.p->isLeaf()) ||
              (ERROR_INSERTED(17093) && treeNodePtr.p->m_parentPtrI != RNIL)) {
            jam();
            CLEAR_ERROR_INSERT_VALUE;
            g_eventLogger->info(
                "Injecting OutOfSectionMemory error at line %d file %s",
                __LINE__, __FILE__);
            err = DbspjErr::OutOfSectionMemory;
            break;
          }
          Uint32 tmp = RNIL;
          if (!dupSection(tmp, attrInfoPtrI)) {
            jam();
            ndbassert(tmp == RNIL);  // Guard for memleak
            err = DbspjErr::OutOfSectionMemory;
            break;
          }
          attrInfoPtrI = tmp;
        }  // if (releaseAtSend || ATTRINFO_CONSTRUCTED)

        if (treeNodePtr.p->m_bits & TreeNode::T_ATTRINFO_CONSTRUCTED) {
          jam();
          /**
           * We constructed a parameter section in scanFrag_parent_row(), append
           * it to the attrInfo as we send each fragment scans.
           */
          SectionReader params(fragWithRangePtr.p->m_paramPtrI,
                               getSectionSegmentPool());
          const Uint32 paramLen = params.getSize();
          err = appendReaderToSection(attrInfoPtrI, params, paramLen);
          if (unlikely(err != 0)) {
            jam();
            releaseSection(attrInfoPtrI);
            break;
          }
          SegmentedSectionPtr ptr;
          getSection(ptr, attrInfoPtrI);
          Uint32 *sectionptrs = ptr.p->theData;
          sectionptrs[4] = paramLen;
        }  // ATTRINFO_CONSTRUCTED

        DEB_SCAN_PR(("(%u)DBPSJ scanFrag_send FRAGREQ reqPtrI: %u, node=%u"
                     " frag=%u rangeCnt=%u ref=0x%x nodeId=%u agg_leaf=%u",
                     instance(),
                     requestPtr.i,
                     treeNodePtr.p->m_node_no,
                     fragPtr.p->m_fragId,
                     fragWithRangePtr.p->m_rangeCnt,
                     fragPtr.p->m_ref, refToNode(fragPtr.p->m_ref),
                     !!(treeNodePtr.p->m_bits & TreeNode::T_AGGREGATE_LEAF)));

        if (releaseAtSend) {
          jam();
          /** Reflect the release of the keyInfo 'range' set above */
          fragWithRangePtr.p->m_rangePtrI = RNIL;
          fragWithRangePtr.p->m_rangeCnt = 0;

          if (fragWithRangePtr.p->m_paramPtrI != RNIL) {
            releaseSection(fragWithRangePtr.p->m_paramPtrI);
            fragWithRangePtr.p->m_paramPtrI = RNIL;
          }
        }  // if (releaseAtSend)
      }

      SectionHandle handle(this);
      getSection(handle.m_ptr[0], attrInfoPtrI);
      handle.m_cnt = 1;
      if (keyInfoPtrI != RNIL) {
        jam();
        getSection(handle.m_ptr[1], keyInfoPtrI);
        handle.m_cnt++;
      }

#if defined DEBUG_SCAN_FRAGREQ
      g_eventLogger->info("SCAN_FRAGREQ to %x", fragPtr.p->m_ref);
      printSCAN_FRAGREQ(
          stdout, signal->getDataPtrSend(),
          NDB_ARRAY_SIZE(treeNodePtr.p->m_scanFrag_data.m_scanFragReq) +
          var_index + agg_extra,
          DBLQH);
      printf("ATTRINFO: ");
      print(handle.m_ptr[0], stdout);
      if (handle.m_cnt > 1) {
        printf("KEYINFO: ");
        print(handle.m_ptr[1], stdout);
      }
#endif

      Uint32 ref = fragPtr.p->m_ref;
      Uint32 nodeId = refToNode(ref);
      if (agg_extra) {
        jam();
        if (treeNodePtr.p->m_bits & TreeNode::T_CTE_SCAN) {
          jam();
          /**
           * CTE materialization scan: look up the CTE aggStateKey for
           * this node from the per-CTE key array.
           */
          const Uint32 cteId = treeNodePtr.p->m_cteId;
          const Uint32 max_nodes = MAX_NDB_NODES;
          Uint32 cteIdx = RNIL;
          for (Uint32 i = 0; i < requestPtr.p->m_numCtes; i++) {
            if (requestPtr.p->m_cteContexts[i].m_cteId == cteId) {
              cteIdx = i;
              break;
            }
          }
          ndbrequire(cteIdx != RNIL);
          ndbrequire(requestPtr.p->m_cteAggStateKeys != nullptr);
          Uint32 vpos = var_index + 2;
          if (ScanFragReq::getJoinAggIdentityFlag(req->requestInfo)) {
            jam();
            /* RONDB-1120 P3: the identity word REPLACES the wire key
             * — CTE body scans feed the CTE's state with the raw base
             * key (leaf 0), resolved node-locally by DBLQH. */
            req->variableData[vpos++] =
                JoinAggregationState::packIdentWord(
                    requestPtr.p->m_joinAggQueryTag, cteId, 0);
          } else {
            jam();
            /* Legacy keyed form (no queryTag). */
            req->variableData[vpos++] =
                requestPtr.p->m_cteAggStateKeys[cteIdx * max_nodes + nodeId];
          }
          if (ScanFragReq::getOuterJoinAggFlag(req->requestInfo)) {
            jam();
            req->variableData[vpos++] = ScanFragReq::makeOuterJoinAggWord(
                data.m_agg_range_cnt, existenceLeaf);
          }
          DEB_CTE(("(%u) Send SCAN_FRAGREQ from node: %u with T_CTE_SCAN",
            instance(), treeNodePtr.p->m_node_no));
        } else {
          jam();
          ndbrequire(requestPtr.p->m_aggNodes.get(nodeId));
          Uint32 leafIdx = treeNodePtr.p->m_agg_leaf_index;
          Uint32 vpos = var_index + 2;
          if (ScanFragReq::getJoinAggIdentityFlag(req->requestInfo)) {
            jam();
            /* RONDB-1120 P3: identity word replaces the wire key —
             * main aggregation, leafIdx re-encoded by DBLQH. */
            req->variableData[vpos++] =
                JoinAggregationState::packIdentWord(
                    requestPtr.p->m_joinAggQueryTag, RNIL, leafIdx);
          } else {
            jam();
            /* Legacy keyed form. */
            Uint32 baseKey = requestPtr.p->m_aggStateKeys[nodeId];
            Uint32 scanEncodedKey = (baseKey == RNIL)
                ? RNIL
                : JoinAggregationState::encodeAggStateKey(baseKey, leafIdx);
            req->variableData[vpos++] = scanEncodedKey;
            DEB_STAR_AGG(("(%u)DBSPJ STAR_AGG scanFrag_send: reqPtrI: %u,"
                          " node=%u leafIdx=%u baseKey=%u encodedKey=0x%08x"
                          " nodeId=%u",
                          instance(),
                          requestPtr.i,
                          treeNodePtr.p->m_node_no,
                          leafIdx,
                          baseKey,
                          scanEncodedKey,
                          nodeId));
          }
          if (ScanFragReq::getOuterJoinAggFlag(req->requestInfo)) {
            jam();
            req->variableData[vpos++] = ScanFragReq::makeOuterJoinAggWord(
                data.m_agg_range_cnt, existenceLeaf);
          }
        }
      }
      if (!ScanFragReq::getRangeScanFlag(req->requestInfo)) {
        c_Counters.incr_counter(CI_LOCAL_TABLE_SCANS_SENT, 1);
      } else if (nodeId == getOwnNodeId()) {
        c_Counters.incr_counter(CI_LOCAL_RANGE_SCANS_SENT, 1);
      } else {
        ndbrequire(!ERROR_INSERTED(17014));
        c_Counters.incr_counter(CI_REMOTE_RANGE_SCANS_SENT, 1);
      }

      /**
       * For a non-repeatable pruned scan, key info is unique for each
       * fragment and therefore cannot be reused, so we release key info
       * right away.
       */

      if (ERROR_INSERTED(17110) ||
          (ERROR_INSERTED(17111) && treeNodePtr.p->isLeaf()) ||
          (ERROR_INSERTED(17112) && treeNodePtr.p->m_parentPtrI != RNIL)) {
        jam();
        CLEAR_ERROR_INSERT_VALUE;
        g_eventLogger->info(
            "Injecting invalid schema version error at line %d file %s",
            __LINE__, __FILE__);
        // Provoke 'Invalid schema version' in order to receive SCAN_FRAGREF
        req->schemaVersion++;
      }
      if (ERROR_INSERTED(17546) &&  // ERROR_codes.txt
          isDynamicFirstMatchLeaf(treeNodePtr.p) &&
          treeNodePtr.p->m_state == TreeNode::TN_ACTIVE) {
        /**
         * A later round of a dynamic first match batch (the first round
         * is sent with the tree node inactive): the fragment refuses it
         * as with 17110, and the request aborts with the first round's
         * fragment closed.
         */
        jam();
        errorInsertFired(treeNodePtr,
                         "SCAN_FRAGREQ of a later first match round refused");
        req->schemaVersion++;
      }

      Uint32 instance_no = refToInstance(ref);
      if (ScanFragReq::getNoDiskFlag(req->requestInfo))
      {
        if (nodeId == getOwnNodeId())
        {
          if (globalData.ndbMtQueryWorkers > 0)
          {
            /**
             * ReadCommittedFlag is always set in DBSPJ when Query threads are
             * used.
             *
             * We have retrieved the block reference from fragPtr.p->m_ref.
             * This block reference might be reused for multiple scans, thus
             * we cannot update it. However we need to ensure that SCAN_NEXTREQ
             * is sent to the same block that this signal is sent to. This is
             * taken care of when SCAN_FRAGCONF/SCAN_FRAGREF is returned. In
             * this return message we get the block reference of the DBLQH/
             * DBQLQH that sent the signal. We store this value in m_next_ref
             * on the fragment record.
             *
             * Since the scheduling to the query thread happens here we will
             * set m_next_ref already here and have no need to wait for return
             * signal to set m_next_ref.
             *
             * m_next_ref is used in sending SCAN_NEXTREQ always, since this
             * must be sent after receiving a SCAN_FRAGCONF/SCAN_FRAGREF
             * signal the m_next_ref should always be set to something
             * proper.
             *
             * This way of handling things means that we are able to schedule
             * the SCAN_FRAGREQ dynamically each time we send SCAN_FRAGREQ
             * and thus don't have to care what previous SCAN_FRAGREQ's did
             * even though they were part of the same SQL query and even the
             * same pushdown join part.
             *
             * We need not set the query thread flag since we already know
             * the receiver of this signal.
             */
            jam();
            ref =
                get_scan_fragreq_ref(&c_tc->m_distribution_handle, instance_no);
            fragPtr.p->m_next_ref = ref;
          } else {
            jam();
            ndbassert(false);
            /**
             * We are not using query threads in this node, we can set
             * m_next_ref immediately, we can also set m_ref to the proper
             * DBLQH location since there is no flexible scheduling without
             * query threads.
             *
             * There is no need to set the query thread flag here since we
             * already know the location where SCAN_FRAGREQ is executed.
             */
            ref = numberToRef(DBLQH, instance_no, nodeId);
            fragPtr.p->m_ref = ref;
            fragPtr.p->m_next_ref = ref;
          }
        } else {
          Uint32 num_query_threads = getNodeInfo(nodeId).m_query_threads;
          if (num_query_threads > 0) {
            /**
             * The message is sent to a remote node id using query threads.
             * The scheduling of this signal to a receiver will be made by
             * the receiver thread in the receiving node. Thus we don't know
             * which block instance that will execute this signal at this
             * point in time. We set the Query thread flag to ensure that
             * the receiver will return his block reference in subsequent
             * SCAN_FRAGCONF/SCAN_FRAGREF signals.
             *
             * It is ok to send this flag to old nodes as well since they will
             * simply ignore it. It is also ok to send it even if the receiver
             * doesn't use query threads since the only action it will incur is
             * that it will add the reference of the sender in the SCAN_FRAGCONF
             * and SCAN_FRAGREF signals.
             */
            jam();
            Uint32 signal_size = 0;
            for (Uint32 i = 0; i < handle.m_cnt; i++) {
              signal_size += handle.m_ptr[i].sz;
            }
            /* The length the signal is sent with below, user id and
             * join aggregation words included.  With a fixed 1 for them
             * a request up to two words longer was sent to a query
             * thread and then fragmented, which sendFirstFragment
             * refuses for a data node (RONDB-1124). */
            signal_size +=
                NDB_ARRAY_SIZE(data.m_scanFragReq) + var_index + agg_extra;

            if (signal_size <= MAX_SIZE_SINGLE_SIGNAL) {
              jam();
              /* Single signals can be sent to virtual blocks. */
              fragPtr.p->m_next_ref = numberToRef(V_QUERY, instance_no, nodeId);
              ScanFragReq::setQueryThreadFlag(req->requestInfo, 1);
            } else {
              jam();
              /**
               * We are about to send a fragmented signal, fragmented signals
               * cannot be handled with virtual blocks when sent to remote
               * nodes since each signal would be independently decided where
               * to send and thus would cause complete confusion.
               *
               * We avoid this by always sending to the LDM thread instance
               * in the LDM group in this particular case.
               */
              ref = numberToRef(DBLQH, instance_no, nodeId);
              fragPtr.p->m_ref = ref;
              fragPtr.p->m_next_ref = ref;
            }
          } else {
            /**
             * The receiver node isn't using query threads, so we simply send
             * it to the normal DBLQH instance.
             */
            jam();
            ref = numberToRef(DBLQH, instance_no, nodeId);
            fragPtr.p->m_ref = ref;
            fragPtr.p->m_next_ref = ref;
          }
        }
      } else {
        /* Here the receiver is known, so no need to set m_next_ref to 0 */
        jam();
        ref = numberToRef(DBLQH, instance_no, nodeId);
        fragPtr.p->m_ref = ref;
        fragPtr.p->m_next_ref = ref;
      }
      if (!ScanFragReq::getRangeScanFlag(req->requestInfo)) {
        jam();
        /**
         * Always TUP scans for full table scans to avoid ACC scans
         * that would create issues with query threads.
         */
        ScanFragReq::setTupScanFlag(req->requestInfo, 1);
      }
      /**
       * To reduce the copy burden we want to keep hold of the
       * AttrInfo and KeyInfo sections after sending them to
       * LQH.  To do this we perform the fragmented send inline,
       * so that all fragments are sent *now*.  This avoids any
       * problems with the fragmented send CONTINUE 'thread' using
       * the section while we hold or even release it.  The
       * signal receiver can still take realtime breaks when
       * receiving.
       *
       * Indicate to sendBatchedFragmentedSignal that we want to
       * keep the fragments, so it must not free them, unless this
       * is the last request in which case they can be freed. If
       * the last request is a local send then a copy is avoided.
       */
      AGGT(("AGGT(%u) SPJ frag send node=%u tab=%u frag=%u ref=0x%x "
            "aggFlag=%u cte=%u aggLeaf=%u indirect=%u aggKey=0x%x "
            "bsRows=%u bsBytes=%u",
            instance(), treeNodePtr.p->m_node_no, req->tableId,
            fragPtr.p->m_fragId, ref,
            ScanFragReq::getJoinAggFlag(req->requestInfo),
            !!(treeNodePtr.p->m_bits & TreeNode::T_CTE_SCAN),
            !!(treeNodePtr.p->m_bits & TreeNode::T_AGGREGATE_LEAF),
            !!(treeNodePtr.p->m_bits & TreeNode::T_CTE_INDIRECT_FEED),
            agg_extra ? req->variableData[var_index + 2] : 0,
            req->batch_size_rows, req->batch_size_bytes));
      {
        jam();
        sendBatchedFragmentedSignal(
          ref,
          GSN_SCAN_FRAGREQ,
          signal,
          NDB_ARRAY_SIZE(data.m_scanFragReq) + var_index + agg_extra,
          JBB,
          &handle,
          !releaseAtSend);  // Keep sent sections, unless last send
      }

      if (releaseAtSend) {
        ndbassert(handle.m_cnt == 0);
      } else if (treeNodePtr.p->m_bits & TreeNode::T_ATTRINFO_CONSTRUCTED) {
        // Release the constructed attrInfo
        releaseSection(attrInfoPtrI);
      }
      handle.clear();

      fragPtr.p->m_state = ScanFragHandle::SFH_SCANNING;  // running
      data.m_frags_outstanding++;
      data.m_frags_not_started--;
      data.m_corrIdStart += bs_rows;
      data.m_statFragReqs++;
      requestsSent++;
      list.next(fragPtr);
    }  // while (requestsSent < noOfFrags)
  }
  /**
   * The caller aborts on an error, after it has accounted for the
   * fragments sent. An abort here, in the first batch of the TreeNode,
   * found it still TN_INACTIVE, so scanFrag_abort() left the started
   * fragment scans open in DBLQH (R-4).
   */
  errOut = err;
  return requestsSent;
}

void Dbspj::scanFrag_parent_batch_repeat(Signal *signal,
                                         Ptr<Request> requestPtr,
                                         Ptr<TreeNode> treeNodePtr) {
  jam();
  ndbassert(treeNodePtr.p->m_parentPtrI != RNIL);

  ScanFragData &data = treeNodePtr.p->m_scanFrag_data;

  DEBUG("scanFrag_parent_batch_repeat(), m_node_no: "
        << treeNodePtr.p->m_node_no
        << ", m_batch_chunks: " << data.m_batch_chunks);

  ndbassert(treeNodePtr.p->m_bits & TreeNode::T_SCAN_REPEATABLE);

  /**
   * Register fragment-scans to be restarted if we didn't get all
   * previously fetched parent related child rows in a single batch.
   */
  if (data.m_batch_chunks > 1) {
    jam();
    DEBUG("Register TreeNode for restart, m_node_no: "
          << treeNodePtr.p->m_node_no);
    ndbrequire(treeNodePtr.p->m_state != TreeNode::TN_ACTIVE);
    registerActiveCursor(requestPtr, treeNodePtr);
    data.m_batch_chunks = 0;

    if (treeNodePtr.p->m_bits & TreeNode::T_REDUCE_KEYS &&
        data.m_rangePtrISave != RNIL) {
      /**
       * We saved the full set of range-keys we had before removeMatchedKeys().
       * Now restore it in preparation for a 'repeat' of the same range scans.
       * Note that only non-pruned scans will removeMatchedKeys().
       */
      jam();

      // The first fragment hold the keys to be requested from all fragments
      Local_ScanFragHandle_list list(m_scanfraghandle_pool, data.m_fragments);
      Ptr<ScanFragHandle> firstFragPtr;
      list.first(firstFragPtr);

      if (firstFragPtr.p->m_rangePtrI != RNIL) {
        releaseSection(firstFragPtr.p->m_rangePtrI);
      }
      if (firstFragPtr.p->m_paramPtrI != RNIL) {
        releaseSection(firstFragPtr.p->m_paramPtrI);
      }
      firstFragPtr.p->m_rangePtrI = data.m_rangePtrISave;
      firstFragPtr.p->m_paramPtrI = data.m_paramPtrISave;
      firstFragPtr.p->m_rangeCnt = data.m_rangeCntSave;
      data.m_rangePtrISave = RNIL;
      data.m_paramPtrISave = RNIL;
      data.m_rangeCntSave = 0;
    }
  }
}

/**
 * A dynamic first match leaf (dynamic_first_match_plan.md): the leaf of an
 * existence join whose keys go to every fragment, when the query asked for
 * dynamic first match on it (SFP_DYNAMIC_FIRST_MATCH). appendTreeNode sets
 * T_REDUCE_KEYS on an aggregation leaf only for that.
 */
bool Dbspj::isDynamicFirstMatchLeaf(const TreeNode *treeNode) {
  const Uint32 bits = TreeNode::T_REDUCE_KEYS | TreeNode::T_AGGREGATE_LEAF;
  return (treeNode->m_bits & bits) == bits;
}

/**
 * Remove keys from a prepared SCAN_FRAGREQ where a match was already found in
 * some previous fragment scan(s). Relates to semi-join-firstMatch evaluation
 * of queries, where the matched row value will not be a part of the query
 * result itself, and the query can be concluded when a single match has
 * been found.
 * Relevant queries taking advantage of this are the TPC-H queries Q4, Q21, Q22
 *
 * A dynamic first match leaf (an existence join leaf, an aggregation leaf;
 * dynamic_first_match_plan.md) reads the matches from the bitmask of the
 * batch merged from the SCAN_FRAGCONFs of the fragments that have closed
 * (mergeAggMatchBitmask), at the range number of the range header
 * (scanFrag_parent_row numbers the ranges of a batch 0, 1, 2, ...). DBLQH
 * sets the bit of that number, and every SCAN_FRAGREQ of the batch carries
 * the batch's full range count, so the ranges kept keep their numbers.
 */
void Dbspj::removeMatchedKeys(Ptr<Request> requestPtr,
                              Ptr<TreeNode> treeNodePtr,
                              Ptr<ScanFragHandle> fragPtr) {
  jam();
  ndbassert(treeNodePtr.p->m_scanAncestorPtrI != RNIL);
  const bool aggLeaf = isDynamicFirstMatchLeaf(treeNodePtr.p);
  const Uint32 *matchBitmask = nullptr;
  Uint32 matchRanges = 0;
  Ptr<TreeNode> scanAncestorPtr;
  RowRef ref;
  const Uint32 *mapptr = nullptr;
  if (aggLeaf) {
    jam();
    /**
     * m_agg_num_ranges is 0 until a fragment of this batch has merged its
     * bitmask; the buffer then holds an earlier batch's bits. Nothing
     * matched yet: every key stays.
     */
    matchRanges = treeNodePtr.p->m_agg_num_ranges;
    matchBitmask = treeNodePtr.p->m_agg_match_bitmask;
    if (matchRanges == 0 || matchBitmask == nullptr) {
      jam();
      return;
    }
  } else {
    ndbrequire(m_treenode_pool.getPtr(scanAncestorPtr,
                                      treeNodePtr.p->m_scanAncestorPtrI));
    ndbassert(scanAncestorPtr.p->m_rows.m_type ==
              RowCollection::COLLECTION_MAP);
    scanAncestorPtr.p->m_rows.m_map.copyto(ref);
    mapptr = get_row_ptr(ref);
  }

  /**
   * Note that only non-pruned scans will removeMatchedKeys().
   *  -> The first fragment contains all keys to be sent in all REQ's.
   */
  SectionReader rangeInfo(fragPtr.p->m_rangePtrI, getSectionSegmentPool());
  Uint32 newRangePtrI = RNIL;
  Uint32 newRangeCnt = 0;
  Uint32 rangeHead;

  /**
   * There might be a pr-range pushed-condition-parameter as well.
   * There is one such parameter pr range-key.
   */
  SegmentedSectionPtr paramPtr;
  paramPtr.setNull();
  if (fragPtr.p->m_paramPtrI != RNIL) {
    getSection(paramPtr, fragPtr.p->m_paramPtrI);
  }
  SectionReader paramInfo(paramPtr, getSectionSegmentPool());
  Uint32 newParamPtrI = RNIL;

  /* Iterate all key's, skip those having a match in the 'scanAncestor' */
  while (rangeInfo.peekWord(&rangeHead)) {
    const Uint32 length = rangeHead >> 16;
    const Uint32 rowId = (rangeHead & 0xFFF0) >> 4;

    bool foundMatches = false;
    if (aggLeaf) {
      /* rowId is the range number here, the bit of the match bitmask */
      foundMatches =
          rowId < matchRanges &&
          (matchBitmask[rowId / 32] & (Uint32(1) << (rowId % 32))) != 0;
    } else {
      /**
       * We have the rowId of the row this key was constructed from.
       * Relocate the row to check if matches were found for it
       */
      scanAncestorPtr.p->m_rows.m_map.load(mapptr, rowId, ref);
      const Uint32 *const rowptr = get_row_ptr(ref);

      RowPtr row;
      setupRowPtr(scanAncestorPtr, row, rowptr);

      foundMatches = row.m_matched->get(treeNodePtr.p->m_node_no);
      DEBUG("removeMatchedKeys?"
            << ", ancestor:" << scanAncestorPtr.p->m_node_no << ", rowId:"
            << rowId << ", 'matched':" << row.m_matched->rep.data[0]
            << ", foundMatches:" << foundMatches);
    }

    if (foundMatches)  // skip this key range
    {
      jamDebug();
      if (!rangeInfo.step(length)) break;
    } else {
      Uint32 err = appendReaderToSection(newRangePtrI, rangeInfo, length);
      if (unlikely(err == 0 && aggLeaf &&
                   ERROR_INSERTED(17545))) {  // ERROR_codes.txt
        jam();
        errorInsertFired(treeNodePtr,
                         "OutOfSectionMemory removing the matched keys");
        err = DbspjErr::OutOfSectionMemory;
      }
      if (unlikely(err != 0)) {
        /* In case of out of section memory, just keep the existing keys */
        jam();
        releaseSection(newRangePtrI);
        releaseSection(newParamPtrI);
        return;
      }
      newRangeCnt++;
    }

    if (fragPtr.p->m_paramPtrI != RNIL)  // There is a parameter
    {
      Uint32 paramLen;
      paramInfo.peekWord(&paramLen);

      if (foundMatches)  // skip this parameter
      {
        jamDebug();
        if (!paramInfo.step(paramLen)) break;
      } else {
        const Uint32 err =
            appendReaderToSection(newParamPtrI, paramInfo, paramLen);
        if (unlikely(err != 0)) {
          /* In case of out of section memory, just keep the existing parameters
           */
          jam();
          releaseSection(newRangePtrI);
          releaseSection(newParamPtrI);
          return;
        }
      }
    }
  }  // while

  DEBUG("removedMatchedKeys"
        << ", treeNode:" << treeNodePtr.p->m_node_no << ", "
        << fragPtr.p->m_rangeCnt << " -> " << newRangeCnt);

  // As the scan might be 'repeated' we need to save the full key range.
  ScanFragData &data = treeNodePtr.p->m_scanFrag_data;
  data.m_statKeysRemoved += fragPtr.p->m_rangeCnt - newRangeCnt;
  if (data.m_rangePtrISave == RNIL) {
    data.m_rangePtrISave = fragPtr.p->m_rangePtrI;
    data.m_rangeCntSave = fragPtr.p->m_rangeCnt;
  } else {
    releaseSection(fragPtr.p->m_rangePtrI);
  }

  // Replace rangeKeys, and parameters if specified.
  fragPtr.p->m_rangePtrI = newRangePtrI;
  fragPtr.p->m_rangeCnt = newRangeCnt;

  if (fragPtr.p->m_paramPtrI != RNIL) {
    if (data.m_paramPtrISave == RNIL) {
      data.m_paramPtrISave = fragPtr.p->m_paramPtrI;
    } else {
      releaseSection(fragPtr.p->m_paramPtrI);
    }
    fragPtr.p->m_paramPtrI = newParamPtrI;
  }
}  // removeMatchedKeys

void Dbspj::scanFrag_countSignal(Signal *signal, Ptr<Request> requestPtr,
                                 Ptr<TreeNode> treeNodePtr, Uint32 cnt) {
  ScanFragData &data = treeNodePtr.p->m_scanFrag_data;
  data.m_rows_received += cnt;

  if (data.m_frags_outstanding == 0 &&
      data.m_rows_received == data.m_rows_expecting) {
    jam();
    ndbassert(requestPtr.p->m_outstanding > 0);
    requestPtr.p->m_outstanding--;

    // We have received all rows for this treeNode in this batch.
    requestPtr.p->m_completed_tree_nodes.set(treeNodePtr.p->m_node_no);
  }
}

void Dbspj::scanFrag_execSCAN_FRAGCONF(Signal *signal, Ptr<Request> requestPtr,
                                       Ptr<TreeNode> treeNodePtr,
                                       Ptr<ScanFragHandle> fragPtr) {
  jam();

  const ScanFragConf *conf = (const ScanFragConf *)(signal->getDataPtr());

  Uint32 rows = conf->completedOps;
  Uint32 done = conf->fragmentCompleted;
  Uint32 bytes = conf->total_len * sizeof(Uint32);

  Uint32 state = fragPtr.p->m_state;
  ScanFragData &data = treeNodePtr.p->m_scanFrag_data;

  DEB_SCAN_PR(("(%u)DBSPJ scanFrag_CONF reqPtrI: %u, node=%u frag=%u rows=%u,"
               "done=%u frags_complete=%u/%u state=%u agg_leaf=%u totalRows=%u",
               instance(),
               requestPtr.i,
               treeNodePtr.p->m_node_no,
               fragPtr.p->m_fragId,
               rows,
               done,
               data.m_frags_complete, data.m_fragCount,
               state,
               !!(treeNodePtr.p->m_bits & TreeNode::T_AGGREGATE_LEAF),
               data.m_totalRows));

  if (state == ScanFragHandle::SFH_WAIT_CLOSE && done == 0) {
    jam();
    /**
     * We sent an explicit close request...ignore this...a close will come
     * later. Unless DBLQH dropped the close: a join-aggregation
     * SCAN_FRAGREQ that DBLQH parked (waiting for the local SETUP) is not
     * found by a close, and this CONF then comes from the scan started
     * after it, which waits for a SCAN_NEXTREQ that never comes (S-17).
     * So close again. DBLQH ignores a close of a scan already closing,
     * and drops one for a scan that is gone (closeScanRequestLab).
     */
    send_close_scan(signal, fragPtr, requestPtr);
    return;
  }
  if (state == ScanFragHandle::SFH_SCANNING_WAIT_CLOSE) {
    if (done == 0) {
      jam();
      /**
       * The request was aborted and we were handling the first SCAN_FRAGREQ.
       * In this case fragPtr.p->m_next_ref was still set to 0, thus we could
       * not send the SCAN_NEXTREQ to close the scan when the request was
       * aborted, we had to wait for the first return signal to arrive.
       *
       * If the return signal is a SCAN_FRAGREF we can simply treat it as if
       * we were in the state SFH_WAIT_CLOSE, if we are done when receiving
       * this message we can also simply treat it as if we already were in
       * the state SFH_WAIT_CLOSE.
       *
       * However when receiving this and not being done, this requires a
       * special close signal to be sent. Now that we have received a
       * SCAN_FRAGCONF we know the exact location of the scan block and are
       * able to send the request now using the updated m_next_ref variable.
       * So we send the close immediately from here.
       *
       * The signal we received here is ignored since the request is already
       * aborted.
       *
       * The reason for this special handling comes from the fact that the
       * receiver can schedule the SCAN_FRAGREQ to many different query
       * threads. DBSPJ only knows this location if the SCAN_FRAGREQ is
       * sent in the same node. If it is sent to another node, the receiving
       * node will perform the scheduling of the signal to its destination
       * query thread or LDM thread.
       */
      send_close_scan(signal, fragPtr, requestPtr);
      return;
    } else {
      jam();
      state = fragPtr.p->m_state = ScanFragHandle::SFH_WAIT_CLOSE;
    }
  }
  if (state == ScanFragHandle::SFH_WAIT_CLOSE &&
      (requestPtr.p->m_state & Request::RS_ABORTING) == 0) {
    jam();
    /**
     * The done=1 reply to a maxRows close (see below). Only an abort
     * closes fragments otherwise, and it sets RS_ABORTING first. The
     * close was counted in m_frags_outstanding, and the fragment
     * completes like one that ran to its end: the batch is not
     * complete before this reply, and fragments not yet started may
     * still be started.
     */
    ndbrequire(done);
    state = ScanFragHandle::SFH_SCANNING;
  }

  /* Part A: T_CTE_INDIRECT_FEED scans return rows to DBSPJ only
   * to drive CTE_LOOKUP_REQs on a nested CTE_LOOKUP child — those
   * rows are NOT delivered to the API and must not be counted in
   * m_rows (which becomes SCAN_FRAGCONF::completedOps and then
   * the API's per-worker rowCount). Otherwise the API expects
   * more TRANSID_AI rows than will arrive, never reaches
   * outstanding==0, and the scan hangs in nextResult.
   *
   * The same invariant requires T_USER_PROJECTION on the
   * non-aggregate branch: DBLQH's completedOps counts rows sent to
   * SPJ (m_curr_batch_size_rows is bumped for the SPJ-bound
   * TRANSID_AI too), but only rows flushed to the API via FLUSH_AI —
   * i.e. nodes with a user projection — ever arrive there.  Counting
   * a projection-less scan node's rows starves the API the same way.
   * Mirrors lookup_execLQHKEYCONF and execCTE_SCAN_CONF path (b).
   * Aggregate leaves keep their bit-independent counting: their
   * output reaches the API through the aggregation result path. */
  if (((requestPtr.p->m_aggNodes.isclear() &&
        (treeNodePtr.p->m_bits & TreeNode::T_USER_PROJECTION)) ||
       (treeNodePtr.p->m_bits & TreeNode::T_AGGREGATE_LEAF)) &&
      !(treeNodePtr.p->m_bits & TreeNode::T_CTE_INDIRECT_FEED)) {
    requestPtr.p->m_rows += rows;
  }
  fragPtr.p->m_totalRows += rows;
  data.m_totalRows += rows;
  data.m_totalBytes += bytes;

  /* The batch statistics (scanFrag_printBatchStats) */
  data.m_statRows += rows;
  data.m_statBytes += bytes;
  if (!done) {
    if (rows >= fragPtr.p->m_bsRows) {
      data.m_statMoreRows++;
    } else if (bytes >= fragPtr.p->m_bsBytes) {
      data.m_statMoreBytes++;
    } else {
      data.m_statMoreOther++;
    }
  }

  if (treeNodePtr.p->m_bits & TreeNode::T_EXPECT_TRANSID_AI) {
    jam();
    data.m_rows_expecting += rows;
  }

  ndbrequire(data.m_frags_outstanding);
  ndbrequire(state == ScanFragHandle::SFH_SCANNING ||
             state == ScanFragHandle::SFH_WAIT_CLOSE);

  data.m_frags_outstanding--;
  fragPtr.p->m_state = ScanFragHandle::SFH_WAIT_NEXTREQ;

  /**
   * An error found while handling this CONF. The request is aborted at
   * the end, once the counters of this CONF are updated: an abort that
   * returned at once skipped the m_outstanding decrement of the last
   * fragment, and the request hung (R-1, R-1b).
   */
  Uint32 pendingErr = 0;

  /**
   * maxRows close: if this fragment has delivered enough rows and DBLQH
   * says there are more, close the scan early.  Used for MIN/MAX index
   * optimization where only 1 row per fragment is needed.
   *
   * The close is outstanding like a scan batch, as in scanFrag_abort:
   * the fragment stays in m_frags_outstanding until the close
   * confirmation (a SCAN_FRAGCONF with done=1) arrives and completes it.
   * Not counting it let the tree node complete its batch with the
   * fragment still closing, so the confirmation found
   * m_frags_outstanding already 0 (S-1).
   */
  if (!done && data.m_maxRows > 0 &&
      fragPtr.p->m_totalRows >= data.m_maxRows) {
    jam();
    send_close_scan(signal, fragPtr, requestPtr);
    data.m_frags_outstanding++;
  }

  if (done) {
    jam();
    fragPtr.p->m_state = ScanFragHandle::SFH_COMPLETE;
    ndbrequire(data.m_frags_complete < data.m_fragCount);
    data.m_frags_complete++;

    // Statistics pr fragments added to total 'data' when fragment completes.
    // CTE root scans (T_CTE_SCAN without parent) are also root-level scans.
    ndbassert(treeNodePtr.p->m_node_no == 0 ||
              (treeNodePtr.p->m_parentPtrI == RNIL) ||
              fragPtr.p->m_keysSent > 0);
    data.m_completedKeys += fragPtr.p->m_keysSent;
    data.m_completedRows += fragPtr.p->m_totalRows;
    fragPtr.p->m_keysSent = 0;
    fragPtr.p->m_totalRows = 0;

    /**
     * Outer join agg leaf: OR the per-fragment matched bitmask
     * (attached as a section in SCAN_FRAGCONF) into the combined bitmask.
     */
    SectionHandle handle(this, signal);
    if (handle.m_cnt > 0) {
      jam();
      ndbrequire((treeNodePtr.p->m_bits & TreeNode::T_AGGREGATE_LEAF) &&
                 !(treeNodePtr.p->m_bits & TreeNode::T_INNER_JOIN));
      SegmentedSectionPtr secPtr;
      ndbrequire(handle.getSection(secPtr, 0));
      pendingErr = mergeAggMatchBitmask(treeNodePtr, data, secPtr);
      releaseSections(handle);
    }

    if (data.m_frags_complete == data.m_fragCount ||
        ((requestPtr.p->m_state & Request::RS_ABORTING) != 0 &&
         data.m_fragCount ==
             (data.m_frags_complete + data.m_frags_not_started))) {
      jam();

      ndbrequire(requestPtr.p->m_cnt_active);
      DEC_CNT_ACTIVE(requestPtr.p, "scanFrag_FRAGCONF_all_done",
                     treeNodePtr.p->m_node_no);
      treeNodePtr.p->m_state = TreeNode::TN_INACTIVE;

      // Track CTE scan completion for compound queries
      if (treeNodePtr.p->m_bits & TreeNode::T_CTE_SCAN) {
        jam();
        requestPtr.p->m_cteScansComplete++;
      }
    }
  }

  if (data.m_frags_outstanding == 0) {
    if (data.m_totalRows ==
        0)  // Nothing returned, corrId can start from beginning
    {
      data.m_corrIdStart = 0;
    }

    /**
     * Don't continue scan if we're aborting...
     */
    ndbassert(state != ScanFragHandle::SFH_WAIT_CLOSE ||
              (requestPtr.p->m_state & Request::RS_ABORTING));

    // Collect statistics:
    if (data.m_completedKeys > 0) {
      jam();
      /**
       * Calculate the 'record pr key' fanout for the scan instance
       * that we have just completed, and update 'recsPrKeyStat' with
       * this value. We then use this statistics to calculate
       * the initial parallelism for the next instance of this operation.
       */
      const double recsPrKey =
          double(data.m_completedRows) / data.m_completedKeys;
      data.m_recsPrKeyStat.sample(recsPrKey);
      data.m_completedKeys = 0;
      data.m_completedRows = 0;
    }
    if (data.m_totalRows > 0) {
      const double recSize = double(data.m_totalBytes) / data.m_totalRows;
      data.m_recSizeStat.sample(recSize);
    }

    /**
     * A dynamic first match leaf (an aggregation leaf) gets the matches of
     * a fragment with the SCAN_FRAGCONF that closes it, so it reduces its
     * keys only when every fragment started has closed, just before the
     * next round is sent below.
     */
    if (treeNodePtr.p->m_bits & TreeNode::T_REDUCE_KEYS &&
        data.m_frags_not_started > 0 &&
        (!isDynamicFirstMatchLeaf(treeNodePtr.p) ||
         data.m_frags_not_started ==
             (data.m_fragCount - data.m_frags_complete))) {
      jam();
      /**
       * Reduce ranges needed in later scanFrag_send().
       * Can possibly end entire scan early.
       */
      Local_ScanFragHandle_list list(m_scanfraghandle_pool, data.m_fragments);
      Ptr<ScanFragHandle> firstFragPtr;
      list.first(firstFragPtr);
      removeMatchedKeys(requestPtr, treeNodePtr, firstFragPtr);
      data.m_keysToSend = firstFragPtr.p->m_rangeCnt * data.m_frags_not_started;

      if (firstFragPtr.p->m_rangePtrI == RNIL)  // No more range keys -> done
      {
        /**
         * No remaining keys needed to be matched, no need to send
         * the 'm_frags_not_started'. Set these directly to completed.
         */
        jam();
        ndbassert(firstFragPtr.p->m_rangeCnt == 0);
        ndbassert(firstFragPtr.p->m_paramPtrI == RNIL);
        Ptr<ScanFragHandle> nonStartedFragPtr(firstFragPtr);
        while (!nonStartedFragPtr.isNull()) {
          if (nonStartedFragPtr.p->m_state == ScanFragHandle::SFH_NOT_STARTED) {
            jamDebug();
            nonStartedFragPtr.p->m_state = ScanFragHandle::SFH_COMPLETE;
          }
          list.next(nonStartedFragPtr);
        }
        data.m_frags_complete += data.m_frags_not_started;
        data.m_frags_not_started = 0;
        if (data.m_frags_complete == data.m_fragCount) {
          /* All fragments completed -> Done with this treeNode */
          jamDebug();
          ndbassert(requestPtr.p->m_cnt_active > 0);
          DEC_CNT_ACTIVE(requestPtr.p, "scanFrag_FRAGCONF_pruned",
                         treeNodePtr.p->m_node_no);
          treeNodePtr.p->m_state = TreeNode::TN_INACTIVE;
        }
      }
    }  // T_REDUCE_KEYS

    const bool all_started_completed =
        (data.m_frags_not_started ==
         (data.m_fragCount - data.m_frags_complete));
    /**
     * A dynamic first match leaf sends the fragments not started also when
     * a fragment of its first round answered before its end (a
     * SCAN_FRAGCONF without done, which DBLQH should not send for an
     * existence leaf): with every key, as without dynamic first match, as
     * that fragment's matches come only when it closes. Its batch must not
     * end with fragments not started: scanFrag_execSCAN_NEXTREQ, which
     * would go on with them, resets the batch's range count, and
     * cleanupBatch can release its keys.
     */
    const bool dfmSendRest = isDynamicFirstMatchLeaf(treeNodePtr.p);

    if (state != ScanFragHandle::SFH_WAIT_CLOSE &&  // Not closing the scan
        pendingErr == 0 &&                          // Nor aborting it (R-4b)
        (requestPtr.p->m_state & Request::RS_ABORTING) == 0 &&
        (all_started_completed || dfmSendRest) &&   // All fragments 'done'
        data.m_frags_not_started > 0)               // Pending scanFrag_send()
    {
      jam();
      Uint32 availableBatchRows, availableBatchBytes;
      const Uint32 batchRows = scanFrag_getBatchSize(
          treeNodePtr, availableBatchBytes, availableBatchRows);
      if (batchRows > 0)  // Batch buffer left
      {
        /* At most the fragments not started: with dfmSendRest a started
         * fragment may not be complete (scanFrag_parallelism counts it). */
        const Uint32 parallelism =
            MIN(scanFrag_parallelism(requestPtr, treeNodePtr, batchRows),
                Uint32(data.m_frags_not_started));
        /**
         * Check if it is worthwhile to scan more fragments given the
         * remaining available batch size. We should be able to complete
         * the remaining fragments.
         *
         * RonDB: with a parallelism the API asked for, the next
         * 'parallelism' fragments are started in this batch also when more
         * remain: the limit is on the fragments scanned at once, not on
         * those of a batch. Ending the batch here would make a scan that
         * returns no rows (an aggregation leaf) take a batch per group of
         * fragments.
         *
         * A dynamic first match leaf always goes on here: its later rounds
         * belong to this batch (scanFrag_parallelism).
         */
        if (parallelism >= data.m_frags_not_started ||
            data.m_fixedParallelism != 0 ||
            isDynamicFirstMatchLeaf(treeNodePtr.p)) {
          jam();
          Uint32 bs_rows = availableBatchRows / parallelism;
          Uint32 bs_bytes = availableBatchBytes / parallelism;
          data.m_parallelism = parallelism;

          DEBUG(
              "::scanFrag_execSCAN_FRAGCONF() batch was not full."
              " Asking for new batches from "
              << parallelism << " fragments with " << bs_rows << " rows and "
              << bs_bytes << " bytes.");

          if (unlikely(bs_rows > bs_bytes)) bs_rows = bs_bytes;

          Uint32 err = 0;
          const Uint32 frags_started =
              scanFrag_send(signal, requestPtr, treeNodePtr, parallelism,
                            bs_bytes, bs_rows, err);
          if (unlikely(err != 0)) {
            jam();  // TN_ACTIVE: the abort closes the started fragments
            abort(signal, requestPtr, err);
          }

          if (likely(frags_started > 0)) return;

          // Else: scanFrag_send() didn't send anything for some reason.
          // Need to continue into 'completion detection' below.
          jam();
        }
      }
    }

    if ((treeNodePtr.p->m_bits &
         (TreeNode::T_AGGREGATE_LEAF | TreeNode::T_AGGREGATE_ANCESTOR)) &&
        data.m_frags_complete == data.m_fragCount && pendingErr == 0) {
      jam();
      pendingErr = scanFrag_aggScanComplete(signal, requestPtr, treeNodePtr);
    }

    if (data.m_rows_received == data.m_rows_expecting ||
        state == ScanFragHandle::SFH_WAIT_CLOSE) {
      jam();
      ndbassert(requestPtr.p->m_outstanding > 0);
      requestPtr.p->m_outstanding--;
      requestPtr.p->m_completed_tree_nodes.set(treeNodePtr.p->m_node_no);
      if (unlikely(pendingErr != 0)) {
        jam();
        abort(signal, requestPtr, pendingErr);
        pendingErr = 0;
      }
      handleTreeNodeComplete(signal, requestPtr, treeNodePtr);
      if (treeNodePtr.p->m_bits & TreeNode::T_AGGREGATE_ANCESTOR) {
        jam();
        pendingErr = handleAggScanBatchComplete(signal, requestPtr,
                                                treeNodePtr);
      }
    }
  }  // if (data.m_frags_outstanding == 0)

  if (unlikely(pendingErr != 0)) {
    jam();
    abort(signal, requestPtr, pendingErr);
  }
}

/**
 * The aggregation scan 'treeNodePtr' (T_AGGREGATE_LEAF or
 * T_AGGREGATE_ANCESTOR) has completed all its fragments.
 *
 * @return 0 on success, error code on failure
 */
Uint32 Dbspj::scanFrag_aggScanComplete(Signal *signal,
                                       Ptr<Request> requestPtr,
                                       Ptr<TreeNode> treeNodePtr) {
  /**
   * Outer join aggregation: when child scan is fully complete,
   * inject null rows for unmatched parent rows and handle deferred
   * intermediate ancestors.
   */
  if ((requestPtr.p->m_state & Request::RS_ABORTING) == 0 &&
      (treeNodePtr.p->m_bits & TreeNode::T_AGGREGATE_LEAF) &&
      !(treeNodePtr.p->m_bits & TreeNode::T_INNER_JOIN) &&
      treeNodePtr.p->m_scanAncestorPtrI != RNIL) {
    jam();
    const Uint32 err =
        handleAggLeafScanComplete(signal, requestPtr, treeNodePtr);
    if (unlikely(err != 0)) {
      jam();
      return err;
    }
  }

  /**
   * Intermediate outer join scan ancestor: when fully complete,
   * inject null rows for parent rows that this scan never matched,
   * then run deferred handleAggAncestorComplete for lookup descendants.
   */
  if ((requestPtr.p->m_state & Request::RS_ABORTING) == 0 &&
      (treeNodePtr.p->m_bits & TreeNode::T_AGGREGATE_ANCESTOR)) {
    jam();
    return handleScanAggAncestorComplete(signal, requestPtr, treeNodePtr,
                                         treeNodePtr.p->m_scanFrag_data);
  }
  return 0;
}

void Dbspj::scanFrag_execSCAN_FRAGREF(Signal *signal, Ptr<Request> requestPtr,
                                      Ptr<TreeNode> treeNodePtr,
                                      Ptr<ScanFragHandle> fragPtr) {
  jam();

  const ScanFragRef *rep = CAST_CONSTPTR(ScanFragRef, signal->getDataPtr());
  const Uint32 errCode = rep->errorCode;

  DEB_CTE(("(%u) scanFrag_execSCAN_FRAGREF, node: %u",
    instance(), treeNodePtr.p->m_node_no));

  Uint32 state = fragPtr.p->m_state;
  ndbrequire(state == ScanFragHandle::SFH_SCANNING ||
             state == ScanFragHandle::SFH_SCANNING_WAIT_CLOSE ||
             state == ScanFragHandle::SFH_WAIT_CLOSE);

  fragPtr.p->m_state = ScanFragHandle::SFH_COMPLETE;

  ScanFragData &data = treeNodePtr.p->m_scanFrag_data;
  ndbrequire(data.m_frags_complete < data.m_fragCount);
  data.m_frags_complete++;
  ndbrequire(data.m_frags_outstanding > 0);
  data.m_frags_outstanding--;

  if (data.m_fragCount == (data.m_frags_complete + data.m_frags_not_started)) {
    jam();
    ndbrequire(requestPtr.p->m_cnt_active);
    DEC_CNT_ACTIVE(requestPtr.p, "scanFrag_FRAGREF",
                   treeNodePtr.p->m_node_no);
    treeNodePtr.p->m_state = TreeNode::TN_INACTIVE;
  }

  if (data.m_frags_outstanding == 0) {
    jam();
    ndbrequire(requestPtr.p->m_outstanding);
    requestPtr.p->m_outstanding--;
  }

  abort(signal, requestPtr, errCode);
}

void Dbspj::scanFrag_execSCAN_NEXTREQ(Signal *signal, Ptr<Request> requestPtr,
                                      Ptr<TreeNode> treeNodePtr) {
  jam();
  Uint32 err = checkTableError(treeNodePtr);
  if (unlikely(err)) {
    jam();
    abort(signal, requestPtr, err);
    return;
  }

  ScanFragData &data = treeNodePtr.p->m_scanFrag_data;
  const ScanFragReq *org = reinterpret_cast<ScanFragReq *>(data.m_scanFragReq);
  ndbassert(data.m_frags_outstanding == 0);

  data.m_corrIdStart = 0;
  data.m_agg_range_cnt = 0;
  data.m_totalRows = 0;
  data.m_totalBytes = 0;
  data.m_rows_received = 0;
  data.m_rows_expecting = 0;

  if (data.m_frags_not_started == 0) {
    // Just complete those already ongoing
    jam();
    data.m_parallelism = data.m_fragCount - data.m_frags_complete;
  } else {
    jam();
    Uint32 availableBatchRows, availableBatchBytes;
    const Uint32 batchRows = scanFrag_getBatchSize(
        treeNodePtr, availableBatchBytes, availableBatchRows);

    // No batch buffer left
    if (unlikely(batchRows == 0)) {
      jam();
      return;
    }

    data.m_parallelism =
        scanFrag_parallelism(requestPtr, treeNodePtr, batchRows);

#ifdef DEBUG_SCAN_FRAGREQ
    DEBUG("::scanFrag_execSCAN_NEXTREQ() Asking for new batches from "
          << data.m_parallelism << " fragments with "
          << availableBatchRows / data.m_parallelism << " rows and "
          << availableBatchBytes / data.m_parallelism << " bytes.");
#endif
  }

  if (unlikely(data.m_parallelism == 0)) {
    jam();
    return;
  }

  Uint32 bs_rows =
      MIN(org->batch_size_rows / data.m_parallelism,
          MAX_PARALLEL_OP_PER_SCAN_SPJ);
  /* The correlation ids of the batch start at 0 here: keep the quotas of
   * all its fragments within them (scanFrag_corrIdLimit).  A leaf's
   * batch_size_rows is the API's rows per fragment times its fragments
   * per worker, which can pass MaxLeafCorrelationId. */
  const Uint32 corrIdLimit = scanFrag_corrIdLimit(treeNodePtr);
  if (corrIdLimit != 0) {
    bs_rows = MIN(bs_rows, corrIdLimit / data.m_parallelism);
  }
  const Uint32 bs_bytes = org->batch_size_bytes / data.m_parallelism;
  ndbassert(bs_rows > 0);

  /**
   * A SORTED_ORDER scan need to fetch one row at a time from the treeNode
   * to be ordered - See reasoning where we set the T_SORTED_ORDER bit.
   */
  if (treeNodePtr.p->m_bits & TreeNode::T_SORTED_ORDER &&
      requestPtr.p->m_bits & Request::RT_MULTI_SCAN) {
    bs_rows = 1;
  }

  const Uint32 sentFragCount = scanFrag_send_NEXTREQ(
      signal, requestPtr, treeNodePtr, data.m_parallelism, bs_bytes, bs_rows);

  Uint32 frags_started = 0;
  if (sentFragCount < data.m_parallelism) {
    /**
     * Then start new fragments until we reach data.m_parallelism.
     */
    jam();
    ndbassert(data.m_frags_not_started > 0);
    frags_started =
        scanFrag_send(signal, requestPtr, treeNodePtr,
                      data.m_parallelism - sentFragCount, bs_bytes, bs_rows,
                      err);
  }

  /**
   * sendSignal() or scanFrag_send() might have failed to send:
   * Check that we really did send something before
   * updating outstanding & active.
   */
  if (likely(sentFragCount + frags_started > 0)) {
    jam();
    ndbrequire(data.m_batch_chunks > 0);
    data.m_batch_chunks++;
    data.m_statNextRounds++;

    requestPtr.p->m_outstanding++;
    requestPtr.p->m_completed_tree_nodes.clear(treeNodePtr.p->m_node_no);
    ndbassert(treeNodePtr.p->m_state == TreeNode::TN_ACTIVE);
  }
  if (unlikely(err != 0)) {
    jam();  // After the accounting above, see scanFrag_send()
    abort(signal, requestPtr, err);
  }
}

/**
 * send SCAN_NEXTREQs to the number of fragments specified in
 * noOfFrags. Return number of REQs actually sent.
 */
Uint32 Dbspj::scanFrag_send_NEXTREQ(Signal *signal, Ptr<Request> requestPtr,
                                    Ptr<TreeNode> treeNodePtr, Uint32 noOfFrags,
                                    Uint32 bs_bytes, Uint32 bs_rows) {
  jam();
  ScanFragData &data = treeNodePtr.p->m_scanFrag_data;
  ScanFragNextReq *req =
      reinterpret_cast<ScanFragNextReq *>(signal->getDataPtrSend());
  req->requestInfo = 0;
  ScanFragNextReq::setCorrFactorFlag(req->requestInfo);
  req->transId1 = requestPtr.p->m_transId[0];
  req->transId2 = requestPtr.p->m_transId[1];
  req->batch_size_rows = bs_rows;
  req->batch_size_bytes = bs_bytes;

  Ptr<ScanFragHandle> fragPtr;
  Uint32 sentFragCount = 0;
  {
    /**
     * First, ask for more data from fragments that are already started.
     */
    Local_ScanFragHandle_list list(m_scanfraghandle_pool, data.m_fragments);
    list.first(fragPtr);
    while (sentFragCount < noOfFrags && !fragPtr.isNull()) {
      jam();
      ndbassert(fragPtr.p->m_state == ScanFragHandle::SFH_WAIT_NEXTREQ ||
                fragPtr.p->m_state == ScanFragHandle::SFH_COMPLETE ||
                fragPtr.p->m_state == ScanFragHandle::SFH_NOT_STARTED);
      if (fragPtr.p->m_state == ScanFragHandle::SFH_WAIT_NEXTREQ) {
        jam();

        req->variableData[0] = data.m_corrIdStart;
        fragPtr.p->m_state = ScanFragHandle::SFH_SCANNING;
        data.m_corrIdStart += bs_rows;
        data.m_frags_outstanding++;
        data.m_statNextReqs++;
        fragPtr.p->m_bsRows = bs_rows;
        fragPtr.p->m_bsBytes = bs_bytes;

        DEBUG("scanFrag_send_NEXTREQ to: "
              << hex << fragPtr.p->m_ref
              << ", m_node_no=" << treeNodePtr.p->m_node_no
              << ", senderData: " << req->senderData);

#ifdef DEBUG_SCAN_FRAGREQ
        printSCANFRAGNEXTREQ(stdout, &signal->theData[0],
                             ScanFragNextReq::SignalLength + 1, DBLQH);
#endif

        req->senderData = fragPtr.i;
        ndbrequire(refToMain(fragPtr.p->m_next_ref) != V_QUERY);
        sendSignal(fragPtr.p->m_next_ref, GSN_SCAN_NEXTREQ, signal,
                   ScanFragNextReq::SignalLength + 1, JBB);
        sentFragCount++;
      }
      list.next(fragPtr);
    }
  }
  return sentFragCount;
}

void Dbspj::scanFrag_complete(Signal *signal, Ptr<Request> requestPtr,
                              Ptr<TreeNode> treeNodePtr) {
  jam();
  ScanFragData &data = treeNodePtr.p->m_scanFrag_data;
  /**
   * Whenever DBDIH registered the scan. Testing for fragment handles
   * missed a scan that failed before its first handle was seized, and
   * the scan count in DBDIH never returned to 0 (R-2).
   */
  if (data.m_dihScanRegistered) {
    jam();
    data.m_dihScanRegistered = false;
    DihScanTabCompleteRep *rep =
        (DihScanTabCompleteRep *)signal->getDataPtrSend();
    rep->tableId = treeNodePtr.p->m_tableOrIndexId;
    rep->scanCookie = data.m_scanCookie;
    rep->schemaVersionCookie = data.m_schema_version_scanCookie;
    rep->jamBufferPtr = jamBuffer();

    EXECUTE_DIRECT_MT(DBDIH, GSN_DIH_SCAN_TAB_COMPLETE_REP, signal,
                      DihScanTabCompleteRep::SignalLength, 0);
  }
}

void Dbspj::scanFrag_abort(Signal *signal, Ptr<Request> requestPtr,
                           Ptr<TreeNode> treeNodePtr) {
  jam();
  // Correlation ids for deferred operations are allocated in the batch specific
  // arena. It is sufficient to release entire memory arena.
  m_arenaAllocator.release(treeNodePtr.p->m_batchArena);
  treeNodePtr.p->m_deferred.init();

  switch (treeNodePtr.p->m_state) {
    case TreeNode::TN_BUILDING:
    case TreeNode::TN_PREPARING:
    case TreeNode::TN_INACTIVE:
    case TreeNode::TN_COMPLETING:
    case TreeNode::TN_END:
      DEBUG("scanFrag_abort"
            << ", transId: " << hex << requestPtr.p->m_transId[0] << "," << hex
            << requestPtr.p->m_transId[1]
            << ", state: " << treeNodePtr.p->m_state);
      return;

    case TreeNode::TN_ACTIVE:
      jam();
      break;
  }

  ScanFragNextReq *req = CAST_PTR(ScanFragNextReq, signal->getDataPtrSend());
  req->requestInfo = 0;
  ScanFragNextReq::setCloseFlag(req->requestInfo, 1);
  req->transId1 = requestPtr.p->m_transId[0];
  req->transId2 = requestPtr.p->m_transId[1];
  req->batch_size_rows = 0;
  req->batch_size_bytes = 0;

  ScanFragData &data = treeNodePtr.p->m_scanFrag_data;
  Local_ScanFragHandle_list list(m_scanfraghandle_pool, data.m_fragments);
  Ptr<ScanFragHandle> fragPtr;

  Uint32 cnt_waiting = 0;
  Uint32 cnt_scanning = 0;
  for (list.first(fragPtr); !fragPtr.isNull(); list.next(fragPtr)) {
    switch (fragPtr.p->m_state) {
      case ScanFragHandle::SFH_SCANNING_WAIT_CLOSE:
        ndbabort();
        break;
      case ScanFragHandle::SFH_NOT_STARTED:
      case ScanFragHandle::SFH_COMPLETE:
        jam();
        break;
      case ScanFragHandle::SFH_WAIT_CLOSE:
        /**
         * A maxRows close, already counted in m_frags_outstanding (this
         * is the only abort of the request). Its reply is outstanding
         * like a scan batch.
         */
        jam();
        cnt_scanning++;
        break;
      case ScanFragHandle::SFH_WAIT_NEXTREQ:
        jam();
        cnt_waiting++;               // was idle...
        data.m_frags_outstanding++;  // is closing
        goto do_abort;
      case ScanFragHandle::SFH_SCANNING:
        jam();
        cnt_scanning++;
        goto do_abort;
      do_abort:
        req->senderData = fragPtr.i;
        if (refToMain(fragPtr.p->m_next_ref) != V_QUERY) {
          jam();
          sendSignal(fragPtr.p->m_next_ref, GSN_SCAN_NEXTREQ, signal,
                     ScanFragNextReq::SignalLength, JBB);
          fragPtr.p->m_state = ScanFragHandle::SFH_WAIT_CLOSE;
        } else {
          jam();
          /**
           * We don't know where the SCAN_FRAGREQ is executing yet. We will
           * be informed of this when the SCAN_FRAGCONF is received.
           * We will handle the close sending when this signal is received.
           */
          ndbrequire(fragPtr.p->m_state == ScanFragHandle::SFH_SCANNING);
          fragPtr.p->m_state = ScanFragHandle::SFH_SCANNING_WAIT_CLOSE;
        }
        break;
    }
  }

  if (cnt_scanning == 0) {
    if (cnt_waiting > 0) {
      /**
       * If all were waiting...this should increase m_outstanding
       */
      jam();
      requestPtr.p->m_outstanding++;
    } else {
      /**
       * All fragments are either complete or not yet started, so there is
       * nothing to abort.
       */
      jam();
      ndbassert(data.m_frags_not_started > 0);
      ndbrequire(requestPtr.p->m_cnt_active);
      DEC_CNT_ACTIVE(requestPtr.p, "scanFrag_abort",
                     treeNodePtr.p->m_node_no);
      treeNodePtr.p->m_state = TreeNode::TN_INACTIVE;
    }
  }
}

Uint32 Dbspj::scanFrag_execNODE_FAILREP(Signal *signal, Ptr<Request> requestPtr,
                                        Ptr<TreeNode> treeNodePtr,
                                        const NdbNodeBitmask nodes) {
  jam();

  switch (treeNodePtr.p->m_state) {
    case TreeNode::TN_PREPARING:
    case TreeNode::TN_INACTIVE:
      return 1;

    case TreeNode::TN_BUILDING:
    case TreeNode::TN_COMPLETING:
    case TreeNode::TN_END:
      return 0;

    case TreeNode::TN_ACTIVE:
      jam();
      break;
  }

  Uint32 sum = 0;
  ScanFragData &data = treeNodePtr.p->m_scanFrag_data;
  Local_ScanFragHandle_list list(m_scanfraghandle_pool, data.m_fragments);
  Ptr<ScanFragHandle> fragPtr;

  Uint32 save0 = data.m_frags_outstanding;
  Uint32 save1 = data.m_frags_complete;

  for (list.first(fragPtr); !fragPtr.isNull(); list.next(fragPtr)) {
    if (nodes.get(refToNode(fragPtr.p->m_ref)) == false) {
      jam();
      /**
       * No action needed
       */
      continue;
    }

    switch (fragPtr.p->m_state) {
      case ScanFragHandle::SFH_NOT_STARTED:
        jam();
        ndbrequire(data.m_frags_complete < data.m_fragCount);
        data.m_frags_complete++;
        ndbrequire(data.m_frags_not_started > 0);
        data.m_frags_not_started--;
        [[fallthrough]];
      case ScanFragHandle::SFH_COMPLETE:
        jam();
        sum++;  // indicate that we should abort
        /**
         * we could keep list of all fragments...
         *   or execute DIGETNODES again...
         *   but for now, we don't
         */
        break;
      case ScanFragHandle::SFH_WAIT_CLOSE:
      case ScanFragHandle::SFH_SCANNING:
      case ScanFragHandle::SFH_SCANNING_WAIT_CLOSE:
        jam();
        ndbrequire(data.m_frags_outstanding > 0);
        data.m_frags_outstanding--;
        [[fallthrough]];
      case ScanFragHandle::SFH_WAIT_NEXTREQ:
        jam();
        sum++;
        ndbrequire(data.m_frags_complete < data.m_fragCount);
        data.m_frags_complete++;
        break;
    }
    fragPtr.p->m_ref = 0;
    fragPtr.p->m_next_ref = 0;
    fragPtr.p->m_state = ScanFragHandle::SFH_COMPLETE;
  }

  if (save0 != 0 && data.m_frags_outstanding == 0) {
    jam();
    ndbrequire(requestPtr.p->m_outstanding);
    requestPtr.p->m_outstanding--;
  }

  if (save1 != 0 &&
      data.m_fragCount == (data.m_frags_complete + data.m_frags_not_started)) {
    jam();
    ndbrequire(requestPtr.p->m_cnt_active);
    DEC_CNT_ACTIVE(requestPtr.p, "scanFrag_NODE_FAILREP",
                   treeNodePtr.p->m_node_no);
    treeNodePtr.p->m_state = TreeNode::TN_INACTIVE;
  }

  return sum;
}

void Dbspj::scanFrag_release_rangekeys(Ptr<Request> requestPtr,
                                       Ptr<TreeNode> treeNodePtr) {
  jam();
  DEBUG("scanFrag_release_rangekeys(), tree node "
        << treeNodePtr.i << " m_node_no: " << treeNodePtr.p->m_node_no);

  ScanFragData &data = treeNodePtr.p->m_scanFrag_data;
  Local_ScanFragHandle_list list(m_scanfraghandle_pool, data.m_fragments);
  Ptr<ScanFragHandle> fragPtr;

  if (treeNodePtr.p->m_bits & TreeNode::T_PRUNE_PATTERN) {
    jam();
    for (list.first(fragPtr); !fragPtr.isNull(); list.next(fragPtr)) {
      if (fragPtr.p->m_rangePtrI != RNIL) {
        releaseSection(fragPtr.p->m_rangePtrI);
        fragPtr.p->m_rangePtrI = RNIL;
        fragPtr.p->m_rangeCnt = 0;
      }
      if (fragPtr.p->m_paramPtrI != RNIL) {
        releaseSection(fragPtr.p->m_paramPtrI);
        fragPtr.p->m_paramPtrI = RNIL;
      }
    }
  } else {
    /**
     * Range scan is not 'pruned' -> the first fragment(only) hold
     * the keys to be used for all fragments.
     */
    jam();
    if (!list.first(fragPtr)) return;
    if (fragPtr.p->m_rangePtrI != RNIL) {
      releaseSection(fragPtr.p->m_rangePtrI);
      fragPtr.p->m_rangePtrI = RNIL;
      fragPtr.p->m_rangeCnt = 0;
    }
    if (fragPtr.p->m_paramPtrI != RNIL) {
      releaseSection(fragPtr.p->m_paramPtrI);
      fragPtr.p->m_paramPtrI = RNIL;
    }
  }

  if (data.m_rangePtrISave != RNIL) {
    releaseSection(data.m_rangePtrISave);
  }
  if (data.m_paramPtrISave != RNIL) {
    releaseSection(data.m_paramPtrISave);
  }
  data.m_rangePtrISave = RNIL;
  data.m_paramPtrISave = RNIL;
  data.m_rangeCntSave = 0;
}

/**
 * Parent batch has completed, and will not refetch (X-joined) results
 * from its children. Release & reset range keys and parameters which are
 * unsent or we have kept for possible resubmits.
 */
void Dbspj::scanFrag_parent_batch_cleanup(Ptr<Request> requestPtr,
                                          Ptr<TreeNode> treeNodePtr,
                                          bool done) {
  DEBUG("scanFrag_parent_batch_cleanup");
  ScanFragData &data = treeNodePtr.p->m_scanFrag_data;
  scanFrag_release_rangekeys(requestPtr, treeNodePtr);

  // The outer-join agg match bitmask is consumed when the leaf scan
  // completes each sub-batch.  Reset unconditionally so it starts
  // fresh for the next round of parent rows.
  data.m_agg_range_cnt = 0;

  if (done) {
    // Reset client batch state counters
    data.m_corrIdStart = 0;
    data.m_totalRows = 0;
    data.m_totalBytes = 0;
  }
}

/**
 * Do final cleanup of specified TreeNode. There will be no
 * more (re-)execution of either this TreeNode nor other,
 * so no need to re-init for further execution.
 */
/**
 * RONDB-1124: one line in the node log on what the batches of a table
 * scan did in its request, when DUMP 2651 1 asked for it. Called when
 * the request ends (scanFrag_cleanup).
 *
 * "batch" is the batch of the scan, which each round divides over the
 * fragments it scans at once. A round is one set of fragment requests
 * and continuations after which the scan reports its batch. "more" are
 * the answers of fragment scans that had more rows, by what stopped
 * them: the rows of their part of the batch, its bytes, or neither.
 */
void Dbspj::scanFrag_printBatchStats(Ptr<Request> requestPtr,
                                     Ptr<TreeNode> treeNodePtr) {
  const ScanFragData &data = treeNodePtr.p->m_scanFrag_data;
  if (data.m_statFragReqs == 0) {
    return;  // Never started, or not built
  }
  const ScanFragReq *org =
      reinterpret_cast<const ScanFragReq *>(data.m_scanFragReq);
  const Uint32 rounds = data.m_statStarts + data.m_statNextRounds;
  const Uint64 rowsPerRound = (rounds > 0) ? (data.m_statRows / rounds) : 0;
  const char *kind = "joined table";
  if (treeNodePtr.p->m_parentPtrI == RNIL) {
    kind = "first table";
  } else if (scanFrag_corrIdLimit(treeNodePtr) == 0) {
    kind = "aggregated table";  // A leaf whose rows stay in the data node
  }
  g_eventLogger->info(
      "SPJ batch stats (%u): request %u node %u (%s%s) table %u,"
      " %u fragments, %u at once, batch %u rows %u bytes;"
      " started %u, continued %u, rounds %u;"
      " fragment requests %u, continuations %u;"
      " rows %llu, bytes %llu, rows per round %llu;"
      " more: %u on rows, %u on bytes, %u other;"
      " first match: %u batches on one fragment first, %llu keys removed;"
      " NULL rows %llu in %u signals",
      instance(), requestPtr.i, treeNodePtr.p->m_node_no, kind,
      (treeNodePtr.p->m_cteId != RNIL) ? ", in a CTE body" : "",
      treeNodePtr.p->m_tableOrIndexId, data.m_fragCount,
      data.m_fixedParallelism, org->batch_size_rows, org->batch_size_bytes,
      data.m_statStarts, data.m_statNextRounds, rounds, data.m_statFragReqs,
      data.m_statNextReqs, data.m_statRows, data.m_statBytes, rowsPerRound,
      data.m_statMoreRows, data.m_statMoreBytes, data.m_statMoreOther,
      data.m_statDfmBatches, data.m_statKeysRemoved, data.m_statNullRows,
      data.m_statNullRowSignals);
}

void Dbspj::scanFrag_cleanup(Ptr<Request> requestPtr,
                             Ptr<TreeNode> treeNodePtr) {
  ScanFragData &data = treeNodePtr.p->m_scanFrag_data;
  DEBUG("scanFrag_cleanup");

  if (unlikely(c_batchStatsPrint)) {
    scanFrag_printBatchStats(requestPtr, treeNodePtr);
  }

  /**
   * Range keys has been collected wherever there are uncompleted
   * parent batches...release them to avoid memleak.
   */
  scanFrag_release_rangekeys(requestPtr, treeNodePtr);

  /**
   * Disallow referring the fragPtr memory object from incoming signals.
   */
  {
    Local_ScanFragHandle_list list(m_scanfraghandle_pool, data.m_fragments);
    Ptr<ScanFragHandle> fragPtr;
    for (list.first(fragPtr); !fragPtr.isNull(); list.next(fragPtr)) {
      removeGuardedPtr(fragPtr);
    }
  }

  if (treeNodePtr.p->m_bits & TreeNode::T_PRUNE_PATTERN) {
    jam();
    LocalArenaPool<DataBufferSegment<14>> pool(requestPtr.p->m_arena,
                                               m_dependency_map_pool);
    Local_pattern_store pattern(pool, data.m_prunePattern);
    pattern.release();
  } else if (treeNodePtr.p->m_bits & TreeNode::T_CONST_PRUNE) {
    jam();
    if (data.m_constPrunePtrI != RNIL) {
      jam();
      releaseSection(data.m_constPrunePtrI);
      data.m_constPrunePtrI = RNIL;
    }
  }

  cleanup_common(requestPtr, treeNodePtr);
}

bool Dbspj::scanFrag_checkNode(const Ptr<Request> requestPtr,
                               const Ptr<TreeNode> treeNodePtr) {
  jam();
  if (treeNodePtr.p->m_state != TreeNode::TN_ACTIVE) {
    return true;
  }

  bool checkResult = true;

  {
    ScanFragData &data = treeNodePtr.p->m_scanFrag_data;
    Local_ScanFragHandle_list list(m_scanfraghandle_pool, data.m_fragments);
    Ptr<ScanFragHandle> fragPtr;

    Uint32 frags_not_started = 0;
    Uint32 frags_outstanding_scan = 0;
    Uint32 frags_outstanding_close = 0;
    Uint32 frags_waiting = 0;
    Uint32 frags_completed = 0;

    Uint32 fragCount = 0;

    for (list.first(fragPtr); !fragPtr.isNull(); list.next(fragPtr)) {
      fragCount++;
      switch (fragPtr.p->m_state) {
        case ScanFragHandle::SFH_NOT_STARTED:
          jam();
          frags_not_started++;
          break;
        case ScanFragHandle::SFH_SCANNING:
          jam();
          frags_outstanding_scan++;
          break;
        case ScanFragHandle::SFH_WAIT_CLOSE:
        case ScanFragHandle::SFH_SCANNING_WAIT_CLOSE:
          jam();
          frags_outstanding_close++;
          break;
        case ScanFragHandle::SFH_WAIT_NEXTREQ:
          jam();
          frags_waiting++;
          break;
        case ScanFragHandle::SFH_COMPLETE:
          jam();
          frags_completed++;
          break;
        default:
          checkResult &= spjCheck(false);
          break;
      }
    }

    /**
     * Compare counters to state, state must be valid
     * at all stable points in time for execNODE_FAILREP
     * handling
     */
    checkResult &= spjCheck(data.m_frags_not_started == frags_not_started);
    checkResult &= spjCheck(data.m_frags_outstanding ==
                            (frags_outstanding_scan + frags_outstanding_close));
    checkResult &= spjCheck(data.m_frags_complete == frags_completed);
  }

  return checkResult;
}

void Dbspj::scanFrag_dumpNode(const Ptr<Request> requestPtr,
                              const Ptr<TreeNode> treeNodePtr) {
  jam();

  /* Non const ref due to list iteration below */
  ScanFragData &data = treeNodePtr.p->m_scanFrag_data;

  g_eventLogger->info(
      "DBSPJ %u :       ScanFrag fragCount %u frags_complete %u "
      "frags_outstanding %u frags_not_started %u ",
      instance(), data.m_fragCount, data.m_frags_complete,
      data.m_frags_outstanding, data.m_frags_not_started);
  g_eventLogger->info(
      "DBSPJ %u :       parallelism %u rows_expecting %u "
      "rows_received %u",
      instance(), data.m_parallelism, data.m_rows_expecting,
      data.m_rows_received);
  g_eventLogger->info(
      "DBSPJ %u :       totalRows %u totalBytes %u "
      "constPrunePtrI %u",
      instance(), data.m_totalRows, data.m_totalBytes, data.m_constPrunePtrI);
  {
    Local_ScanFragHandle_list list(m_scanfraghandle_pool, data.m_fragments);
    Ptr<ScanFragHandle> fragPtr;
    for (list.first(fragPtr); !fragPtr.isNull(); list.next(fragPtr)) {
      dumpScanFragHandle(fragPtr);
    }
  }
}

/**
 * END - MODULE SCAN FRAGMENT
 */

/**
 * Static OpInfo handling
 */
const Dbspj::OpInfo *Dbspj::getOpInfo(Uint32 op) {
  DEBUG("getOpInfo(" << op << ")");
  switch (op) {
    case QueryNode::QN_LOOKUP:
      return &Dbspj::g_LookupOpInfo;
    case QueryNode::QN_SCAN_FRAG_v1:
      return NULL;  // Deprecated, converted into QN_SCAN_FRAG
    case QueryNode::QN_SCAN_INDEX_v1:
      return NULL;  // Deprecated, converted into QN_SCAN_FRAG
    case QueryNode::QN_SCAN_FRAG:
      return &Dbspj::g_ScanFragOpInfo;
    case QueryNode::QN_CTE_LOOKUP:
      return &Dbspj::g_CteLookupOpInfo;
    case QueryNode::QN_CTE_SUBTREE:
      return &Dbspj::g_CteSubtreeOpInfo;
    case QueryNode::QN_CTE_SCAN:
      return &Dbspj::g_CteScanOpInfo;
    default:
      return 0;
  }
}

/**
 * MODULE COMMON PARSE/UNPACK
 */

/**
 * True if a read list from the API asks DBTUP for FLUSH_AI. DBTUP then
 * sends the row read so far to the block reference that follows in the
 * list, i.e. to any block the API chooses (P-16). FLUSH_AI is only for
 * DBSPJ itself to add. The list is walked as DBTUP reads it, so that a
 * bitmap word is never taken for a header: READ_PACKED and AGG_RESULT
 * are followed by their bitmap, ANY_VALUE by its value, and a partial
 * read of a column by its position.
 */
static bool readListHasFlushAI(const Uint32 *list, Uint32 len) {
  Uint32 i = 0;
  while (i < len) {
    const AttributeHeader ah(list[i++]);
    const Uint32 attrId = ah.getAttributeId();
    switch (attrId) {
      case AttributeHeader::FLUSH_AI:
        return true;
      case AttributeHeader::READ_PACKED:
      case AttributeHeader::AGG_RESULT:
        i += ah.getByteSize() / 4;
        break;
      case AttributeHeader::ANY_VALUE:
        i += 1;
        break;
      default:
        if (attrId < MAX_ATTRIBUTES_IN_TABLE &&
            ah.getPartialReadWriteFlag() != 0) {
          i += 1;
        }
        break;
    }
  }
  return false;
}

/**
 *  @returns dstLen + 1 on error
 */
static Uint32 unpackList(Uint32 dstLen, Uint32 *dst, Dbspj::DABuffer &buffer) {
  const Uint32 *ptr = buffer.ptr;
  if (likely(ptr != buffer.end)) {
    Uint32 tmp = *ptr++;
    Uint32 cnt = tmp & 0xFFFF;

    *dst++ = (tmp >> 16);  // Store first
    DEBUG("cnt: " << cnt << " first: " << (tmp >> 16));

    if (cnt > 1) {
      Uint32 len = cnt / 2;
      if (unlikely(cnt >= dstLen || (ptr + len > buffer.end))) goto error;

      cnt--;  // subtract item stored in header

      for (Uint32 i = 0; i < cnt / 2; i++) {
        *dst++ = (*ptr) & 0xFFFF;
        *dst++ = (*ptr) >> 16;
        ptr++;
      }

      if (cnt & 1) {
        *dst++ = *ptr & 0xFFFF;
        ptr++;
      }

      cnt++;  // re-add item stored in header
    }
    buffer.ptr = ptr;
    return cnt;
  }
  return 0;

error:
  return dstLen + 1;
}

/**
 * A row has at most a header per column and the correlation id; a longer
 * one would overwrite the caller's stack array of 'maxCnt' offsets (P-17).
 * Every column takes at least a word, so only a row of more than 'maxCnt'
 * words can have more columns: buildRowHeader() has those counted here.
 */
void Dbspj::requireRowColumnCount(LinearSectionPtr ptr, Uint32 maxCnt) {
  Uint32 cnt = 0;
  Uint32 offset = 0;
  do {
    cnt++;
    offset += 1 + AttributeHeader::getDataSize(ptr.p[offset]);
  } while (offset < ptr.sz);
  ndbrequire(cnt <= maxCnt);
}

/**
 * This function takes an array of attrinfo, and builds "header"
 *   which can be used to do random access inside the row
 */
Uint32 Dbspj::buildRowHeader(RowPtr::Header *header, LinearSectionPtr ptr,
                             Uint32 maxCnt) {
  if (unlikely(ptr.sz > maxCnt)) {
    requireRowColumnCount(ptr, maxCnt);
  }
  const Uint32 *src = ptr.p;
  const Uint32 len = ptr.sz;
  Uint32 *dst = header->m_offset;
  const Uint32 *const save = dst;
  Uint32 offset = 0;
  jamDebug();
  do {
    jamDataDebug(offset);
    *dst++ = offset;
    const Uint32 tmp = *src++;
    const Uint32 tmp_len = AttributeHeader::getDataSize(tmp);
    offset += 1 + tmp_len;
    src += tmp_len;
  } while (offset < len);

  return header->m_len = static_cast<Uint32>(dst - save);
}

/**
 * This function takes the 'cnt' parameter values (attrinfo) from the API
 *   at 'src' and builds "header" which can be used to do random access
 *   among them. Every value must end before 'end' (P-4). 'src' is moved
 *   past the values.
 */
Uint32 Dbspj::buildParamRowHeader(RowPtr::Header *header, const Uint32 *&src,
                                  const Uint32 *end, Uint32 cnt) {
  const Uint32 *_src = src;
  Uint32 *dst = header->m_offset;
  Uint32 offset = 0;
  for (Uint32 i = 0; i < cnt; i++) {
    if (unlikely(_src >= end)) {
      jam();
      return DbspjErr::InvalidTreeParametersSpecification;
    }
    *dst++ = offset;
    Uint32 tmp = *_src++;
    Uint32 tmp_len = AttributeHeader::getDataSize(tmp);
    if (unlikely(tmp_len > Uint32(end - _src))) {
      jam();
      return DbspjErr::InvalidTreeParametersSpecification;
    }
    offset += 1 + tmp_len;
    _src += tmp_len;
  }
  header->m_len = cnt;
  src = _src;
  return 0;
}

Uint32 Dbspj::appendToPattern(Local_pattern_store &pattern, DABuffer &tree,
                              Uint32 len) {
  jam();
  if (unlikely(tree.ptr + len > tree.end))
    return DbspjErr::InvalidTreeNodeSpecification;

  if (ERROR_INSERTED_CLEAR(17008)) {
    g_eventLogger->info(
        "Injecting OutOfQueryMemory error 17008 at line %d file %s", __LINE__,
        __FILE__);
    jam();
    return DbspjErr::OutOfQueryMemory;
  }
  if (unlikely(pattern.append(tree.ptr, len) == 0))
    return DbspjErr::OutOfQueryMemory;

  tree.ptr += len;
  return 0;
}

Uint32 Dbspj::appendParamToPattern(Local_pattern_store &dst,
                                   const RowPtr::Row &row, Uint32 col) {
  jam();
  if (unlikely(col >= row.m_header->m_len)) {
    jam();  // P_PARAM index beyond the parameters (P-4)
    return DbspjErr::InvalidPattern;
  }
  Uint32 offset = row.m_header->m_offset[col];
  const Uint32 *ptr = row.m_data + offset;
  Uint32 len = AttributeHeader::getDataSize(*ptr++);
  /* Param COL's converted to DATA when appended to pattern */
  Uint32 info = QueryPattern::data(len);

  if (ERROR_INSERTED_CLEAR(17009)) {
    g_eventLogger->info(
        "Injecting OutOfQueryMemory error 17009 at line %d file %s", __LINE__,
        __FILE__);
    jam();
    return DbspjErr::OutOfQueryMemory;
  }

  return dst.append(&info, 1) && dst.append(ptr, len)
             ? 0
             : DbspjErr::OutOfQueryMemory;
}

#ifdef ERROR_INSERT
static int fi_cnt = 0;
bool Dbspj::appendToSection(Uint32 &firstSegmentIVal, const Uint32 *src,
                            Uint32 len) {
  if (ERROR_INSERTED(17510) && fi_cnt++ % 13 == 0) {
    jam();
    g_eventLogger->info(
        "Injecting appendToSection error 17510 at line %d file %s", __LINE__,
        __FILE__);
    return false;
  } else {
    return SimulatedBlock::appendToSection(firstSegmentIVal, src, len);
  }
}
#endif

Uint32 Dbspj::appendParamHeadToPattern(Local_pattern_store &dst,
                                       const RowPtr::Row &row, Uint32 col) {
  jam();
  if (unlikely(col >= row.m_header->m_len)) {
    jam();  // P_PARAM_HEADER index beyond the parameters (P-4)
    return DbspjErr::InvalidPattern;
  }
  Uint32 offset = row.m_header->m_offset[col];
  const Uint32 *ptr = row.m_data + offset;
  Uint32 len = AttributeHeader::getDataSize(*ptr);
  /* Param COL's converted to DATA when appended to pattern */
  Uint32 info = QueryPattern::data(len + 1);

  if (ERROR_INSERTED_CLEAR(17010)) {
    g_eventLogger->info(
        "Injecting OutOfQueryMemory error 17010 at line %d file %s", __LINE__,
        __FILE__);
    jam();
    return DbspjErr::OutOfQueryMemory;
  }

  return dst.append(&info, 1) && dst.append(ptr, len + 1)
             ? 0
             : DbspjErr::OutOfQueryMemory;
}

Uint32 Dbspj::appendReaderToSection(Uint32 &ptrI, SectionReader &reader,
                                    Uint32 len) {
  while (len > 0) {
    jam();
    const Uint32 *readPtr;
    Uint32 readLen;
    ndbrequire(reader.getWordsPtr(len, readPtr, readLen));
    if (unlikely(!appendToSection(ptrI, readPtr, readLen)))
      return DbspjErr::OutOfSectionMemory;
    len -= readLen;
  }
  return 0;
}

void Dbspj::getCorrelationData(const RowPtr::Row &row, Uint32 col,
                               Uint32 &correlationNumber) {
  /**
   * TODO handle errors
   */
  Uint32 offset = row.m_header->m_offset[col];
  jamDebug();
  jamDataDebug(offset);
  Uint32 tmp = row.m_data[offset];
  Uint32 len = AttributeHeader::getDataSize(tmp);
  ndbrequire(len == 1);
  ndbrequire(AttributeHeader::getAttributeId(tmp) ==
             AttributeHeader::CORR_FACTOR32);
  correlationNumber = row.m_data[offset + 1];
}

/**
 * The column accessors below take 'col' from a pattern in the query
 * tree, so it is checked against the columns of the row (the linked
 * attributes of a parent row, or the key parameters) before use (P-4,
 * P-9).
 */
Uint32 Dbspj::appendColToSection(Uint32 &dst, const RowPtr::Row &row,
                                 Uint32 col, bool &hasNull) {
  jam();
  if (unlikely(col >= row.m_header->m_len)) {
    jam();
    return DbspjErr::InvalidPattern;
  }
  Uint32 offset = row.m_header->m_offset[col];
  const Uint32 *ptr = row.m_data + offset;
  Uint32 len = AttributeHeader::getDataSize(*ptr++);
  if (unlikely(len == 0)) {
    jam();
    hasNull = true;  // NULL-value in key
    return 0;
  }
  return appendToSection(dst, ptr, len) ? 0 : DbspjErr::OutOfSectionMemory;
}

Uint32 Dbspj::appendAttrinfoToSection(Uint32 &dst, const RowPtr::Row &row,
                                      Uint32 col, bool &hasNull) {
  jam();
  if (unlikely(col >= row.m_header->m_len)) {
    jam();
    return DbspjErr::InvalidPattern;
  }
  Uint32 offset = row.m_header->m_offset[col];
  const Uint32 *ptr = row.m_data + offset;
  Uint32 len = AttributeHeader::getDataSize(*ptr);
  if (unlikely(len == 0)) {
    jam();
    hasNull = true;  // NULL-value in key
  }
  return appendToSection(dst, ptr, 1 + len) ? 0 : DbspjErr::OutOfSectionMemory;
}

Uint32 Dbspj::appendAttrinfoWithTableMeta(
    Uint32 &dst, const RowPtr::Row &row,
    Uint32 col, Uint32 tableId, Uint32 schemaVersion, bool &hasNull) {
  jam();
  Uint32 meta[2] = {tableId, schemaVersion};
  if (unlikely(!appendToSection(dst, meta, 2)))
    return DbspjErr::OutOfSectionMemory;
  return appendAttrinfoToSection(dst, row, col, hasNull);
}

void Dbspj::cteVirtTypeInfo(Ptr<TreeNode> srcNode,
                             const Uint32 *&virtInfoOut,
                             Uint32 &numColsOut) const {
  if (srcNode.p->m_info == &g_CteScanOpInfo) {
    virtInfoOut = srcNode.p->m_cteScan_data.m_virtTypeInfo;
    numColsOut = srcNode.p->m_cteScan_data.m_numResultCols;
  } else if (srcNode.p->m_info == &g_CteLookupOpInfo) {
    virtInfoOut = srcNode.p->m_cteLookup_data.m_virtTypeInfo;
    numColsOut = srcNode.p->m_cteLookup_data.m_numResultCols;
  } else {
    /* Caller guards on m_primaryTableId == 0; only CTE ops set that. */
    ndbabort();
  }
}

Uint32 Dbspj::appendCteAttrinfoWithVirtMeta(
    Uint32 &dst, const RowPtr::Row &row,
    Uint32 col, Ptr<TreeNode> srcNode, bool &hasNull) {
  jam();
  const Uint32 *virtInfo = nullptr;
  Uint32 numCols = 0;
  cteVirtTypeInfo(srcNode, virtInfo, numCols);
  ndbrequire(virtInfo != nullptr);
  if (unlikely(col >= numCols)) {
    jam();  // P_ATTRINFO beyond the CTE's result columns (P-15)
    return DbspjErr::InvalidPattern;
  }
  Uint32 meta[2] = { virtInfo[col * 2], virtInfo[col * 2 + 1] };
  if (unlikely(!appendToSection(dst, meta, 2)))
    return DbspjErr::OutOfSectionMemory;
  return appendAttrinfoToSection(dst, row, col, hasNull);
}

/**
 * 'PkCol' is the composite NDB$PK column in an unique index consisting of
 * a fragment id and the composite PK value (all PK columns concatenated)
 */
Uint32 Dbspj::appendPkColToSection(Uint32 &dst, const RowPtr::Row &row,
                                   Uint32 col) {
  jam();
  if (unlikely(col >= row.m_header->m_len)) {
    jam();
    return DbspjErr::InvalidPattern;
  }
  Uint32 offset = row.m_header->m_offset[col];
  Uint32 tmp = row.m_data[offset];
  Uint32 len = AttributeHeader::getDataSize(tmp);
  if (unlikely(len <= 1)) {
    /**
     * NULL-value in PkKey is an error. P_UNQ_PK on a column that is
     * not the NDB$PK of a unique index, e.g. an INT (P-9).
     */
    jam();
    return DbspjErr::InvalidPattern;
  }
  return appendToSection(dst, row.m_data + offset + 2, len - 1)
             ? 0
             : DbspjErr::OutOfSectionMemory;
}

/**
 * emitNullAttrinfo
 *
 * Emit a synthetic NULL attribute for a given attrId: optional
 * CteLinkedAttr typed prefix followed by an AttributeHeader with length 0.
 * Synthetic NULL linked columns must be distinguishable from real table
 * linked columns, so they never use a raw [0][0] metadata prefix.
 */
Uint32 Dbspj::emitNullAttrinfo(Uint32 &dst, Uint32 attrId,
                                bool &hasNull, bool addTableMeta) {
  jam();
  if (addTableMeta) {
    Uint32 meta[2];
    meta[0] = CteLinkedAttr::encodeWord0(NDB_TYPE_BIGINT, 8);
    meta[1] = CteLinkedAttr::encodeWord1(0);
    if (unlikely(!appendToSection(dst, meta, 2)))
      return DbspjErr::OutOfSectionMemory;
  }
  AttributeHeader ah(attrId, 0);
  if (unlikely(!appendToSection(dst, &ah.m_value, 1)))
    return DbspjErr::OutOfSectionMemory;
  hasNull = true;
  return 0;
}

/**
 * emitNullFromParent
 *
 * The referenced parent node is an unmatched or unreachable intermediate
 * in a chained outer join. Consumes the trailing P_COL/P_ATTRINFO token
 * from the pattern and emits a NULL attribute (with dummy table metadata
 * if addTableMeta is set).
 */
Uint32 Dbspj::emitNullFromParent(
    Uint32 &dst, Local_pattern_store &pattern,
    Local_pattern_store::ConstDataBufferIterator &it,
    bool &hasNull, bool addTableMeta) {
  jam();
  if (unlikely(it.isNull())) {
    DEBUG_CRASH();
    return DbspjErr::InvalidPattern;
  }
  Uint32 info = *it.data;
  Uint32 subType = QueryPattern::getType(info);
  Uint32 subVal = QueryPattern::getLength(info);
  pattern.next(it);

  if (subType == QueryPattern::P_ATTRINFO) {
    return emitNullAttrinfo(dst, subVal, hasNull, addTableMeta);
  }
  if (subType == QueryPattern::P_COL) {
    hasNull = true;
    return 0;
  }
  DEBUG_CRASH();
  return DbspjErr::InvalidPattern;
}

Uint32 Dbspj::appendFromParent(Uint32 &dst, Local_pattern_store &pattern,
                               Local_pattern_store::ConstDataBufferIterator &it,
                               Uint32 levels, const RowPtr &rowptr,
                               bool &hasNull, bool addTableMeta,
                               Uint32 parentLevelAdjust,
                               Uint64 nullNodes,
                               Uint32 nullOwnerParentPtrI) {
  jam();
  Ptr<TreeNode> treeNodePtr;
  ndbrequire(m_treenode_pool.getPtr(treeNodePtr, rowptr.m_src_node_ptrI));
  Uint32 corrVal = rowptr.m_src_correlation;
  RowPtr targetRow;

  /**
   * parentLevelAdjust is used for chained outer join null propagation.
   * When an intermediate outer join node has no match and we propagate
   * a null row to the aggregate leaf, the rowRef comes from a higher-level
   * ancestor than the pattern expects. Subtract the adjustment to
   * compensate. If levels becomes 0, read from rowRef directly.
   *
   * If levels < parentLevelAdjust, the referenced node is between the
   * rowRef source and the leaf's parent.  That does not make it NULL:
   * only the nodes in nullNodes have no row, the unmatched node and those
   * below it.  A node above the unmatched one is a lookup that found its
   * row, since the rowRef comes from the nearest scan above the unmatched
   * node and handleAggAncestorComplete sends no NULL row when a lookup in
   * between has no match.  Taking it as NULL gave `supplier, nation, LEFT
   * customer, LEFT nation` one group with a NULL nation name for the
   * suppliers without a customer (RONDB-1124).
   */
  if (unlikely(nullNodes != 0 && levels < parentLevelAdjust)) {
    jam();
    /* The node the value comes from: `levels` above the parent of the
     * node that owns the pattern. */
    Ptr<TreeNode> refPtr;
    if (unlikely(nullOwnerParentPtrI == RNIL)) {
      DEBUG_CRASH();
      return DbspjErr::InvalidPattern;
    }
    ndbrequire(m_treenode_pool.getPtr(refPtr, nullOwnerParentPtrI));
    for (Uint32 i = 0; i < levels; i++) {
      jam();
      if (unlikely(refPtr.p->m_parentPtrI == RNIL)) {
        DEBUG_CRASH();
        return DbspjErr::InvalidPattern;
      }
      ndbrequire(m_treenode_pool.getPtr(refPtr, refPtr.p->m_parentPtrI));
    }
    ndbassert(refPtr.p->m_node_no < 64);
    const Uint32 *refRow = nullptr;
    if ((nullNodes & (1ULL << refPtr.p->m_node_no)) == 0) {
      jam();
      /**
       * A lookup row has the row number of its parent row
       * (lookup_parent_row), so the row of this node is in its map at the
       * row number of the scan's row.  The node buffers its rows: this
       * pattern steps into it, which made expand() set T_BUFFER_ROW and
       * T_BUFFER_MAP when the request was built.
       */
      const Uint32 pos = corrVal & 0xFFFF;
      if (refPtr.p->m_rows.m_type == RowCollection::COLLECTION_MAP &&
          !refPtr.p->m_rows.m_map.isNull() &&
          pos < refPtr.p->m_rows.m_map.m_size) {
        jam();
        RowRef ref;
        refPtr.p->m_rows.m_map.copyto(ref);
        const Uint32 *const mapptr = get_row_ptr(ref);
        if (!RowMap::isNull(mapptr, pos)) {
          jam();
          refPtr.p->m_rows.m_map.load(mapptr, pos, ref);
          refRow = get_row_ptr(ref);
        }
      }
      /* Without a row there (a CTE lookup that sent none, for one) the
       * value is NULL, as it was before this node's row was looked for. */
    }
    if (refRow == nullptr) {
      jam();
      return emitNullFromParent(dst, pattern, it, hasNull, addTableMeta);
    }
    setupRowPtr(refPtr, targetRow, refRow);
    targetRow.m_src_node_ptrI = refPtr.i;
    treeNodePtr = refPtr;
    levels = 0;
  } else {
    ndbassert(levels >= parentLevelAdjust);
    levels -= parentLevelAdjust;

    if (levels == 0) {
      /**
       * After level adjustment, levels=0 means the column we need is on
       * the rowRef's own node. Set up targetRow from the rowRef directly.
       */
      jam();
      targetRow.m_row_data = rowptr.m_row_data;
      targetRow.m_src_node_ptrI = rowptr.m_src_node_ptrI;
    }
  }

  DEBUG("appendFromParent-of"
        << " node: " << treeNodePtr.p->m_node_no
        << " levels: " << levels);

  while (levels--) {
    jam();
    if (unlikely(treeNodePtr.p->m_parentPtrI == RNIL)) {
      DEBUG_CRASH();
      return DbspjErr::InvalidPattern;
    }
    ndbrequire(
        m_treenode_pool.getPtr(treeNodePtr, treeNodePtr.p->m_parentPtrI));
    DEBUG("appendFromParent"
          << ", node: " << treeNodePtr.p->m_node_no);
    if (unlikely(treeNodePtr.p->m_rows.m_type !=
                 RowCollection::COLLECTION_MAP)) {
      DEBUG_CRASH();
      return DbspjErr::InvalidPattern;
    }

    RowRef ref;
    treeNodePtr.p->m_rows.m_map.copyto(ref);
    const Uint32 *const mapptr = get_row_ptr(ref);

    Uint32 pos = corrVal >> 16;  // parent corr-val
    if (unlikely(!(pos < treeNodePtr.p->m_rows.m_map.m_size))) {
      DEBUG_CRASH();
      return DbspjErr::InvalidPattern;
    }

    // load ref to parent row
    treeNodePtr.p->m_rows.m_map.load(mapptr, pos, ref);

    const Uint32 *const rowptr = get_row_ptr(ref);
    setupRowPtr(treeNodePtr, targetRow, rowptr);

    if (levels) {
      jam();
      getCorrelationData(targetRow.m_row_data,
                         targetRow.m_row_data.m_header->m_len - 1, corrVal);
    }
  }

  if (unlikely(it.isNull())) {
    DEBUG_CRASH();
    return DbspjErr::InvalidPattern;
  }

  Uint32 info = *it.data;
  Uint32 type = QueryPattern::getType(info);
  Uint32 val = QueryPattern::getLength(info);
  pattern.next(it);
  switch (type) {
    case QueryPattern::P_COL:
      jam();
      return appendColToSection(dst, targetRow.m_row_data, val, hasNull);
    case QueryPattern::P_UNQ_PK:
      jam();
      return appendPkColToSection(dst, targetRow.m_row_data, val);
    case QueryPattern::P_ATTRINFO:
      jam();
      if (addTableMeta) {
        if (treeNodePtr.p->m_primaryTableId == 0) {
          /* CTE op parent (CteScan / CteLookup): tableId 0 is not a
           * real NDB table — emit the CTE virt-column marker with
           * inline type info from the QueryTree.  See
           * cte_filter_phase_e1k.md. */
          jam();
          return appendCteAttrinfoWithVirtMeta(
              dst, targetRow.m_row_data, val, treeNodePtr, hasNull);
        }
        // Use the primary table's version (not index table version).
        // m_schemaVersion is the index table version for index scans,
        // but linked attr data is validated against primaryTableId in DBLQH.
        TableRecordPtr primaryTabRec;
        primaryTabRec.i = treeNodePtr.p->m_primaryTableId;
        ptrAss(primaryTabRec, m_tableRecord);
        return appendAttrinfoWithTableMeta(
            dst, targetRow.m_row_data, val,
            treeNodePtr.p->m_primaryTableId,
            primaryTabRec.p->m_currentSchemaVersion, hasNull);
      } else {
        return appendAttrinfoToSection(dst, targetRow.m_row_data, val, hasNull);
      }
    case QueryPattern::P_DATA:
      jam();
      // retrieving DATA from parent...is...an error
      DEBUG_CRASH();
      return DbspjErr::InvalidPattern;
    case QueryPattern::P_PARENT:
      jam();
      // no point in nesting P_PARENT...an error
      DEBUG_CRASH();
      return DbspjErr::InvalidPattern;
    case QueryPattern::P_PARAM:
    case QueryPattern::P_PARAM_HEADER:
      jam();
      // should have been expanded during build
      DEBUG_CRASH();
      return DbspjErr::InvalidPattern;
    default:
      jam();
      DEBUG_CRASH();
      return DbspjErr::InvalidPattern;
  }
}

Uint32 Dbspj::appendDataToSection(
    Uint32 &ptrI, Local_pattern_store &pattern,
    Local_pattern_store::ConstDataBufferIterator &it, Uint32 len,
    bool &hasNull) {
  jam();
  if (unlikely(len == 0)) {
    jam();
    hasNull = true;
    return 0;
  }

#if 0
  /**
   * TODO handle errors
   */
  Uint32 tmp[NDB_SECTION_SEGMENT_SZ];
  while (len > NDB_SECTION_SEGMENT_SZ)
  {
    pattern.copyout(tmp, NDB_SECTION_SEGMENT_SZ, it);
    appendToSection(ptrI, tmp, NDB_SECTION_SEGMENT_SZ);
    len -= NDB_SECTION_SEGMENT_SZ;
  }

  pattern.copyout(tmp, len, it);
  appendToSection(ptrI, tmp, len);
  return 0;
#else
  Uint32 remaining = len;
  Uint32 dstIdx = 0;
  Uint32 tmp[NDB_SECTION_SEGMENT_SZ];

  while (remaining > 0 && !it.isNull()) {
    tmp[dstIdx] = *it.data;
    remaining--;
    dstIdx++;
    pattern.next(it);
    if (dstIdx == NDB_SECTION_SEGMENT_SZ || remaining == 0) {
      if (!appendToSection(ptrI, tmp, dstIdx)) {
        jam();
        return DbspjErr::OutOfSectionMemory;
      }
      dstIdx = 0;
    }
  }
  if (remaining > 0) {
    DEBUG_CRASH();
    return DbspjErr::InvalidPattern;
  } else {
    return 0;
  }
#endif
}

/**
 * This function takes a pattern and a row and expands it into a section
 */
Uint32 Dbspj::expand(Uint32 &_dst, Local_pattern_store &pattern,
                     const RowPtr &row, bool &hasNull,
                     bool addTableMeta,
                     Uint32 parentLevelAdjust,
                     Uint64 nullNodes,
                     Uint32 nullOwnerParentPtrI) {
  Uint32 err;
  Uint32 dst = _dst;
  hasNull = false;
  Local_pattern_store::ConstDataBufferIterator it;
  pattern.first(it);
  while (!it.isNull()) {
    Uint32 info = *it.data;
    Uint32 type = QueryPattern::getType(info);
    Uint32 val = QueryPattern::getLength(info);
    pattern.next(it);
    switch (type) {
      case QueryPattern::P_COL:
        jam();
        err = appendColToSection(dst, row.m_row_data, val, hasNull);
        break;
      case QueryPattern::P_UNQ_PK:
        jam();
        err = appendPkColToSection(dst, row.m_row_data, val);
        break;
      case QueryPattern::P_ATTRINFO: {
        jam();
        if (unlikely(nullNodes != 0 && parentLevelAdjust > 0)) {
          /**
           * Null propagation path: direct P_ATTRINFO references the leaf's
           * parent, but rowRef is from the scan ancestor. The leaf's parent
           * is an unmatched or unreachable intermediate whose columns should
           * be NULL.  emitNullAttrinfo emits a distinct typed synthetic NULL
           * marker rather than the legacy 0/0 prefix.  The marker uses a
           * neutral BIGINT type because this path does not currently carry
           * enough source-node metadata to recover the exact column type.
           */
          err = emitNullAttrinfo(dst, val, hasNull, addTableMeta);
        } else if (addTableMeta) {
          Ptr<TreeNode> srcNode;
          ndbrequire(m_treenode_pool.getPtr(srcNode, row.m_src_node_ptrI));
          if (srcNode.p->m_primaryTableId == 0) {
            /* CTE op parent — emit CTE virt-column marker. */
            jam();
            err = appendCteAttrinfoWithVirtMeta(
                dst, row.m_row_data, val, srcNode, hasNull);
          } else {
            TableRecordPtr primaryTabRec;
            primaryTabRec.i = srcNode.p->m_primaryTableId;
            ptrAss(primaryTabRec, m_tableRecord);
            err = appendAttrinfoWithTableMeta(
                dst, row.m_row_data, val,
                srcNode.p->m_primaryTableId,
                primaryTabRec.p->m_currentSchemaVersion, hasNull);
          }
        } else {
          err = appendAttrinfoToSection(dst, row.m_row_data, val, hasNull);
        }
        break;
      }
      case QueryPattern::P_DATA:
        jam();
        err = appendDataToSection(dst, pattern, it, val, hasNull);
        break;
      case QueryPattern::P_PARENT:
        jam();
        // P_PARENT is a prefix to another pattern token
        // that permits code to access rows from earlier than immediate parent
        // val is no of levels to move up the tree
        err = appendFromParent(dst, pattern, it, val, row, hasNull,
                               addTableMeta, parentLevelAdjust,
                               nullNodes, nullOwnerParentPtrI);
        break;
        // PARAM's was converted to DATA by ::expand(pattern...)
      case QueryPattern::P_PARAM:
      case QueryPattern::P_PARAM_HEADER:
      default:
        jam();
        err = DbspjErr::InvalidPattern;
        DEBUG_CRASH();
    }
    if (unlikely(err != 0)) {
      jam();
      _dst = dst;
      return err;
    }
  }

  _dst = dst;
  return 0;
}

/* ::expand() used during initial 'build' phase on 'tree' + 'param' from API */
Uint32 Dbspj::expand(Uint32 &ptrI, DABuffer &pattern, Uint32 len,
                     DABuffer &param, Uint32 paramCnt, bool &hasNull) {
  jam();
  /**
   * TODO handle error
   */
  Uint32 tmp[1 + MAX_ATTRIBUTES_IN_TABLE];
  struct RowPtr::Row row;
  row.m_data = param.ptr;
  row.m_header = CAST_PTR(RowPtr::Header, &tmp[0]);
  Uint32 err = buildParamRowHeader(CAST_PTR(RowPtr::Header, &tmp[0]),
                                   param.ptr, param.end, paramCnt);
  if (unlikely(err != 0)) {
    jam();
    return err;
  }

  Uint32 dst = ptrI;
  const Uint32 *ptr = pattern.ptr;
  const Uint32 *end = ptr + len;
  hasNull = false;

  for (; ptr < end;) {
    Uint32 info = *ptr++;
    Uint32 type = QueryPattern::getType(info);
    Uint32 val = QueryPattern::getLength(info);
    switch (type) {
      case QueryPattern::P_PARAM:
        jam();
        err = appendColToSection(dst, row, val, hasNull);
        break;
      case QueryPattern::P_PARAM_HEADER:
        jam();
        err = appendAttrinfoToSection(dst, row, val, hasNull);
        break;
      case QueryPattern::P_DATA:
        if (unlikely(val == 0)) {
          jam();
          hasNull = true;
        } else if (unlikely(val > Uint32(end - ptr))) {
          jam();  // Data beyond the pattern (P-5)
          err = DbspjErr::InvalidPattern;
        } else if (likely(appendToSection(dst, ptr, val))) {
          jam();
          ptr += val;
        } else {
          jam();
          err = DbspjErr::OutOfSectionMemory;
        }
        break;
      case QueryPattern::P_COL:     // (linked) COL's not expected here
      case QueryPattern::P_PARENT:  // Prefix to P_COL
      case QueryPattern::P_ATTRINFO:
      case QueryPattern::P_UNQ_PK:
      default:
        jam();
        jamLine(type);
        err = DbspjErr::InvalidPattern;
    }
    if (unlikely(err != 0)) {
      jam();
      ptrI = dst;
      return err;
    }
  }

  /**
   * Iterate forward
   */
  pattern.ptr = end;
  ptrI = dst;
  return 0;
}

/* ::expand() used during initial 'build' phase on 'tree' + 'param' from API */
Uint32 Dbspj::expand(Local_pattern_store &dst, Ptr<TreeNode> treeNodePtr,
                     DABuffer &pattern, Uint32 len, DABuffer &param,
                     Uint32 paramCnt) {
  jam();
  /**
   * TODO handle error
   */
  Uint32 tmp[1 + MAX_ATTRIBUTES_IN_TABLE];
  struct RowPtr::Row row;
  row.m_header = CAST_PTR(RowPtr::Header, &tmp[0]);
  row.m_data = param.ptr;
  Uint32 err = buildParamRowHeader(CAST_PTR(RowPtr::Header, &tmp[0]),
                                   param.ptr, param.end, paramCnt);
  if (unlikely(err != 0)) {
    jam();
    return err;
  }

  const Uint32 *end = pattern.ptr + len;
  for (; pattern.ptr < end;) {
    Uint32 info = *pattern.ptr;
    Uint32 type = QueryPattern::getType(info);
    Uint32 val = QueryPattern::getLength(info);
    switch (type) {
      case QueryPattern::P_COL:
      case QueryPattern::P_UNQ_PK:
      case QueryPattern::P_ATTRINFO:
        jam();
        DEBUG("P_COL/P_UNQ_PK/P_ATTRINFO");
        err = appendToPattern(dst, pattern, 1);
        break;
      case QueryPattern::P_DATA:
        jam();
        DEBUG("P_DATA");
        err = appendToPattern(dst, pattern, val + 1);
        break;
      case QueryPattern::P_PARAM:
        jam();
        DEBUG("P_PARAM");
        // NOTE: Converted to P_DATA by appendParamToPattern
        err = appendParamToPattern(dst, row, val);
        pattern.ptr++;
        break;
      case QueryPattern::P_PARAM_HEADER:
        jam();
        DEBUG("P_PARAM_HEADER");
        // NOTE: Converted to P_DATA by appendParamHeadToPattern
        err = appendParamHeadToPattern(dst, row, val);
        pattern.ptr++;
        break;
      case QueryPattern::P_PARENT:  // Prefix to P_COL
      {
        jam();
        DEBUG("P_PARENT");
        /**
         * The prefix must be followed by the column it applies to, and
         * the tree must have 'val' more levels above the parent (P-7).
         * Checked here, so that appendFromParent() does not meet these
         * patterns at execution.
         */
        err = DbspjErr::InvalidPattern;
        if (unlikely(pattern.ptr + 1 >= end)) {
          jam();
          break;
        }
        const Uint32 colType = QueryPattern::getType(pattern.ptr[1]);
        if (unlikely(colType != QueryPattern::P_COL &&
                     colType != QueryPattern::P_UNQ_PK &&
                     colType != QueryPattern::P_ATTRINFO)) {
          jam();
          break;
        }
        // Locate requested grandparent and request it to
        // T_BUFFER_ROW its result rows
        Ptr<TreeNode> parentPtr;
        if (unlikely(!m_treenode_pool.getPtr(parentPtr,
                                             treeNodePtr.p->m_parentPtrI))) {
          jam();  // No NI_HAS_PARENT
          break;
        }
        bool depthOk = true;
        while (val--) {
          jam();
          if (unlikely(!m_treenode_pool.getPtr(parentPtr,
                                               parentPtr.p->m_parentPtrI))) {
            jam();  // Beyond the root
            depthOk = false;
            break;
          }
          parentPtr.p->m_bits |= TreeNode::T_BUFFER_ROW;
          parentPtr.p->m_bits |= TreeNode::T_BUFFER_MAP;
        }
        if (unlikely(!depthOk)) break;
        err = appendToPattern(dst, pattern, 1);
        break;
      }
      default:
        err = DbspjErr::InvalidPattern;
        jam();
    }

    if (unlikely(err != 0)) {
      jam();
      return err;
    }
  }
  return 0;
}

Uint32 Dbspj::parseDA(Build_context &ctx, Ptr<Request> requestPtr,
                      Ptr<TreeNode> treeNodePtr, DABuffer &tree,
                      const Uint32 treeBits, DABuffer &param,
                      const Uint32 paramBits) {
  Uint32 err;
  Uint32 attrInfoPtrI = RNIL;

  do {
    /**
     * Test execution terminated due to 'OutOfSectionMemory' which
     * may happen multiple places (eg. appendtosection, expand) below:
     * - 17050: Fail on parseDA at first call
     * - 17051: Fail on parseDA if 'isLeaf'
     * - 17052: Fail on parseDA if treeNode not root
     * - 17053: Fail on parseDA at a random node of the query tree
     */
    if (ERROR_INSERTED(17050) ||
        (ERROR_INSERTED(17051) && (treeNodePtr.p->isLeaf())) ||
        (ERROR_INSERTED(17052) && (treeNodePtr.p->m_parentPtrI != RNIL)) ||
        (ERROR_INSERTED(17053) && (rand() % 7) == 0)) {
      jam();
      CLEAR_ERROR_INSERT_VALUE;
      g_eventLogger->info(
          "Injecting OutOfSectionMemory error at line %d file %s", __LINE__,
          __FILE__);
      err = DbspjErr::OutOfSectionMemory;
      break;
    }

    if (treeBits & DABits::NI_REPEAT_SCAN_RESULT) {
      jam();
      DEBUG("use REPEAT_SCAN_RESULT when returning results");
      requestPtr.p->m_bits |= Request::RT_REPEAT_SCAN_RESULT;
    }  // DABits::NI_REPEAT_SCAN_RESULT

    if (treeBits & DABits::NI_INNER_JOIN) {
      jam();
      DEBUG("INNER_JOIN optimization used");
      treeNodePtr.p->m_bits |= TreeNode::T_INNER_JOIN;
    }  // DABits::NI_INNER_JOIN

    if (treeBits & DABits::NI_FIRST_MATCH) {
      jam();
      DEBUG("FIRST_MATCH optimization used");
      treeNodePtr.p->m_bits |= TreeNode::T_FIRST_MATCH;
    }  // DABits::NI_FIRST_MATCH

    if (treeBits & DABits::NI_ANTI_JOIN) {
      jam();
      DEBUG("FIRST_MATCH optimization used for ANTI_JOIN");
      treeNodePtr.p->m_bits |= TreeNode::T_FIRST_MATCH | TreeNode::T_ANTI_JOIN;
    }  // DABits::NI_ANTI_JOIN

    if (treeBits & DABits::NI_AGGREGATE) {
      jam();
      DEB_AGGREGATION(("(%u)DBSPJ AGGREGATE: request contains aggregation",
                       instance()));
      /* CTE subtree nodes use the CTE materialization path
       * (JoinAggFlag, aggStateKey, hash table) for aggregation.
       * Only main query nodes set RT_AGGREGATE and count toward
       * m_aggregate_node_count. This allows the main SELECT to be
       * a normal SPJ query while CTEs aggregate independently.
       * Note: T_CTE_SCAN is set AFTER build, so we check the
       * build context's m_cteSubtreeRemaining instead. */
      if (ctx.m_cteSubtreeRemaining == 0) {
        requestPtr.p->m_bits |= Request::RT_AGGREGATE;
        ctx.m_aggregate_node_count++;
      }

      if (treeBits & DABits::NI_AGGREGATE_LEAF) {
        jam();
        DEB_AGGREGATION(("(%u)DBSPJ AGGREGATE_LEAF: this node creates aggregated "
                         "results to API or as CTE",
                         instance()));
        treeNodePtr.p->m_bits |= TreeNode::T_AGGREGATE_LEAF;
      }
    }  // DABits::NI_AGGREGATE

    if (treeBits & DABits::NI_HAS_PARENT) {
      jam();
      DEBUG("NI_HAS_PARENT");
      /**
       * OPTIONAL PART 1:
       *
       * Parent nodes are stored first in optional part
       *   this is a list of 16-bit numbers referring to
       *   *earlier* nodes in tree
       *   the list stores length of list as first 16-bit
       */
      err = DbspjErr::InvalidTreeNodeSpecification;
      Uint32 dst[63];
      Uint32 cnt = unpackList(NDB_ARRAY_SIZE(dst), dst, tree);
      if (unlikely(cnt > NDB_ARRAY_SIZE(dst))) {
        jam();
        break;
      }

      if (unlikely(cnt != 1)) {
        /**
         * Only a single parent supported for now, i.e only trees
         */
        jam();
        break;
      }

      err = 0;
      for (Uint32 i = 0; i < cnt; i++) {
        DEBUG("adding " << dst[i] << " as parent");
        // dst[i] must reference an already-built earlier node.
        if (unlikely(dst[i] >= ctx.m_cnt)) {
          jam();
          err = flagMaliciousTreeNode(ctx, VT_SPJ_PARENT_INDEX_OUT_OF_BOUNDS,
                                      DbspjErr::InvalidTreeNodeSpecification);
          break;
        }
        Ptr<TreeNode> parentPtr = ctx.m_node_list[dst[i]];
        LocalArenaPool<DataBufferSegment<14>> pool(requestPtr.p->m_arena,
                                                   m_dependency_map_pool);
        Local_dependency_map map(pool, parentPtr.p->m_child_nodes);
        if (unlikely(!map.append(&treeNodePtr.i, 1))) {
          err = DbspjErr::OutOfQueryMemory;
          jam();
          break;
        }
        treeNodePtr.p->m_parentPtrI = parentPtr.i;
      }

      if (unlikely(err != 0)) break;
    }  // DABits::NI_HAS_PARENT

    err = DbspjErr::InvalidTreeParametersSpecificationKeyParamBitsMissmatch;
    if (unlikely(((treeBits & DABits::NI_KEY_PARAMS) == 0) !=
                 ((paramBits & DABits::PI_KEY_PARAMS) == 0))) {
      jam();
      break;
    }

    if (treeBits & (DABits::NI_KEY_PARAMS | DABits::NI_KEY_LINKED |
                    DABits::NI_KEY_CONSTS)) {
      jam();
      DEBUG("NI_KEY_PARAMS | NI_KEY_LINKED | NI_KEY_CONSTS");

      /**
       * OPTIONAL PART 2:
       *
       * If keys are parametrized or linked
       *   DATA0[LO/HI] - Length of key pattern/#parameters to key
       */
      Uint32 len;  // length of pattern in words
      Uint32 cnt;  // no of parameters
      err = readPatternHeader(ctx, tree, len, cnt);
      if (unlikely(err != 0)) {
        jam();
        break;
      }

      err = DbspjErr::InvalidTreeParametersSpecificationIncorrectKeyParamCount;
      if (unlikely(
              ((cnt == 0) != ((treeBits & DABits::NI_KEY_PARAMS) == 0)) ||
              ((cnt == 0) != ((paramBits & DABits::PI_KEY_PARAMS) == 0)))) {
        jam();
        break;
      }

      // cnt is passed as paramCnt into expand(), which writes cnt entries into
      // a MAX_ATTRIBUTES_IN_TABLE-sized stack array with no cap -- Tier A.
      if (unlikely(cnt > MAX_ATTRIBUTES_IN_TABLE)) {
        jam();
        err = flagMaliciousTreeNode(ctx, VT_SPJ_KEY_PARAM_COUNT_OUT_OF_BOUNDS,
                                    DbspjErr::InvalidTreeNodeSpecification);
        break;
      }

      if (treeBits & DABits::NI_KEY_LINKED) {
        jam();
        if (unlikely(len == 0)) {
          jam();  // Would build no key from a parent row (P-8)
          err = flagMaliciousTreeNode(ctx, VT_SPJ_MALFORMED_REQUEST,
                                      DbspjErr::InvalidPattern);
          break;
        }
        LocalArenaPool<DataBufferSegment<14>> pool(requestPtr.p->m_arena,
                                                   m_dependency_map_pool);
        Local_pattern_store pattern(pool, treeNodePtr.p->m_keyPattern);

        DEBUG("LINKED-KEY PATTERN w/ " << cnt << " PARAM values");
        /**
         * Expand pattern into a new pattern (with linked values)
         */
        err = expand(pattern, treeNodePtr, tree, len, param, cnt);
        if (unlikely(err != 0)) {
          jam();
          break;
        }
        /**
         * This node constructs a new key for each send
         */
        treeNodePtr.p->m_bits |= TreeNode::T_KEYINFO_CONSTRUCTED;
      } else {
        jam();
        DEBUG("FIXED-KEY w/ " << cnt << " PARAM values");
        /**
         * Expand pattern directly into keyinfo
         *   This means a "fixed" key from here on
         */
        bool hasNull;
        Uint32 keyInfoPtrI = RNIL;
        err = expand(keyInfoPtrI, tree, len, param, cnt, hasNull);
        if (unlikely(err != 0)) {
          jam();
          releaseSection(keyInfoPtrI);
          break;
        }
        if (unlikely(hasNull || keyInfoPtrI == RNIL)) {
          /**
           * API should have eliminated requests w/ const-NULL keys, and
           * an empty pattern is no key at all (P-6).
           */
          jam();
          DEBUG("BEWARE: FIXED-key contain NULL values");
          releaseSection(keyInfoPtrI);
          err = flagMaliciousTreeNode(ctx, VT_SPJ_MALFORMED_REQUEST,
                                      DbspjErr::InvalidPattern);
          break;
        }
        treeNodePtr.p->m_send.m_keyInfoPtrI = keyInfoPtrI;
      }
      ndbassert(err == 0);  // All errors should have been handled
    }                       // DABits::NI_KEY_...

    const Uint32 mask = DABits::NI_LINKED_ATTR | DABits::NI_ATTR_INTERPRET |
                        DABits::NI_ATTR_LINKED;

    /**
     * Outer-joined (incl. anti) CTE_LOOKUP that is not the aggregation
     * feed point, in an aggregating main query: the exec plan chains
     * the next op behind this node and drives it from this node's
     * result rows (planSequentialExec + the tree-parent pinning in the
     * RonSQL / API CTE chain emission).  DBLQH answers these lookups
     * row-shaped (CTE_LOOKUP_OUTER_CHAIN_FLAG in cte_lookup_send), so
     * the AttrInfo must carry the interpreted 5-word header and at
     * least a CORR_FACTOR32 read even when the suppressed user
     * projection and absent linked attrs would otherwise leave it
     * empty (see the big-07 fix in test_benchmark_extension_plan.md).
     */
    const bool cteAggOuterIntermediate =
        treeNodePtr.p->m_info == &g_CteLookupOpInfo &&
        (requestPtr.p->m_bits & Request::RT_AGGREGATE) != 0 &&
        ctx.m_cteSubtreeRemaining == 0 &&
        (treeNodePtr.p->m_bits &
         (TreeNode::T_AGGREGATE_LEAF | TreeNode::T_INNER_JOIN)) == 0;

    /**
     * RONDB-1124: an INNER or first-match lookup of an aggregating main
     * query that is not the aggregation leaf, has no child that reads it
     * and no filter, has nothing for this section: the API gives it no
     * user projection (only the leaf sends rows to the API) and no
     * linked attributes.  The execution plan may still start other nodes
     * from its rows: planSequentialExec runs the INNER lookups in one
     * sequence and the scan branch after it.  So it reads its
     * correlation factor below, as an INNER lookup of a scan request
     * with a user projection does.  Without it its rows never came back
     * to DBSPJ, and a scan leaf beside it, below the same parent, was
     * never started and aggregated nothing (testJoinAggScanBelowLookup
     * X1).
     *
     * The same for such a lookup in a CTE body, which aggregates into
     * its CTE: the nodes of a body never set RT_AGGREGATE, and a body
     * is built before the main query that may set it.  An INNER lookup
     * of a body can be beside the path to its aggregation leaf, and the
     * plan starts the outer-joined branch, or the next INNER lookup,
     * from its rows: "a JOIN o2 JOIN s LEFT JOIN c" in a body, s and c
     * both keyed from o2, discarded the rows of s as unexpected
     * (execTRANSID_AI), c never ran, and the CTE had no row
     * (ronsql_cte_dd_batch_size bs-18, when RonSQL did not chain a body
     * with a CTE scan for root; bs-21 keeps the tree).
     */
    const bool aggInnerLookupWithoutReads =
        treeNodePtr.p->m_info == &g_LookupOpInfo &&
        ((requestPtr.p->m_bits & Request::RT_AGGREGATE) != 0 ||
         ctx.m_cteSubtreeRemaining > 0) &&
        requestPtr.p->isScan() &&
        (treeNodePtr.p->m_bits & TreeNode::T_AGGREGATE_LEAF) == 0 &&
        (treeNodePtr.p->m_bits &
         (TreeNode::T_INNER_JOIN | TreeNode::T_FIRST_MATCH)) != 0;

    if ((((treeBits & mask) |
          (paramBits & (DABits::PI_ATTR_LIST | DABits::PI_ATTR_INTERPRET)))
         != 0) ||
        cteAggOuterIntermediate || aggInnerLookupWithoutReads) {
      jam();
      /**
       * OPTIONAL PART 3: attrinfo handling
       * - NI_LINKED_ATTR - these are attributes to be passed to children
       * - PI_ATTR_LIST   - this is "user-columns" (passed as parameters)

       * - NI_ATTR_INTERPRET - tree contains interpreted program
       * - NI_ATTR_LINKED - means that the attr-info contains linked-values
       *
       * IF NI_ATTR_INTERPRET
       *   DATA0[LO/HI] = Length of program / total #arguments to program
       *   DATA1..N     = Program
       *
       * IF PI_ATTR_INTERPRET
       *   DATA0[LO/HI] = Length of program / Length of subroutine-part
       *   DATA1..N     = Program (scan filter)
       *
       * IF NI_ATTR_LINKED
       *   DATA0[LO/HI] = Length / #
       *
       * The subroutine section of the AttrInfo (word 4 of its header) is
       * left to the parameters that a T_ATTRINFO_CONSTRUCTED node expands
       * from its NI_ATTR_LINKED pattern at each send.  A subroutine part
       * in PI_ATTR_INTERPRET, and a pattern without NI_ATTR_LINKED, which
       * would have gone there, are refused: no API sends them.
       */
      Uint32 *sectionptrs = nullptr;

      const bool interpreted =
          (treeBits & (DABits::NI_ATTR_INTERPRET |
                       DABits::NI_ATTR_LINKED)) ||
          (paramBits & DABits::PI_ATTR_INTERPRET) ||
          (treeNodePtr.p->m_bits & TreeNode::T_ATTR_INTERPRETED) ||
          cteAggOuterIntermediate;

      if (interpreted) {
        DEBUG("interpreted");
        static constexpr Uint32 sections[5] = {0, 0, 0, 0, 0};
        /**
         * Add section headers for interpreted execution
         *   and create pointer so that they can be updated later
         */
        jam();
        err = DbspjErr::OutOfSectionMemory;
        if (unlikely(!appendToSection(attrInfoPtrI, sections, 5))) {
          jam();
          break;
        }

        SegmentedSectionPtr ptr;
        getSection(ptr, attrInfoPtrI);
        sectionptrs = ptr.p->theData;

        /**
         * Note that there might be a NI_ATTR_LINKED without a
         * NI_ATTR_INTERPRET. INTERPRET code can then be specified with
         * PI_ATTR_INTERPRET. (or not)
         */
        if (treeBits & (DABits::NI_ATTR_INTERPRET | DABits::NI_ATTR_LINKED)) {
          jam();
          // The length header word itself must be inside the tree section.
          if (unlikely(tree.ptr >= tree.end)) {
            jam();
            err = flagMaliciousTreeNode(ctx, VT_SPJ_SECTION_LENGTH_MISMATCH,
                                        DbspjErr::InvalidTreeNodeSpecification);
            break;
          }
          Uint32 len2 = *tree.ptr++;
          Uint32 len_prg = len2 & 0xFFFF;   // Length of interpret program
          Uint32 len_pattern = len2 >> 16;  // Length of attr param pattern

          // Note: NI_ATTR_INTERPRET seems to never have been used, nor tested
          if (treeBits & DABits::NI_ATTR_INTERPRET) {
            jam();
            /**
             * Having two interpreter programs is an error.
             */
            err = DbspjErr::BothTreeAndParametersContainInterpretedProgram;
            if (unlikely(paramBits & DABits::PI_ATTR_INTERPRET)) {
              jam();
              break;
            }

            treeNodePtr.p->m_bits |= TreeNode::T_ATTR_INTERPRETED;
            // Declared program length must not exceed the tree section.
            if (unlikely(len_prg > (Uint32)(tree.end - tree.ptr))) {
              jam();
              err = flagMaliciousTreeNode(ctx, VT_SPJ_SECTION_LENGTH_MISMATCH,
                                          DbspjErr::InvalidTreeNodeSpecification);
              break;
            }
            err = DbspjErr::OutOfSectionMemory;
            if (unlikely(!appendToSection(attrInfoPtrI, tree.ptr, len_prg))) {
              jam();
              break;
            }
            tree.ptr += len_prg;
            sectionptrs[1] = len_prg;  // size of interpret program
          }                            // NI_ATTR_INTERPRET

          /**
           * We do not support (or need) API supplied parameters to
           * be expand'ed into the interpreter parameter section.
           * Such parameters has always been included directly into the
           * generated interpreter code. Thus the no_param being set up
           * as expand() arguemt here.
           */
          DABuffer no_param;
          no_param.ptr = nullptr;
          no_param.end = nullptr;

          // Declared attr-pattern length must not exceed the tree section.
          // (tree.ptr has already advanced past the interpret program above.)
          if (unlikely(len_pattern > (Uint32)(tree.end - tree.ptr))) {
            jam();
            err = flagMaliciousTreeNode(ctx, VT_SPJ_SECTION_LENGTH_MISMATCH,
                                        DbspjErr::InvalidTreeNodeSpecification);
            break;
          }

          if (treeBits & DABits::NI_ATTR_LINKED) {
            jam();
            DEBUG("NI_ATTR_LINKED"
                  << ", len_pattern:" << len_pattern);
#ifdef DEBUG_JOIN_AGG_TRACE
            DEB_JOIN_AGG(("(%u)DBSPJ parseDA NI_ATTR_LINKED: len_prg=%u"
                          " len_pattern=%u",
                         instance(), len_prg, len_pattern));
            dumpWordsToLog(instance(),
                           "  linked pattern",
                           tree.ptr,
                           len_pattern);
#endif
            /**
             * Expand pattern into a new pattern (with linked values)
             * Real attrInfo will be constructed with another expand
             * when parent row values arrives.
             */
            LocalArenaPool<DataBufferSegment<14>> pool(requestPtr.p->m_arena,
                                                       m_dependency_map_pool);
            Local_pattern_store pattern(pool,
                                        treeNodePtr.p->m_attrParamPattern);
            err = expand(pattern, treeNodePtr, tree, len_pattern, no_param, 0);
            if (unlikely(err)) {
              jam();
              break;
            }
            /**
             * This node constructs a new attr-info for each send
             */
            treeNodePtr.p->m_bits |= TreeNode::T_ATTRINFO_CONSTRUCTED;
          } else if (unlikely(len_pattern > 0)) {
            /**
             * A pattern of an NI_ATTR_INTERPRET node without NI_ATTR_LINKED
             * was expanded once, here, into the subroutine section of the
             * AttrInfo, DBTUP's parameter area, and a debug data node
             * stopped on an ndbassert (P-50).  The NDB API sets
             * NI_ATTR_LINKED for every pattern, and this path was never
             * tested: refuse it.
             */
            jam();
            err = flagMaliciousTreeNode(ctx, VT_SPJ_MALFORMED_REQUEST,
                                        DbspjErr::InvalidTreeNodeSpecification);
            break;
          }  // NI_ATTR_LINKED
        }    // NI_ATTR_INTERPRET | NI_ATTR_LINKED

        /**
         * Interpreter code may also be (usually is) specified in the
         * param-section. That might be combined with a NI_ATTR_LINKED
         * containing the constructor receipe for a parameter.
         */
        if (paramBits & DABits::PI_ATTR_INTERPRET) {
          jam();
          DEBUG("PI_ATTR_INTERPRET");

          /**
           * Add the interpreted code that represents the scan filter.
           */
          // The length header word itself must be inside the param section.
          if (unlikely(param.ptr >= param.end)) {
            jam();
            err = flagMaliciousTreeNode(ctx, VT_SPJ_SECTION_LENGTH_MISMATCH,
                                        DbspjErr::InvalidTreeParametersSpecification);
            break;
          }
          const Uint32 len2 = *param.ptr++;
          const Uint32 program_len = len2 & 0xFFFF;
          const Uint32 subroutine_len = len2 >> 16;
#ifdef DEBUG_JOIN_AGG_TRACE
          DEB_JOIN_AGG(("(%u)DBSPJ parseDA PI_ATTR_INTERPRET: program_len=%u "
                         "subroutine_len=%u",
                         instance(), program_len, subroutine_len));
          dumpWordsToLog(instance(),
                         "  interp program",
                         param.ptr,
                         program_len);
#endif
          // Declared program length must not exceed the param section.
          if (unlikely(program_len > (Uint32)(param.end - param.ptr))) {
            jam();
            err = flagMaliciousTreeNode(ctx, VT_SPJ_SECTION_LENGTH_MISMATCH,
                                        DbspjErr::InvalidTreeParametersSpecification);
            break;
          }
          err = DbspjErr::OutOfSectionMemory;
          if (unlikely(
                  !appendToSection(attrInfoPtrI, param.ptr, program_len))) {
            jam();
            break;
          }
          /**
           * The interpreted code is added is in the "Interpreted execute
           * region" of the attrinfo (see Dbtup::interpreterStartLab() for
           * details). It will thus execute before reading the attributes that
           * constitutes the projections.
           */
          sectionptrs[1] = program_len;
          param.ptr += program_len;

          if (unlikely(subroutine_len > 0)) {
            /**
             * The subroutine part went to the subroutine section of the
             * AttrInfo, DBTUP's parameter area, where an NI_ATTR_LINKED
             * node puts the parameters it constructs at each send: for
             * such a node an ndbrequire stopped the data node, and for any
             * node a debug data node stopped on an ndbassert here (P-50).
             * The NDB API sends no subroutines in a pushed program
             * (NdbQueryOperationImpl::prepareInterpretedCode), and this
             * path was never tested: refuse it.
             */
            jam();
            err = flagMaliciousTreeNode(ctx, VT_SPJ_MALFORMED_REQUEST,
                                        DbspjErr::InvalidTreeParametersSpecification);
            break;
          }
          treeNodePtr.p->m_bits |= TreeNode::T_ATTR_INTERPRETED;
        } else  // not PI_ATTR_INTERPRET
        {
          jam();
          treeNodePtr.p->m_bits |= TreeNode::T_ATTR_INTERPRETED;

          if (!(treeBits & DABits::NI_ATTR_INTERPRET)) {
            jam();

            /**
             * Tree node has interpreted execution,
             *   but no interpreted program specified
             *   auto-add Exit_ok (i.e return each row)
             */
            Uint32 tmp = Interpreter::ExitOK();
            err = DbspjErr::OutOfSectionMemory;
            if (unlikely(!appendToSection(attrInfoPtrI, &tmp, 1))) {
              jam();
              break;
            }
            sectionptrs[1] = 1;
          }
        }  // PI_ATTR_INTERPRET)
      }    // if (interpreted)

      Uint32 sum_read = 0;
      Uint32 dst[MAX_ATTRIBUTES_IN_TABLE + 2];

      /**
       * For aggregation queries (RT_AGGREGATE set on request):
       * Only the aggregate leaf node (T_AGGREGATE_LEAF) sends results
       * to the API. Non-leaf nodes pass data only via linked attributes
       * to child nodes; the aggregation program is executed at the leaf.
       *
       * Normally the NDB API should not set PI_ATTR_LIST for non-leaf
       * operations in aggregate queries (ha_ndbcluster skips
       * setResultRowRef for them). This guard is defensive: if
       * PI_ATTR_LIST is present, suppress the user projection and
       * FLUSH_AI to avoid READ_PACKED columns (unparseable by
       * buildRowHeader) in the TRANSID_AI sent to DBSPJ.
       *
       * The same suppression applies to non-agg-leaf nodes inside a
       * CTE materialization subtree (ctx.m_cteSubtreeRemaining > 0).
       * RT_AGGREGATE is only set for main-query nodes — CTE subtree
       * nodes never set it — so without this extra guard a non-agg-leaf
       * scanCte at a CTE subtree root (T16) would emit FLUSH_AI to API
       * during materialization instead of routing rows back to DBSPJ
       * for child driving.
       */
      const bool isAggregateRequest =
          (requestPtr.p->m_bits & Request::RT_AGGREGATE) != 0;
      const bool isAggregateLeaf =
          (treeNodePtr.p->m_bits & TreeNode::T_AGGREGATE_LEAF) != 0;
      const bool isInsideCteSubtree =
          (ctx.m_cteSubtreeRemaining > 0);
      const bool suppressFlushAI =
          (isAggregateRequest || isInsideCteSubtree) && !isAggregateLeaf;

      if (paramBits & DABits::PI_ATTR_LIST) {
        jam();
        // Declared length must not exceed what's left in the param section.
        if (unlikely(param.ptr >= param.end)) {
          jam();
          err = flagMaliciousTreeNode(ctx, VT_SPJ_ATTR_LIST_LENGTH_MISMATCH,
                                      DbspjErr::InvalidTreeParametersSpecification);
          break;
        }
        Uint32 len = *param.ptr++;
        DEBUG("PI_ATTR_LIST");

        if (unlikely(len > (Uint32)(param.end - param.ptr))) {
          jam();
          err = flagMaliciousTreeNode(ctx, VT_SPJ_ATTR_LIST_LENGTH_MISMATCH,
                                      DbspjErr::InvalidTreeParametersSpecification);
          break;
        }
        if (unlikely(readListHasFlushAI(param.ptr, len))) {
          jam();
          err = flagMaliciousTreeNode(ctx, VT_SPJ_MALFORMED_REQUEST,
                                      DbspjErr::InvalidTreeParametersSpecification);
          break;
        }

        if (!suppressFlushAI) {
          treeNodePtr.p->m_bits |= TreeNode::T_USER_PROJECTION;
          err = DbspjErr::OutOfSectionMemory;
          if (!appendToSection(attrInfoPtrI, param.ptr, len)) {
            jam();
            break;
          }
          sum_read += len;
        } else {
          DEB_AGGREGATION(("(%u)DBPSJ Suppressing user projection for "
                           "intermediate aggregate node",
                           instance()));
        }

        param.ptr += len;

        /**
         * We have just added a 'USER_PROJECTION' which is the
         * result row to the SPJ-API. If we will also add a
         * projection of SPJ keys (NI_LINKED_ATTR), we need to
         * insert a FLUSH of the client results now, else the
         * FLUSH is skipped as we produced a single result
         * projection only. (to API client)
         *
         * However, for scan requests we will always need to FLUSH:
         * LqhKeyReq::tcBlockref need to refer this SPJ block as
         * it is used to send the required REF/CONF to SPJ. However,
         * tcBlockref is also used as the 'route' dest for TRANSID_AI_R,
         * which should be routed to the requesting TC block. Thus
         * we need the FLUSH which specifies its own RouteRef.
         *
         * Also need to have this under API-version control, as
         * older API versions assumed that all SPJ results were
         * returned as 'long' signals.
         */
        if (!suppressFlushAI &&
            (treeBits & DABits::NI_LINKED_ATTR || requestPtr.p->isScan())) {
          /**
           * Insert a FLUSH_AI of 'USER_PROJECTION' result (to client)
           * before 'LINKED_ATTR' results to SPJ is produced.
           */
          jam();
          Uint32 flush[4];
          flush[0] = AttributeHeader::FLUSH_AI << 16;
          flush[1] = ctx.m_resultRef;
          flush[2] = ctx.m_resultData;
          flush[3] = ctx.m_senderRef;  // RouteRef
          if (!appendToSection(attrInfoPtrI, flush, 4)) {
            jam();
            break;
          }
          sum_read += 4;
        }
      }

      if (treeBits & DABits::NI_LINKED_ATTR) {
        jam();
        DEBUG("NI_LINKED_ATTR");
        err = DbspjErr::InvalidTreeNodeSpecification;
        Uint32 cnt = unpackList(MAX_ATTRIBUTES_IN_TABLE, dst, tree);
        if (unlikely(cnt > MAX_ATTRIBUTES_IN_TABLE)) {
          jam();
          break;
        }

        /**
         * AttributeHeader contains attrId in 16-higher bits
         */
        for (Uint32 i = 0; i < cnt; i++) dst[i] <<= 16;
        if (unlikely(readListHasFlushAI(dst, cnt))) {
          jam();
          err = flagMaliciousTreeNode(ctx, VT_SPJ_MALFORMED_REQUEST,
                                      DbspjErr::InvalidTreeNodeSpecification);
          break;
        }

        /**
         * Read correlation factor
         */
        dst[cnt++] = AttributeHeader::CORR_FACTOR32 << 16;

        err = DbspjErr::OutOfSectionMemory;
        if (!appendToSection(attrInfoPtrI, dst, cnt)) {
          jam();
          break;
        }
        sum_read += cnt;
        if (!(treeNodePtr.p->m_bits & TreeNode::T_AGGREGATE_LEAF)) {
          treeNodePtr.p->m_bits |= TreeNode::T_EXPECT_TRANSID_AI;
        }

        // Having a key projection for LINKED child, implies not-LEAF
        treeNodePtr.p->m_bits &= ~(Uint32)TreeNode::T_LEAF;
      }
      /**
       * If no LINKED_ATTR's including the CORR_FACTOR was requested by
       * the API, the SPJ-block does its own request of a CORR_FACTOR.
       * Will be used to keep track of whether a 'match' was found
       * for the requested parent row.
       *
       * Outer-chain CTE_LOOKUP intermediates (cteAggOuterIntermediate)
       * also need the CORR read: their (possibly NULL-extended) result
       * row is what drives the chained next op for each parent row.
       */
      else if (requestPtr.p->isScan() &&
               ((treeNodePtr.p->m_bits &
                 (TreeNode::T_INNER_JOIN | TreeNode::T_FIRST_MATCH)) != 0 ||
                cteAggOuterIntermediate)) {
        jam();
        Uint32 cnt = 0;
        /**
         * Only read correlation factor
         */
        dst[cnt++] = AttributeHeader::CORR_FACTOR32 << 16;

        err = DbspjErr::OutOfSectionMemory;
        if (!appendToSection(attrInfoPtrI, dst, cnt)) {
          jam();
          break;
        }
        sum_read += cnt;
        if (!(treeNodePtr.p->m_bits & TreeNode::T_AGGREGATE_LEAF)) {
          treeNodePtr.p->m_bits |= TreeNode::T_EXPECT_TRANSID_AI;
        }
      }
      if (interpreted) {
        jam();
        /**
         * Let reads be performed *after* interpreted program
         *   i.e in "final read"-section
         */
        sectionptrs[3] = sum_read;
        /**
         * sectionptrs[4], the subroutine section, stays 0 here; a
         * T_ATTRINFO_CONSTRUCTED node sets it at each send.
         */
      }

      treeNodePtr.p->m_send.m_attrInfoPtrI = attrInfoPtrI;
      attrInfoPtrI = RNIL;
    }  // if (((treeBits & mask) | (paramBits & DABits::PI_ATTR_LIST)) != 0)

    // Empty attrinfo would cause node crash.
    if (treeNodePtr.p->m_send.m_attrInfoPtrI == RNIL) {
      jam();

      /**
       * Add a proper interpreted program with the 5-word section header
       * that DBTUP copyAttrinfo expects when interpretedFlag is set.
       * Header: [InitLen=0, ProgLen=1, SubrLen=0, ParamLen=0, RsubLen=0]
       * followed by a single ExitOK instruction.
       *
       * This is needed because DBSPJ never sets NotInterpretedFlag, so
       * DBLQH/DBTUP always process child scan attrInfo in interpreted mode.
       */
      Uint32 tmp[6] = {0, 1, 0, 0, 0, Interpreter::ExitOK()};
      err = DbspjErr::OutOfSectionMemory;
      if (unlikely(!appendToSection(treeNodePtr.p->m_send.m_attrInfoPtrI, tmp,
                                    6))) {
        jam();
        break;
      }
    }

    return 0;
  } while (0);

  if (attrInfoPtrI != RNIL) {
    jam();
    releaseSection(attrInfoPtrI);
  }

  return err;
}

/**
 * END - MODULE COMMON PARSE/UNPACK
 */

/**
 * Process a scan request for an ndb$info table. (These are used for monitoring
 * purposes and do not contain application data.)
 */
void Dbspj::execDBINFO_SCANREQ(Signal *signal) {
  DbinfoScanReq req = *CAST_PTR(DbinfoScanReq, &signal->theData[0]);
  const Ndbinfo::ScanCursor *cursor =
      CAST_CONSTPTR(Ndbinfo::ScanCursor, DbinfoScan::getCursorPtr(&req));
  Ndbinfo::Ratelimit rl;

  jamEntry();

  switch (req.tableId) {
      // The SPJ block only implements the ndbinfo.counters table.
    case Ndbinfo::COUNTERS_TABLEID: {
      Ndbinfo::counter_entry counters[] = {
          {Ndbinfo::SPJ_READS_RECEIVED_COUNTER,
           c_Counters.get_counter(CI_READS_RECEIVED)},
          {Ndbinfo::SPJ_LOCAL_READS_SENT_COUNTER,
           c_Counters.get_counter(CI_LOCAL_READS_SENT)},
          {Ndbinfo::SPJ_REMOTE_READS_SENT_COUNTER,
           c_Counters.get_counter(CI_REMOTE_READS_SENT)},
          {Ndbinfo::SPJ_READS_NOT_FOUND_COUNTER,
           c_Counters.get_counter(CI_READS_NOT_FOUND)},
          {Ndbinfo::SPJ_TABLE_SCANS_RECEIVED_COUNTER,
           c_Counters.get_counter(CI_TABLE_SCANS_RECEIVED)},
          {Ndbinfo::SPJ_LOCAL_TABLE_SCANS_SENT_COUNTER,
           c_Counters.get_counter(CI_LOCAL_TABLE_SCANS_SENT)},
          {Ndbinfo::SPJ_RANGE_SCANS_RECEIVED_COUNTER,
           c_Counters.get_counter(CI_RANGE_SCANS_RECEIVED)},
          {Ndbinfo::SPJ_LOCAL_RANGE_SCANS_SENT_COUNTER,
           c_Counters.get_counter(CI_LOCAL_RANGE_SCANS_SENT)},
          {Ndbinfo::SPJ_REMOTE_RANGE_SCANS_SENT_COUNTER,
           c_Counters.get_counter(CI_REMOTE_RANGE_SCANS_SENT)},
          {Ndbinfo::SPJ_SCAN_BATCHES_RETURNED_COUNTER,
           c_Counters.get_counter(CI_SCAN_BATCHES_RETURNED)},
          {Ndbinfo::SPJ_SCAN_ROWS_RETURNED_COUNTER,
           c_Counters.get_counter(CI_SCAN_ROWS_RETURNED)},
          {Ndbinfo::SPJ_PRUNED_RANGE_SCANS_RECEIVED_COUNTER,
           c_Counters.get_counter(CI_PRUNED_RANGE_SCANS_RECEIVED)},
          {Ndbinfo::SPJ_CONST_PRUNED_RANGE_SCANS_RECEIVED_COUNTER,
           c_Counters.get_counter(CI_CONST_PRUNED_RANGE_SCANS_RECEIVED)}};
      const size_t num_counters = sizeof(counters) / sizeof(counters[0]);

      Uint32 i = cursor->data[0];
      const BlockNumber bn = blockToMain(number());
      while (i < num_counters) {
        jam();
        Ndbinfo::Row row(signal, req);
        row.write_uint32(getOwnNodeId());
        row.write_uint32(bn);          // block number
        row.write_uint32(instance());  // block instance
        row.write_uint32(counters[i].id);

        row.write_uint64(counters[i].val);
        ndbinfo_send_row(signal, req, row, rl);
        i++;
        if (rl.need_break(req)) {
          jam();
          ndbinfo_send_scan_break(signal, req, rl, i);
          return;
        }
      }
      break;
    }

    default:
      break;
  }

  ndbinfo_send_scan_conf(signal, req, rl);
}  // Dbspj::execDBINFO_SCANREQ(Signal *signal)
