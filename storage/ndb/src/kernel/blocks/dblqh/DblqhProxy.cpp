/* Copyright (c) 2008, 2026, Oracle and/or its affiliates.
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
   Foundation, Inc., 51 Franklin St, Fifth Floor, Boston, MA 02110-1301  USA */

#include "DblqhProxy.hpp"
#include "Dblqh.hpp"
#include "DblqhCommon.hpp"
#include "JoinAggregationState.hpp"
#include "dbtup/JoinAggInterpreter.hpp"
#include <ndbapi/NdbAggregationCommon.hpp>
#include "dbtup/DbtupJitGlue.hpp"
#include <ndbd_exit_codes.h>   /* NDBD_EXIT_INVALID_CONFIG */
#include <BaseString.hpp>
#include "dbtup/jit/jit1.h"
#include "dbtup/jit/ndb_jit_bridge.h"

// Static definition for node failure counter
std::atomic<Uint32> JoinAggregationState::s_node_fail_count{0};
#if defined(VM_TRACE) || defined(ERROR_INSERT)
std::atomic<Uint32> JoinAggregationState::s_redist_pages{0};
#endif

#include <signaldata/DbspjErr.hpp>
#include <signaldata/DumpStateOrd.hpp>
#include <signaldata/ExecFragReq.hpp>
#include <signaldata/NodeRecoveryStatusRep.hpp>
#include <signaldata/StartFragReq.hpp>

#define JAM_FILE_ID 442

#if (defined(VM_TRACE) || defined(ERROR_INSERT))
// #define DEBUG_EXEC_SR 1
// #define DEBUG_STAR_AGG 1
#endif

#ifdef DEBUG_STAR_AGG
#define DEB_STAR_AGG(arglist) do { g_eventLogger->info arglist ; } while (0)
#else
#define DEB_STAR_AGG(arglist) do { } while (0)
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

/* Phase 4 RONDB-1056: log JIT compile / reject reasons. Mirror of
 * DEBUG_STAR_AGG — gated on the same VM_TRACE/ERROR_INSERT envelope
 * by sharing the umbrella define. */
#if (defined(VM_TRACE) || defined(ERROR_INSERT))
#define DEBUG_JIT 1
#endif

#ifdef DEBUG_JIT
#define DEB_JIT(arglist) do { g_eventLogger->info arglist ; } while (0)
#define DEB_JIT_IF(cond, arglist) \
  do {                            \
    if (cond) g_eventLogger->info arglist; \
  } while (0)
#else
#define DEB_JIT(arglist) do { } while (0)
#define DEB_JIT_IF(cond, arglist) do { } while (0)
#endif

#ifdef DEBUG_JIT
static void ndb_jit_event_logger(void *, const char *line) {
  g_eventLogger->info("%s", line);
}
#endif

#ifdef DEBUG_EXEC_SR
#define DEB_EXEC_SR(arglist)     \
  do {                           \
    g_eventLogger->info arglist; \
  } while (0)
#else
#define DEB_EXEC_SR(arglist) \
  do {                       \
  } while (0)
#endif

DblqhProxy::DblqhProxy(Block_context &ctx)
    : LocalProxy(DBLQH, ctx), c_tableRecSize(0), c_tableRec(0) {
  m_received_wait_all = false;
  m_lcp_started = false;
  m_outstanding_wait_lcp = 0;
  m_outstanding_start_node_lcp_req = 0;
  c_nsl_start_type = NodeState::ST_ILLEGAL_TYPE;
  NdbTick_Invalidate(&c_nsl_redo_init_start);
  for (Uint32 i = 0; i < 4; i++) NdbTick_Invalidate(&c_nsl_rec_start[i]);

  /* Register all RONDB-1056 cold-call helpers with the JIT engine.
   * Idempotent: if multiple DblqhProxy instances ever exist (e.g.,
   * tests), re-registering the same helpers is a no-op. Compiled
   * programs live in the node-global code-memory manager (Phase 8) —
   * this block no longer owns a per-proxy JIT arena. */
  dbtup_jit_register_helpers();

  // GSN_CREATE_TAB_REQ
  nsl_register_hooks();
  addRecSignal(GSN_CREATE_TAB_REQ, &DblqhProxy::execCREATE_TAB_REQ);
  addRecSignal(GSN_CREATE_TAB_CONF, &DblqhProxy::execCREATE_TAB_CONF);
  addRecSignal(GSN_CREATE_TAB_REF, &DblqhProxy::execCREATE_TAB_REF);

  // GSN_LQHADDATTREQ
  addRecSignal(GSN_LQHADDATTREQ, &DblqhProxy::execLQHADDATTREQ);
  addRecSignal(GSN_LQHADDATTCONF, &DblqhProxy::execLQHADDATTCONF);
  addRecSignal(GSN_LQHADDATTREF, &DblqhProxy::execLQHADDATTREF);

  // GSN_LQHFRAGREQ
  addRecSignal(GSN_LQHFRAGREQ, &DblqhProxy::execLQHFRAGREQ);

  // GSN_TAB_COMMITREQ
  addRecSignal(GSN_TAB_COMMITREQ, &DblqhProxy::execTAB_COMMITREQ);
  addRecSignal(GSN_TAB_COMMITCONF, &DblqhProxy::execTAB_COMMITCONF);
  addRecSignal(GSN_TAB_COMMITREF, &DblqhProxy::execTAB_COMMITREF);

  // GSN_LCP_FRAG_ORD
  addRecSignal(GSN_LCP_FRAG_ORD, &DblqhProxy::execLCP_FRAG_ORD);
  addRecSignal(GSN_LCP_FRAG_REP, &DblqhProxy::execLCP_FRAG_REP);
  addRecSignal(GSN_END_LCPCONF, &DblqhProxy::execEND_LCPCONF);
  addRecSignal(GSN_LCP_COMPLETE_REP, &DblqhProxy::execLCP_COMPLETE_REP);

  // GSN_GCP_SAVEREQ
  addRecSignal(GSN_GCP_SAVEREQ, &DblqhProxy::execGCP_SAVEREQ);
  addRecSignal(GSN_GCP_SAVECONF, &DblqhProxy::execGCP_SAVECONF);
  addRecSignal(GSN_GCP_SAVEREF, &DblqhProxy::execGCP_SAVEREF);

  // GSN_PREP_DROP_TAB_REQ
  addRecSignal(GSN_PREP_DROP_TAB_REQ, &DblqhProxy::execPREP_DROP_TAB_REQ);
  addRecSignal(GSN_PREP_DROP_TAB_CONF, &DblqhProxy::execPREP_DROP_TAB_CONF);
  addRecSignal(GSN_PREP_DROP_TAB_REF, &DblqhProxy::execPREP_DROP_TAB_REF);

  // GSN_DROP_TAB_REQ
  addRecSignal(GSN_DROP_TAB_REQ, &DblqhProxy::execDROP_TAB_REQ);
  addRecSignal(GSN_DROP_TAB_CONF, &DblqhProxy::execDROP_TAB_CONF);
  addRecSignal(GSN_DROP_TAB_REF, &DblqhProxy::execDROP_TAB_REF);

  // GSN_ALTER_TAB_REQ
  addRecSignal(GSN_ALTER_TAB_REQ, &DblqhProxy::execALTER_TAB_REQ);
  addRecSignal(GSN_ALTER_TAB_CONF, &DblqhProxy::execALTER_TAB_CONF);
  addRecSignal(GSN_ALTER_TAB_REF, &DblqhProxy::execALTER_TAB_REF);

  // GSN_START_FRAGREQ
  addRecSignal(GSN_START_FRAGREQ, &DblqhProxy::execSTART_FRAGREQ);

  // GSN_START_RECREQ
  addRecSignal(GSN_START_RECREQ, &DblqhProxy::execSTART_RECREQ);
  addRecSignal(GSN_START_RECCONF, &DblqhProxy::execSTART_RECCONF);
  addRecSignal(GSN_LOCAL_RECOVERY_COMP_REP,
               &DblqhProxy::execLOCAL_RECOVERY_COMP_REP);

  // GSN_LQH_TRANSREQ
  addRecSignal(GSN_LQH_TRANSREQ, &DblqhProxy::execLQH_TRANSREQ);
  addRecSignal(GSN_LQH_TRANSCONF, &DblqhProxy::execLQH_TRANSCONF);

  // GSN_SUB_GCP_COMPLETE_REP
  addRecSignal(GSN_SUB_GCP_COMPLETE_REP,
               &DblqhProxy::execSUB_GCP_COMPLETE_REP);

  // GSN_UNDO_LOG_LEVEL_REP
  addRecSignal(GSN_UNDO_LOG_LEVEL_REP, &DblqhProxy::execUNDO_LOG_LEVEL_REP);

  // GSN_START_NODE_LCP_REQ
  addRecSignal(GSN_START_NODE_LCP_REQ, &DblqhProxy::execSTART_NODE_LCP_REQ);

  // GSN_START_NODE_LCP_CONF
  addRecSignal(GSN_START_NODE_LCP_CONF, &DblqhProxy::execSTART_NODE_LCP_CONF);

  // GSN_EXEC_SRREQ
  addRecSignal(GSN_EXEC_SRREQ, &DblqhProxy::execEXEC_SRREQ);
  addRecSignal(GSN_EXEC_SRCONF, &DblqhProxy::execEXEC_SRCONF);

  // GSN_EXEC_FRAG
  addRecSignal(GSN_EXEC_FRAGREQ, &DblqhProxy::execEXEC_FRAGREQ);
  addRecSignal(GSN_EXEC_FRAGCONF, &DblqhProxy::execEXEC_FRAGCONF);

  // GSN_DROP_FRAG_REQ
  addRecSignal(GSN_DROP_FRAG_REQ, &DblqhProxy::execDROP_FRAG_REQ);
  addRecSignal(GSN_DROP_FRAG_CONF, &DblqhProxy::execDROP_FRAG_CONF);
  addRecSignal(GSN_DROP_FRAG_REF, &DblqhProxy::execDROP_FRAG_REF);

  // GSN_INFO_GCP_STOP_TIMER
  addRecSignal(GSN_INFO_GCP_STOP_TIMER, &DblqhProxy::execINFO_GCP_STOP_TIMER);

  // GSN_HALT_COPY_FRAG_REQ, GSN_RESUME_COPY_FRAG_REQ
  addRecSignal(GSN_HALT_COPY_FRAG_REQ, &DblqhProxy::execHALT_COPY_FRAG_REQ);
  addRecSignal(GSN_RESUME_COPY_FRAG_REQ,
               &DblqhProxy::execRESUME_COPY_FRAG_REQ);

  // GSN_CREATE_DB_REQ
  addRecSignal(GSN_CREATE_DB_REQ, &DblqhProxy::execCREATE_DB_REQ);
  addRecSignal(GSN_CREATE_DB_CONF, &DblqhProxy::execCREATE_DB_CONF);
  addRecSignal(GSN_CREATE_DB_REF, &DblqhProxy::execCREATE_DB_REF);

  // GSN_ALTER_DB_REQ
  addRecSignal(GSN_ALTER_DB_REQ, &DblqhProxy::execALTER_DB_REQ);
  addRecSignal(GSN_ALTER_DB_CONF, &DblqhProxy::execALTER_DB_CONF);
  addRecSignal(GSN_ALTER_DB_REF, &DblqhProxy::execALTER_DB_REF);

  // GSN_DROP_DB_REQ
  addRecSignal(GSN_DROP_DB_REQ, &DblqhProxy::execDROP_DB_REQ);
  addRecSignal(GSN_DROP_DB_CONF, &DblqhProxy::execDROP_DB_CONF);
  addRecSignal(GSN_DROP_DB_REF, &DblqhProxy::execDROP_DB_REF);

  // GSN_CONNECT_TABLE_DB_REQ
  addRecSignal(GSN_CONNECT_TABLE_DB_REQ,
               &DblqhProxy::execCONNECT_TABLE_DB_REQ);
  addRecSignal(GSN_CONNECT_TABLE_DB_CONF,
               &DblqhProxy::execCONNECT_TABLE_DB_CONF);
  addRecSignal(GSN_CONNECT_TABLE_DB_REF,
               &DblqhProxy::execCONNECT_TABLE_DB_REF);

  // GSN_DISCONNECT_TABLE_DB_REQ
  addRecSignal(GSN_DISCONNECT_TABLE_DB_REQ,
               &DblqhProxy::execDISCONNECT_TABLE_DB_REQ);
  addRecSignal(GSN_DISCONNECT_TABLE_DB_CONF,
               &DblqhProxy::execDISCONNECT_TABLE_DB_CONF);
  addRecSignal(GSN_DISCONNECT_TABLE_DB_REF,
               &DblqhProxy::execDISCONNECT_TABLE_DB_REF);

  addRecSignal(GSN_QUOTA_OVERLOAD_REP,
               &DblqhProxy::execQUOTA_OVERLOAD_REP);

  // Overrides LocalProxy's handler (registered by its constructor).
  addRecSignal(GSN_NDB_TAMPER, &DblqhProxy::execNDB_TAMPER, true);

  // GSN_JOIN_AGG signals (setup + release handled by proxy)
  addRecSignal(GSN_JOIN_AGG_SETUP_REQ,
               &DblqhProxy::execJOIN_AGG_SETUP_REQ);
  addRecSignal(GSN_JOIN_AGG_RELEASE_REQ,
               &DblqhProxy::execJOIN_AGG_RELEASE_REQ);
  addRecSignal(GSN_JOIN_AGG_NODE_FAIL_REP,
               &DblqhProxy::execJOIN_AGG_NODE_FAIL_REP);
  addRecSignal(GSN_CONTINUEB,
               &DblqhProxy::execCONTINUEB);
}

DblqhProxy::~DblqhProxy() {
  /* RONDB-1056: nothing JIT to tear down here. Compiled leaf programs
   * are reuse-cache entries released at JOIN_AGG teardown
   * (dbtup_jit_release_agg, Phase 6-4) and the code memory they use
   * belongs to the node-global manager, not this block. */
}

SimulatedBlock *DblqhProxy::newWorker(Uint32 instanceNo) {
  return new Dblqh(m_ctx, instanceNo, DBLQH);
}

// GSN_NDB_TAMPER

void DblqhProxy::execNDB_TAMPER(Signal *signal) {
  jamEntry();
#ifdef ERROR_INSERT
  /* CMVMI addresses the DBLQH error inserts (5000-5999) to this proxy
   * only, and LocalProxy forwards them to the LDM instances.  The
   * query-thread LQH instances (DBQLQH, behind DbqlqhProxy) get nothing
   * but the clear, although TRPMAN routes V_QUERY-addressed LQHKEYREQ,
   * SCAN_FRAGREQ, CTE_LOOKUP_REQ and JOIN_AGG_NULL_ROW_REQ to them as
   * well as to the LDMs.  A hook that acts on whichever instance runs
   * the request (the RONDB-1120 park sweeper and replay holds among
   * them) is then armed on some of the instances only: PK-8's first run
   * had a query-thread instance sweep 1020 parked consumers 10 ms after
   * they parked, past the hold armed on every LDM.  Forward the codes
   * from ZFIRST_QUERY_THREAD_ERROR_INSERT on to DbqlqhProxy, which fans
   * them out to its workers; code 0 reaches every proxy from CMVMI. */
  if (signal->theData[0] >= 5155 && signal->theData[0] <= 5157) {
    /* Node-wide one-shot inserts (Dblqh.hpp): one token per node, armed
     * here once, before the instances get the insert. */
    lqh_arm_node_one_shot_error();
  }
  if (signal->theData[0] >= ZFIRST_QUERY_THREAD_ERROR_INSERT &&
      globalData.ndbMtQueryWorkers > 0) {
    jam();
    sendSignal(DBQLQH_REF, GSN_NDB_TAMPER, signal, signal->getLength(),
               JBB);
  }
#endif
  LocalProxy::execNDB_TAMPER(signal);
}

// GSN_NDB_STTOR

void DblqhProxy::callNDB_STTOR(Signal *signal) {
  jam();
  Ss_READ_NODES_REQ &ss = c_ss_READ_NODESREQ;
  ndbrequire(ss.m_gsn == 0);

  const Uint32 startPhase = signal->theData[2];
  c_nsl_start_type = signal->theData[3];
  if (startPhase == 1 &&
      (c_nsl_start_type == NodeState::ST_INITIAL_START ||
       c_nsl_start_type == NodeState::ST_INITIAL_NODE_RESTART)) {
    jam();
    /* [NODE-START] step 4: the workers initialise the REDO log in phase 1
       and reply NDB_STTORRY when done; the fan-in is the node-wide end. */
    c_nsl_redo_init_start = NdbTick_getCurrentTicks();
    Ss_NDB_STTOR &nss = ssFind<Ss_NDB_STTOR>(1);
    nss.m_sendCONF = (SsFUNCREP)&DblqhProxy::sendNDB_STTORRY_nsl;
  }
  switch (startPhase) {
    case 3:
      jam();
      ss.m_gsn = GSN_NDB_STTOR;
      sendREAD_NODESREQ(signal);
      break;
    default:
      jam();
      backNDB_STTOR(signal);
      break;
  }
}

void DblqhProxy::sendNDB_STTORRY_nsl(Signal *signal, Uint32 ssId) {
  jam();
  Ss_NDB_STTOR &ss = ssFind<Ss_NDB_STTOR>(ssId);
  if (lastReply(ss)) {
    jam();
    nsl_node_completed(NodeStartLog::NSL_REDO_INIT, c_nsl_redo_init_start);
  }
  LocalProxy::sendNDB_STTORRY(signal, ssId);
}

/**
 * The LQH steps run on the workers only for the start types below;
 * otherwise the workers printed 'skipped' and the fan-in passes
 * trivially, so the proxy prints no node-wide line either.
 */
bool DblqhProxy::nsl_step_runs(Uint32 step) const {
  const Uint32 t = c_nsl_start_type;
  switch (step) {
    case NodeStartLog::NSL_REDO_INIT:
      return (t == NodeState::ST_INITIAL_START ||
              t == NodeState::ST_INITIAL_NODE_RESTART);
    case NodeStartLog::NSL_RESTORE:
      /* An initial node restart copies the fragments from the live
         nodes in this step instead of restoring them from an LCP. */
      return (t == NodeState::ST_NODE_RESTART ||
              t == NodeState::ST_SYSTEM_RESTART ||
              t == NodeState::ST_INITIAL_NODE_RESTART);
    case NodeStartLog::NSL_UNDO_DD:
    case NodeStartLog::NSL_REDO_EXEC:
      return (t == NodeState::ST_NODE_RESTART ||
              t == NodeState::ST_SYSTEM_RESTART);
    case NodeStartLog::NSL_INDEX_REBUILD:
      return (t == NodeState::ST_NODE_RESTART ||
              t == NodeState::ST_SYSTEM_RESTART ||
              t == NodeState::ST_INITIAL_NODE_RESTART);
    default:
      return false;
  }
}

/**
 * System restart, non-master: the master's DIH read and distributed the
 * metadata (step 7) for this node too; account for that step once, at
 * the first START_FRAGREQ or, for a node holding no fragment, at the
 * START_RECREQ. DBDIH printed the step's 'started' line in the main
 * thread and publishes its start tick atomically for this proxy, which
 * runs in the rep thread (mt.cpp thr_LOCAL).
 */
void DblqhProxy::nsl_sr_metadata_completed(Uint32 sender) {
  if (c_nsl_start_type != NodeState::ST_SYSTEM_RESTART ||
      sender == getOwnNodeId() || c_nsl_sr_metadata_done) {
    jam();
    return;
  }
  c_nsl_sr_metadata_done = true;
  const NDB_TICKS now = NdbTick_getCurrentTicks();
  const Uint64 since = nsl_dih_sr_metadata_start();
  const Int64 elapsed =
      (since != 0) ? (Int64)NdbTick_Elapsed(NDB_TICKS(since), now).seconds()
                   : -1;
  char buf[NodeStartLog::BUF_SIZE];
  Uint64 sub_start = 0;
  Uint32 tables = 0;
  if (nsl_dih_sr_receiving_tables(sub_start, tables)) {
    jam();
    /* Sub-step 2 (receiving the tables) ends with the step; DBDIH
       printed its started and progress lines. */
    NodeStartLog::line(buf, sizeof(buf), NodeStartLog::NSL_METADATA, 2,
                       c_nsl_start_type, "completed",
                       (Int64)NdbTick_Elapsed(NDB_TICKS(sub_start), now)
                           .seconds(),
                       "received %u table objects from master node %u",
                       tables, sender);
  }
  NodeStartLog::line(buf, sizeof(buf), NodeStartLog::NSL_METADATA, 0,
                     c_nsl_start_type, "completed", elapsed,
                     "metadata distributed by master node %u", sender);
}

/* One node-wide 'started' line. */
void DblqhProxy::nsl_node_started(Uint32 step) {
  if (!nsl_step_runs(step)) {
    jam();
    return;
  }
  char buf[NodeStartLog::BUF_SIZE];
  NodeStartLog::line(buf, sizeof(buf), step, 0, c_nsl_start_type, "started",
                     -1);
}

/* One node-wide 'completed' line per LQH step at its fan-in. */
void DblqhProxy::nsl_node_completed(Uint32 step, const NDB_TICKS &since) {
  const Uint32 t = c_nsl_start_type;
  if (!nsl_step_runs(step)) {
    jam();
    return;
  }
  const Int64 elapsed =
      NdbTick_IsValid(since)
          ? (Int64)NdbTick_Elapsed(since, NdbTick_getCurrentTicks()).seconds()
          : -1;
  char buf[NodeStartLog::BUF_SIZE];
  if (step == NodeStartLog::NSL_REDO_INIT) {
    jam();
    /**
     * Only the LDMs that own REDO log parts initialize files and print
     * a per-LDM completion (part i is owned by LDM i for fewer parts
     * than LDMs); name that count rather than all the workers.
     */
    const Uint32 parts = globalData.ndbLogParts;
    const Uint32 ldms = nsl_ldms_with_log_parts();
    NodeStartLog::line(buf, sizeof(buf), step, 0, t, "completed", elapsed,
                       "all %u LDMs holding the %u REDO log"
                       " parts",
                       ldms, parts);
    return;
  }
  if (step == NodeStartLog::NSL_RESTORE) {
    jam();
    /**
     * Only the workers that received a START_FRAGREQ restored (copied,
     * in an initial node restart) anything and printed a per-LDM
     * completion; a node without a node group holds no fragment and
     * prints none. Name what happened instead of claiming every LDM.
     */
    const Uint32 with_frags = c_nsl_workers_with_frags.count();
    const bool copied = (t == NodeState::ST_INITIAL_NODE_RESTART);
    if (with_frags == 0) {
      jam();
      if (copied) {
        NodeStartLog::line(buf, sizeof(buf), step, 0, t, "completed", elapsed,
                           "no fragments to copy to this"
                           " node");
      } else {
        NodeStartLog::line(buf, sizeof(buf), step, 0, t, "completed", elapsed,
                           "no fragments to restore on this"
                           " node");
      }
      return;
    }
    if (with_frags < c_workers) {
      jam();
      if (copied) {
        NodeStartLog::line(buf, sizeof(buf), step, 0, t, "completed", elapsed,
                           "%u of %u LDMs received fragments"
                           " to copy",
                           with_frags, c_workers);
      } else {
        NodeStartLog::line(buf, sizeof(buf), step, 0, t, "completed", elapsed,
                           "%u of %u LDMs held fragments to"
                           " restore",
                           with_frags, c_workers);
      }
      return;
    }
  }
  NodeStartLog::line(buf, sizeof(buf), step, 0, t, "completed", elapsed,
                     "all %u LDMs", c_workers);
}

/**
 * Registered in nsl_register_hooks() as the corresponding nsl_*() read of NodeStartLog.hpp: the node-wide step 9 start for the LDM
 * workers (0 before it, and in ndbd, which has no proxy).
 */
static Uint64 nsl_lqh_proxy_undo_dd_start_impl() {
  if (globalData.ndbMtLqhWorkers == 0) {
    return 0;
  }
  const DblqhProxy *proxy = (const DblqhProxy *)globalData.getBlock(DBLQH);
  return (proxy != nullptr) ? proxy->nsl_undo_dd_start() : 0;
}

/**
 * Registered in nsl_register_hooks() as the corresponding nsl_*() read of NodeStartLog.hpp: a worker's step 6 completion counted in
 * the proxy; returns the count and the number of LDMs that hold REDO log
 * parts (0 in ndbd, which has no proxy and no node-wide LQH lines).
 */
static Uint32 nsl_lqh_proxy_redo_prepare_done_impl(
    Uint32 &ldms_with_log_parts) {
  ldms_with_log_parts = 0;
  if (globalData.ndbMtLqhWorkers == 0) {
    return 0;
  }
  DblqhProxy *proxy = (DblqhProxy *)globalData.getBlock(DBLQH);
  if (proxy == nullptr) {
    return 0;
  }
  ldms_with_log_parts = proxy->nsl_ldms_with_log_parts();
  return proxy->nsl_redo_prepare_done_inc();
}

void DblqhProxy::nsl_register_hooks() {
  GlobalData::NodeStartLogHooks &h = globalData.theNodeStartLogHooks;
  h.lqh_proxy_undo_dd_start = nsl_lqh_proxy_undo_dd_start_impl;
  h.lqh_proxy_redo_prepare_done = nsl_lqh_proxy_redo_prepare_done_impl;
}

// GSN_READ_CONFIG_REQ
void DblqhProxy::callREAD_CONFIG_REQ(Signal *signal) {
  jam();
  const ReadConfigReq *req = (const ReadConfigReq *)signal->getDataPtr();
  ndbrequire(req->noOfParameters == 0);

  const ndb_mgm_configuration_iterator *p =
      m_ctx.m_config.getOwnConfigIterator();
  ndbrequire(p != 0);

  ndbrequire(!ndb_mgm_get_int_parameter(p, CFG_TUP_TABLE, &c_tableRecSize));
  c_tableRec = (Uint8 *)allocRecord("TableRec", sizeof(Uint8), c_tableRecSize);
  D("proxy:" << V(c_tableRecSize));
  Uint32 i;
  for (i = 0; i < c_tableRecSize; i++) c_tableRec[i] = 0;

  // Max concurrent aggregation states per data node.
  // Each pushed aggregation query uses one state.
  // Configurable via JoinAggStatePoolSize (default 256).
  Uint32 joinAggPoolSize = 256;
  ndb_mgm_get_int_parameter(p, CFG_DB_JOIN_AGG_STATE_POOL_SIZE,
                            &joinAggPoolSize);
  initJoinAggStatePool(joinAggPoolSize);
  /* RONDB-1120 P0: identity hash (fixed 16384 entries, ~500 kB). */
  initJoinAggIdentityHash();

  /* RONDB-1056 Phase 8: CompiledInterpreter (JIT) mode. Node-global; set
   * here once (before any scan/aggregation traffic) and consulted at every
   * JIT compile site. Default OFF (2026-09-08) if unset. AUTO / ON are
   * only valid on CPUs with a stencil backend (x86_64, aarch64): on any
   * other architecture the node refuses to start with such a config
   * rather than silently running the interpreter — the operator must
   * set CompiledInterpreter=OFF for that node. */
  Uint32 jitMode = NDB_COMPILED_INTERPRETER_OFF;
  ndb_mgm_get_int_parameter(p, CFG_DB_COMPILED_INTERPRETER, &jitMode);
  if (jitMode != NDB_COMPILED_INTERPRETER_OFF &&
      !dbtup_jit_platform_supported()) {
    char buf[256];
    BaseString::snprintf(buf, sizeof(buf),
                         "CompiledInterpreter=%s is not supported on this "
                         "CPU architecture (no JIT backend; only x86_64 and "
                         "aarch64 have one). Set CompiledInterpreter=OFF "
                         "for this node.",
                         jitMode == NDB_COMPILED_INTERPRETER_ON ? "ON" : "AUTO");
    progError(__LINE__, NDBD_EXIT_INVALID_CONFIG, buf);
  }
  dbtup_jit_set_mode(jitMode);

  backREAD_CONFIG_REQ(signal);
}

// GSN_INFO_GCP_STOP_TIMER
void DblqhProxy::execINFO_GCP_STOP_TIMER(Signal *signal) {
  jam();
  for (Uint32 i = 0; i < c_workers; i++) {
    jam();
    sendSignal(workerRef(i), GSN_INFO_GCP_STOP_TIMER, signal,
               signal->getLength(), JBB);
  }
}

// GSN_CREATE_TAB_REQ

// there is no consistent LQH connect pointer to use as ssId

void DblqhProxy::execCREATE_TAB_REQ(Signal *signal) {
  jam();
  Ss_CREATE_TAB_REQ &ss = ssSeize<Ss_CREATE_TAB_REQ>(1);

  const CreateTabReq *req = (const CreateTabReq *)signal->getDataPtr();
  ss.m_req = *req;
  ndbrequire(signal->getLength() == CreateTabReq::SignalLengthLDM);

  SectionHandle handle(this, signal);
  saveSections(ss, handle);

  sendREQ(signal, ss);
}

void DblqhProxy::sendCREATE_TAB_REQ(Signal *signal, Uint32 ssId,
                                    SectionHandle *handle) {
  jam();
  Ss_CREATE_TAB_REQ &ss = ssFind<Ss_CREATE_TAB_REQ>(ssId);

  CreateTabReq *req = (CreateTabReq *)signal->getDataPtrSend();
  *req = ss.m_req;
  req->senderRef = reference();
  req->senderData = ssId;
  sendSignalNoRelease(workerRef(ss.m_worker), GSN_CREATE_TAB_REQ, signal,
                      CreateTabReq::SignalLengthLDM, JBB, handle);
}

void DblqhProxy::execCREATE_TAB_CONF(Signal *signal) {
  jam();
  const CreateTabConf *conf = (const CreateTabConf *)signal->getDataPtr();
  Uint32 ssId = conf->senderData;
  Ss_CREATE_TAB_REQ &ss = ssFind<Ss_CREATE_TAB_REQ>(ssId);
  recvCONF(signal, ss);
}

void DblqhProxy::execCREATE_TAB_REF(Signal *signal) {
  jam();
  const CreateTabRef *ref = (const CreateTabRef *)signal->getDataPtr();
  Uint32 ssId = ref->senderData;
  Ss_CREATE_TAB_REQ &ss = ssFind<Ss_CREATE_TAB_REQ>(ssId);
  recvREF(signal, ss, ref->errorCode);
}

void DblqhProxy::sendCREATE_TAB_CONF(Signal *signal, Uint32 ssId) {
  jam();
  Ss_CREATE_TAB_REQ &ss = ssFind<Ss_CREATE_TAB_REQ>(ssId);
  BlockReference dictRef = ss.m_req.senderRef;

  {
    const CreateTabConf *conf = (const CreateTabConf *)signal->getDataPtr();
    ss.m_lqhConnectPtr[ss.m_worker] = conf->lqhConnectPtr;
  }

  if (!lastReply(ss)) {
    jam();
    return;
  }

  if (ss.m_error == 0) {
    jam();
    CreateTabConf *conf = (CreateTabConf *)signal->getDataPtrSend();
    conf->senderRef = reference();
    conf->senderData = ss.m_req.senderData;
    conf->lqhConnectPtr = ssId;
    sendSignal(dictRef, GSN_CREATE_TAB_CONF, signal,
               CreateTabConf::SignalLength, JBB);

    // inform DBTUP proxy
    CreateTabReq *req = (CreateTabReq *)signal->getDataPtrSend();
    *req = ss.m_req;
    EXECUTE_DIRECT(DBTUP, GSN_CREATE_TAB_REQ, signal,
                   CreateTabReq::SignalLength);

    Uint32 tableId = ss.m_req.tableId;
    ndbrequire(tableId < c_tableRecSize);
    c_tableRec[tableId] = 1;
  } else {
    jam();
    CreateTabRef *ref = (CreateTabRef *)signal->getDataPtrSend();
    ref->senderRef = reference();
    ref->senderData = ss.m_req.senderData;
    ref->errorCode = ss.m_error;
    ref->errorLine = 0;
    ref->errorKey = 0;
    ref->errorStatus = 0;
    sendSignal(dictRef, GSN_CREATE_TAB_REF, signal, CreateTabRef::SignalLength,
               JBB);
    ssRelease<Ss_CREATE_TAB_REQ>(ssId);
  }
}

// GSN_LQHADDATTREQ [ sub-op ]

void DblqhProxy::execLQHADDATTREQ(Signal *signal) {
  jam();
  const LqhAddAttrReq *req = (const LqhAddAttrReq *)signal->getDataPtr();
  Uint32 ssId = req->lqhFragPtr;
  Ss_LQHADDATTREQ &ss = ssSeize<Ss_LQHADDATTREQ>(ssId);

  const Uint32 reqlength = LqhAddAttrReq::HeaderLength +
                           req->noOfAttributes * LqhAddAttrReq::EntryLength;
  ndbrequire(signal->getLength() == reqlength);
  memcpy(&ss.m_req, req, reqlength << 2);
  ss.m_reqlength = reqlength;

  /**
   * Count LQHFRAGREQ,
   *   so that I can release CREATE_TAB_REQ after last attribute has been
   *   processed
   */
  Ss_CREATE_TAB_REQ &ss_main = ssFind<Ss_CREATE_TAB_REQ>(ssId);
  ndbrequire(ss_main.m_req.noOfAttributes >= req->noOfAttributes);
  ss_main.m_req.noOfAttributes -= req->noOfAttributes;

  /* Save long section(s) in ss for forwarding to
   * workers
   */
  SectionHandle handle(this, signal);
  saveSections(ss, handle);

  sendREQ(signal, ss);
}

void DblqhProxy::sendLQHADDATTREQ(Signal *signal, Uint32 ssId,
                                  SectionHandle *handle) {
  jam();
  Ss_LQHADDATTREQ &ss = ssFind<Ss_LQHADDATTREQ>(ssId);
  Ss_CREATE_TAB_REQ &ss_main = ssFind<Ss_CREATE_TAB_REQ>(ssId);

  LqhAddAttrReq *req = (LqhAddAttrReq *)signal->getDataPtrSend();
  const Uint32 reqlength = ss.m_reqlength;
  memcpy(req, &ss.m_req, reqlength << 2);
  req->lqhFragPtr = ss_main.m_lqhConnectPtr[ss.m_worker];
  req->noOfAttributes = ss.m_req.noOfAttributes;
  req->senderData = ssId;
  req->senderAttrPtr = ss.m_req.senderAttrPtr;
  sendSignalNoRelease(workerRef(ss.m_worker), GSN_LQHADDATTREQ, signal,
                      reqlength, JBB, handle);
}

void DblqhProxy::execLQHADDATTCONF(Signal *signal) {
  jam();
  const LqhAddAttrConf *conf = (const LqhAddAttrConf *)signal->getDataPtr();
  Uint32 ssId = conf->senderData;
  Ss_LQHADDATTREQ &ss = ssFind<Ss_LQHADDATTREQ>(ssId);
  recvCONF(signal, ss);
}

void DblqhProxy::execLQHADDATTREF(Signal *signal) {
  jam();
  const LqhAddAttrRef *ref = (const LqhAddAttrRef *)signal->getDataPtr();
  Uint32 ssId = ref->senderData;
  Ss_LQHADDATTREQ &ss = ssFind<Ss_LQHADDATTREQ>(ssId);
  recvREF(signal, ss, ref->errorCode);
}

void DblqhProxy::sendLQHADDATTCONF(Signal *signal, Uint32 ssId) {
  jam();
  Ss_LQHADDATTREQ &ss = ssFind<Ss_LQHADDATTREQ>(ssId);
  Ss_CREATE_TAB_REQ &ss_main = ssFind<Ss_CREATE_TAB_REQ>(ssId);
  BlockReference dictRef = ss_main.m_req.senderRef;

  if (!lastReply(ss)) {
    jam();
    return;
  }

  if (ss.m_error == 0) {
    jam();
    LqhAddAttrConf *conf = (LqhAddAttrConf *)signal->getDataPtrSend();
    conf->senderData = ss.m_req.senderData;
    conf->senderAttrPtr = ss.m_req.senderAttrPtr;
    sendSignal(dictRef, GSN_LQHADDATTCONF, signal, LqhAddAttrConf::SignalLength,
               JBB);

    if (ss_main.m_req.noOfAttributes == 0) {
      jam();
      /**
       * All the attributes has been processed
       *   release create_table object
       */
      ssRelease<Ss_CREATE_TAB_REQ>(ssId);
    }
  } else {
    jam();
    LqhAddAttrRef *ref = (LqhAddAttrRef *)signal->getDataPtrSend();
    ref->senderData = ss.m_req.senderData;
    ref->errorCode = ss.m_error;
    sendSignal(dictRef, GSN_LQHADDATTREF, signal, LqhAddAttrRef::SignalLength,
               JBB);
    ssRelease<Ss_CREATE_TAB_REQ>(ssId);
  }

  ssRelease<Ss_LQHADDATTREQ>(ssId);
}

// GSN_LQHFRAGREQ [ pass-through ]

void DblqhProxy::execLQHFRAGREQ(Signal *signal) {
  jam();
  LqhFragReq *req = (LqhFragReq *)signal->getDataPtrSend();
  Uint32 instanceNo = getInstance(req->tableId, req->fragId);

  /* Ensure instance hasn't quietly mapped back to proxy! */
  ndbrequire(signal->getSendersBlockRef() != reference());

  // wl4391_todo impl. method that fakes senders block-ref
  sendSignal(numberToRef(DBLQH, instanceNo, getOwnNodeId()), GSN_LQHFRAGREQ,
             signal, signal->getLength(), JBB);
}

// GSN_TAB_COMMITREQ [ sub-op ]

void DblqhProxy::execTAB_COMMITREQ(Signal *signal) {
  jam();
  Ss_TAB_COMMITREQ &ss = ssSeize<Ss_TAB_COMMITREQ>(1);  // lost connection

  const TabCommitReq *req = (const TabCommitReq *)signal->getDataPtr();
  ss.m_req = *req;
  sendREQ(signal, ss);
}

void DblqhProxy::sendTAB_COMMITREQ(Signal *signal, Uint32 ssId,
                                   SectionHandle *handle) {
  jam();
  Ss_TAB_COMMITREQ &ss = ssFind<Ss_TAB_COMMITREQ>(ssId);

  TabCommitReq *req = (TabCommitReq *)signal->getDataPtrSend();
  req->senderRef = reference();
  req->senderData = ssId;
  req->tableId = ss.m_req.tableId;
  sendSignalNoRelease(workerRef(ss.m_worker), GSN_TAB_COMMITREQ, signal,
                      TabCommitReq::SignalLength, JBB, handle);
}

void DblqhProxy::execTAB_COMMITCONF(Signal *signal) {
  jam();
  const TabCommitConf *conf = (TabCommitConf *)signal->getDataPtr();
  Uint32 ssId = conf->senderData;
  Ss_TAB_COMMITREQ &ss = ssFind<Ss_TAB_COMMITREQ>(ssId);
  recvCONF(signal, ss);
}

void DblqhProxy::execTAB_COMMITREF(Signal *signal) {
  jam();
  const TabCommitRef *ref = (TabCommitRef *)signal->getDataPtr();
  Uint32 ssId = ref->senderData;
  Ss_TAB_COMMITREQ &ss = ssFind<Ss_TAB_COMMITREQ>(ssId);

  // wl4391_todo omit extra info now since DBDICT only does ndbrequire
  recvREF(signal, ss, ref->errorCode);
}

void DblqhProxy::sendTAB_COMMITCONF(Signal *signal, Uint32 ssId) {
  jam();
  Ss_TAB_COMMITREQ &ss = ssFind<Ss_TAB_COMMITREQ>(ssId);
  BlockReference dictRef = ss.m_req.senderRef;

  if (!lastReply(ss)) {
    jam();
    return;
  }

  if (ss.m_error == 0) {
    jam();
    TabCommitConf *conf = (TabCommitConf *)signal->getDataPtrSend();
    conf->senderData = ss.m_req.senderData;
    conf->nodeId = getOwnNodeId();
    conf->tableId = ss.m_req.tableId;
    sendSignal(dictRef, GSN_TAB_COMMITCONF, signal, TabCommitConf::SignalLength,
               JBB);
  } else {
    jam();
    TabCommitRef *ref = (TabCommitRef *)signal->getDataPtrSend();
    ref->senderData = ss.m_req.senderData;
    ref->nodeId = getOwnNodeId();
    ref->tableId = ss.m_req.tableId;
    sendSignal(dictRef, GSN_TAB_COMMITREF, signal, TabCommitRef::SignalLength,
               JBB);
    return;
  }

  ssRelease<Ss_TAB_COMMITREQ>(ssId);
}

// LCP handling

Uint32 DblqhProxy::getNoOfOutstanding(const LcpRecord &rec) const {
  ndbrequire(rec.m_lcp_frag_ord_cnt >= rec.m_lcp_frag_rep_cnt);
  return rec.m_lcp_frag_ord_cnt - rec.m_lcp_frag_rep_cnt;
}

void DblqhProxy::execLCP_FRAG_ORD(Signal *signal) {
  jam();
  ndbrequire(signal->getLength() == LcpFragOrd::SignalLength);

  const LcpFragOrd *req = (const LcpFragOrd *)signal->getDataPtr();
  const LcpFragOrd req_copy = *req;

  bool lcp_complete_ord = req->requestInfo & LcpFragOrd::LastFragmentFlag;

  if (c_lcpRecord.m_state == LcpRecord::L_IDLE) {
    jam();
    if (c_lcpRecord.m_lcpId == req->lcpId) {
      jam();
      /**
       * In master take over the new master doesn't get the perfect view
       * of our state immediately. So he can resend LCP_FRAG_ORDs that
       * were already sent. In this case we have already completed the
       * LCP and the new master is sending messages which it doesn't
       * know has been sent already.
       */
      D("LCP: Already completed" << V(req->lcpId));
      return;
    }
    D("LCP: start" << V(req->lcpId));
    c_lcpRecord.m_lcpId = req->lcpId;
    c_lcpRecord.m_keepGci = req->keepGci;
    c_lcpRecord.m_lcp_frag_rep_cnt = 0;
    c_lcpRecord.m_lcp_frag_ord_cnt = 0;
    c_lcpRecord.m_complete_outstanding = 0;
    c_lcpRecord.m_lastFragmentFlag = 0;

    // handle start of LCP in PGMAN and TSMAN
    LcpFragOrd *req = (LcpFragOrd *)signal->getDataPtrSend();
    *req = req_copy;
    EXECUTE_DIRECT(TSMAN, GSN_LCP_FRAG_ORD, signal, LcpFragOrd::SignalLength);

    c_lcpRecord.m_state = LcpRecord::L_RUNNING;
  }

  jam();
  D("LCP: continue" << V(req->lcpId) << V(c_lcpRecord.m_lcp_frag_ord_cnt));
  ndbrequire(c_lcpRecord.m_lcpId == req->lcpId);

  if (c_lcpRecord.m_lastFragmentFlag) {
    jam();
    /**
     * We receive a new LCP_FRAG_ORD after already receiving a last flag on
     * the LCP. We can safely drop this signal since it must have been
     * generated by a new master that didn't know that the old master already
     * sent the last fragment flag.
     */
    D("LCP: lastFragmentFlag already received");
    return;
  }
  ndbrequire(c_lcpRecord.m_state == LcpRecord::L_RUNNING);
  if (lcp_complete_ord) {
    jam();
    c_lcpRecord.m_lastFragmentFlag = 1;
    if (getNoOfOutstanding(c_lcpRecord) == 0) {
      jam();
      completeLCP(signal);
      return;
    }

    /**
     * Wait for all LCP_FRAG_ORD/REP to complete
     */
    return;
  } else {
    jam();
    c_lcpRecord.m_last_lcp_frag_ord = req_copy;
  }

  c_lcpRecord.m_lcp_frag_ord_cnt++;

  // Forward
  ndbrequire(req->tableId < c_tableRecSize);
  if (c_tableRec[req->tableId] == 0) {
    jam();
    /**
     * Table has been dropped.
     * Send to lqh-0...that will handle it...
     */
    sendSignal(workerRef(0), GSN_LCP_FRAG_ORD, signal, LcpFragOrd::SignalLength,
               JBB);
  } else {
    jam();
    Uint32 instanceNo = getInstance(req->tableId, req->fragmentId);
    sendSignal(numberToRef(DBLQH, instanceNo, getOwnNodeId()), GSN_LCP_FRAG_ORD,
               signal, LcpFragOrd::SignalLength, JBB);
  }
}

void DblqhProxy::execLCP_FRAG_REP(Signal *signal) {
  jam();
  LcpFragRep *conf = (LcpFragRep *)signal->getDataPtr();
  ndbrequire(c_lcpRecord.m_state == LcpRecord::L_RUNNING);
  c_lcpRecord.m_lcp_frag_rep_cnt++;

  if (signal->length() == 1) {
    /**
     * An ignored signal is reported back to keep track of number of
     * outstanding LCP_FRAG_ORD operations.
     */
    jam();
    if (c_lcpRecord.m_lastFragmentFlag &&
        (getNoOfOutstanding(c_lcpRecord) == 0)) {
      jam();
      completeLCP(signal);
    }
    return;
  }
  ndbrequire(signal->getLength() == LcpFragRep::SignalLength);
  ndbrequire(c_lcpRecord.m_lcpId == conf->lcpId);

  D("LCP: rep" << V(conf->lcpId) << V(c_lcpRecord.m_lcp_frag_rep_cnt));

  /**
   * But instead of broadcasting to all DIH's
   *   send to local that will do the broadcast
   */
  conf->nodeId = LcpFragRep::BROADCAST_REQ;
  sendSignal(DBDIH_REF, GSN_LCP_FRAG_REP, signal, LcpFragRep::SignalLength,
             JBB);

  if (c_lcpRecord.m_lastFragmentFlag) {
    jam();
    /**
     * lastFragmentFlag has arrived...
     */
    if (getNoOfOutstanding(c_lcpRecord) == 0) {
      jam();
      /*
       *   and we have all fragments has been processed
       */
      completeLCP(signal);
    }
    return;
  }
}

void DblqhProxy::completeLCP(Signal *signal) {
  jam();
  ndbrequire(c_lcpRecord.m_state == LcpRecord::L_RUNNING);
  c_lcpRecord.m_state = LcpRecord::L_COMPLETING_1;
  ndbrequire(c_lcpRecord.m_complete_outstanding == 0);

  /**
   * send LCP_FRAG_ORD (lastFragmentFlag = true)
   *   to all LQH instances...
   *   they will reply with LCP_COMPLETE_REP
   */
  LcpFragOrd *ord = (LcpFragOrd *)signal->getDataPtrSend();
  ord->tableId = RNIL;
  ord->fragmentId = RNIL;
  ord->lcpNo = RNIL;
  ord->lcpId = c_lcpRecord.m_lcpId;
  ord->requestInfo = LcpFragOrd::LastFragmentFlag;
  ord->keepGci = c_lcpRecord.m_keepGci;
  for (Uint32 i = 0; i < c_workers; i++) {
    jam();
    c_lcpRecord.m_complete_outstanding++;
    sendSignal(workerRef(i), GSN_LCP_FRAG_ORD, signal, LcpFragOrd::SignalLength,
               JBB);
  }
}

void DblqhProxy::execLCP_COMPLETE_REP(Signal *signal) {
  jamEntry();
  ndbrequire(c_lcpRecord.m_state == LcpRecord::L_COMPLETING_1);
  ndbrequire(c_lcpRecord.m_complete_outstanding);
  c_lcpRecord.m_complete_outstanding--;

  if (c_lcpRecord.m_complete_outstanding == 0) {
    /**
     * TSMAN needs to know when LCP is completed to know when it
     * can start reusing extents belonging to dropped tables.
     */
    jam();
    c_lcpRecord.m_state = LcpRecord::L_COMPLETING_2;
    c_lcpRecord.m_complete_outstanding++;
    EndLcpReq *req = (EndLcpReq *)signal->getDataPtr();
    req->senderData = 0; /* Ignored */
    req->senderRef = reference();
    req->backupPtr = 0; /* Ignored */
    req->backupId = c_lcpRecord.m_lcpId;
    req->proxyBlockNo = 0; /* Ignored */
    sendSignal(TSMAN_REF, GSN_END_LCPREQ, signal, EndLcpReq::SignalLength, JBB);
  }
}

void DblqhProxy::execEND_LCPCONF(Signal *signal) {
  jam();
  ndbrequire(c_lcpRecord.m_complete_outstanding);
  c_lcpRecord.m_complete_outstanding--;
  if (c_lcpRecord.m_complete_outstanding > 0) {
    jam();
    return;
  }
  sendLCP_COMPLETE_REP(signal);
}

void DblqhProxy::sendLCP_COMPLETE_REP(Signal *signal) {
  jam();
  ndbrequire(c_lcpRecord.m_state == LcpRecord::L_COMPLETING_2);

  LcpCompleteRep *conf = (LcpCompleteRep *)signal->getDataPtrSend();
  conf->nodeId = LcpFragRep::BROADCAST_REQ;
  conf->blockNo = DBLQH;
  conf->lcpId = c_lcpRecord.m_lcpId;
  sendSignal(DBDIH_REF, GSN_LCP_COMPLETE_REP, signal,
             LcpCompleteRep::SignalLength, JBB);

  c_lcpRecord.m_state = LcpRecord::L_IDLE;
}

// GSN_GCP_SAVEREQ

void DblqhProxy::execGCP_SAVEREQ(Signal *signal) {
  jam();
  const GCPSaveReq *req = (const GCPSaveReq *)signal->getDataPtr();
  Uint32 ssId = getSsId(req);
  Ss_GCP_SAVEREQ &ss = ssSeize<Ss_GCP_SAVEREQ>(ssId);
  ss.m_req = *req;
  sendREQ(signal, ss);
}

void DblqhProxy::sendGCP_SAVEREQ(Signal *signal, Uint32 ssId,
                                 SectionHandle *handle) {
  jam();
  Ss_GCP_SAVEREQ &ss = ssFind<Ss_GCP_SAVEREQ>(ssId);

  GCPSaveReq *req = (GCPSaveReq *)signal->getDataPtrSend();
  *req = ss.m_req;

  req->dihBlockRef = reference();
  req->dihPtr = ss.m_worker;
  sendSignalNoRelease(workerRef(ss.m_worker), GSN_GCP_SAVEREQ, signal,
                      GCPSaveReq::SignalLength, JBB, handle);
}

void DblqhProxy::execGCP_SAVECONF(Signal *signal) {
  jam();
  const GCPSaveConf *conf = (const GCPSaveConf *)signal->getDataPtr();
  Uint32 ssId = getSsId(conf);
  Ss_GCP_SAVEREQ &ss = ssFind<Ss_GCP_SAVEREQ>(ssId);
  recvCONF(signal, ss);
}

void DblqhProxy::execGCP_SAVEREF(Signal *signal) {
  jam();
  const GCPSaveRef *ref = (const GCPSaveRef *)signal->getDataPtr();
  Uint32 ssId = getSsId(ref);
  Ss_GCP_SAVEREQ &ss = ssFind<Ss_GCP_SAVEREQ>(ssId);

  if (ss.m_error != 0) {
    // wl4391_todo check
    jam();
    ndbrequire(ss.m_error == ref->errorCode);
  }
  recvREF(signal, ss, ref->errorCode);
}

void DblqhProxy::sendGCP_SAVECONF(Signal *signal, Uint32 ssId) {
  jam();
  Ss_GCP_SAVEREQ &ss = ssFind<Ss_GCP_SAVEREQ>(ssId);

  if (!lastReply(ss)) {
    jam();
    return;
  }

  if (ss.m_error == 0) {
    GCPSaveConf *conf = (GCPSaveConf *)signal->getDataPtrSend();
    conf->dihPtr = ss.m_req.dihPtr;
    conf->nodeId = getOwnNodeId();
    conf->gci = ss.m_req.gci;
    sendSignal(ss.m_req.dihBlockRef, GSN_GCP_SAVECONF, signal,
               GCPSaveConf::SignalLength, JBB);
  } else {
    jam();
    GCPSaveRef *ref = (GCPSaveRef *)signal->getDataPtrSend();
    ref->dihPtr = ss.m_req.dihPtr;
    ref->nodeId = getOwnNodeId();
    ref->gci = ss.m_req.gci;
    ref->errorCode = ss.m_error;
    sendSignal(ss.m_req.dihBlockRef, GSN_GCP_SAVEREF, signal,
               GCPSaveRef::SignalLength, JBB);
  }

  ssRelease<Ss_GCP_SAVEREQ>(ssId);
}

// GSN_SUB_GCP_COMPLETE_REP
void DblqhProxy::execSUB_GCP_COMPLETE_REP(Signal *signal) {
  jamEntry();
  for (Uint32 i = 0; i < c_workers; i++) {
    jam();
    sendSignal(workerRef(i), GSN_SUB_GCP_COMPLETE_REP, signal,
               signal->getLength(), JBB);
  }
}

// GSN_UNDO_LOG_LEVEL_REP
void DblqhProxy::execUNDO_LOG_LEVEL_REP(Signal *signal) {
  jamEntry();
  for (Uint32 i = 0; i < c_workers; i++) {
    jam();
    sendSignal(workerRef(i), GSN_UNDO_LOG_LEVEL_REP, signal,
               signal->getLength(), JBB);
  }
}

// GSN_HALT_COPY_FRAG_REQ
void
DblqhProxy::execHALT_COPY_FRAG_REQ(Signal *signal)
{
  jamEntry();
  for (Uint32 i = 0; i < c_workers; i++)
  {
    jam();
    sendSignal(workerRef(i), GSN_HALT_COPY_FRAG_REQ, signal,
               signal->getLength(), JBB);
  }
}

// GSN_RESUME_COPY_FRAG_REQ
void
DblqhProxy::execRESUME_COPY_FRAG_REQ(Signal *signal)
{
  jamEntry();
  for (Uint32 i = 0; i < c_workers; i++)
  {
    jam();
    sendSignal(workerRef(i), GSN_RESUME_COPY_FRAG_REQ, signal,
               signal->getLength(), JBB);
  }
}

// GSN_START_NODE_LCP_REQ
void DblqhProxy::execSTART_NODE_LCP_REQ(Signal *signal) {
  jam();
  Uint32 current_gci = signal->theData[0];
  Uint32 restorable_gci = signal->theData[1];
  ndbrequire(m_outstanding_start_node_lcp_req == 0);
  m_outstanding_start_node_lcp_req = c_workers;
  for (Uint32 i = 0; i < c_workers; i++) {
    jam();
    signal->theData[0] = current_gci;
    signal->theData[1] = restorable_gci;
    sendSignal(workerRef(i), GSN_START_NODE_LCP_REQ, signal,
               signal->getLength(), JBB);
  }
}

void DblqhProxy::execSTART_NODE_LCP_CONF(Signal *signal) {
  jamEntry();
  ndbrequire(m_outstanding_start_node_lcp_req > 0);
  m_outstanding_start_node_lcp_req--;
  if (m_outstanding_start_node_lcp_req > 0) {
    jam();
    return;
  }
  signal->theData[0] = 1;
  sendSignal(DBDIH_REF, GSN_START_NODE_LCP_CONF, signal, 1, JBB);
}

// GSN_PREP_DROP_TAB_REQ

void DblqhProxy::execPREP_DROP_TAB_REQ(Signal *signal) {
  jam();
  const PrepDropTabReq *req = (const PrepDropTabReq *)signal->getDataPtr();
  Uint32 ssId = getSsId(req);
  Ss_PREP_DROP_TAB_REQ &ss = ssSeize<Ss_PREP_DROP_TAB_REQ>(ssId);
  ss.m_req = *req;
  ndbrequire(signal->getLength() == PrepDropTabReq::SignalLength);
  sendREQ(signal, ss);
}

void DblqhProxy::sendPREP_DROP_TAB_REQ(Signal *signal, Uint32 ssId,
                                       SectionHandle *handle) {
  jam();
  Ss_PREP_DROP_TAB_REQ &ss = ssFind<Ss_PREP_DROP_TAB_REQ>(ssId);

  PrepDropTabReq *req = (PrepDropTabReq *)signal->getDataPtrSend();
  *req = ss.m_req;
  req->senderRef = reference();
  req->senderData = ssId;  // redundant since tableId is used
  sendSignalNoRelease(workerRef(ss.m_worker), GSN_PREP_DROP_TAB_REQ, signal,
                      PrepDropTabReq::SignalLength, JBB, handle);
}

void DblqhProxy::execPREP_DROP_TAB_CONF(Signal *signal) {
  jam();
  const PrepDropTabConf *conf = (const PrepDropTabConf *)signal->getDataPtr();
  Uint32 ssId = getSsId(conf);
  Ss_PREP_DROP_TAB_REQ &ss = ssFind<Ss_PREP_DROP_TAB_REQ>(ssId);
  recvCONF(signal, ss);
}

void DblqhProxy::execPREP_DROP_TAB_REF(Signal *signal) {
  jam();
  const PrepDropTabRef *ref = (const PrepDropTabRef *)signal->getDataPtr();
  Uint32 ssId = getSsId(ref);
  Ss_PREP_DROP_TAB_REQ &ss = ssFind<Ss_PREP_DROP_TAB_REQ>(ssId);
  recvREF(signal, ss, ref->errorCode);
}

void DblqhProxy::sendPREP_DROP_TAB_CONF(Signal *signal, Uint32 ssId) {
  jam();
  Ss_PREP_DROP_TAB_REQ &ss = ssFind<Ss_PREP_DROP_TAB_REQ>(ssId);
  BlockReference dictRef = ss.m_req.senderRef;

  if (!lastReply(ss)) {
    jam();
    return;
  }

  if (ss.m_error == 0) {
    jam();
    PrepDropTabConf *conf = (PrepDropTabConf *)signal->getDataPtrSend();
    conf->senderRef = reference();
    conf->senderData = ss.m_req.senderData;
    conf->tableId = ss.m_req.tableId;
    sendSignal(dictRef, GSN_PREP_DROP_TAB_CONF, signal,
               PrepDropTabConf::SignalLength, JBB);
  } else {
    jam();
    PrepDropTabRef *ref = (PrepDropTabRef *)signal->getDataPtrSend();
    ref->senderRef = reference();
    ref->senderData = ss.m_req.senderData;
    ref->tableId = ss.m_req.tableId;
    ref->errorCode = ss.m_error;
    sendSignal(dictRef, GSN_PREP_DROP_TAB_REF, signal,
               PrepDropTabRef::SignalLength, JBB);
  }

  ssRelease<Ss_PREP_DROP_TAB_REQ>(ssId);
}

// GSN_DROP_TAB_REQ

void DblqhProxy::execDROP_TAB_REQ(Signal *signal) {
  jam();
  const DropTabReq *req = (const DropTabReq *)signal->getDataPtr();
  Uint32 ssId = getSsId(req);
  Ss_DROP_TAB_REQ &ss = ssSeize<Ss_DROP_TAB_REQ>(ssId);
  ss.m_req = *req;
  ndbrequire(signal->getLength() == DropTabReq::SignalLength);
  sendREQ(signal, ss);

  Uint32 tableId = ss.m_req.tableId;
  ndbrequire(tableId < c_tableRecSize);
  c_tableRec[tableId] = 0;
}

void DblqhProxy::sendDROP_TAB_REQ(Signal *signal, Uint32 ssId,
                                  SectionHandle *handle) {
  jam();
  Ss_DROP_TAB_REQ &ss = ssFind<Ss_DROP_TAB_REQ>(ssId);

  DropTabReq *req = (DropTabReq *)signal->getDataPtrSend();
  *req = ss.m_req;
  req->senderRef = reference();
  req->senderData = ssId;  // redundant since tableId is used
  sendSignalNoRelease(workerRef(ss.m_worker), GSN_DROP_TAB_REQ, signal,
                      DropTabReq::SignalLength, JBB, handle);
}

void DblqhProxy::execDROP_TAB_CONF(Signal *signal) {
  jam();
  const DropTabConf *conf = (const DropTabConf *)signal->getDataPtr();
  Uint32 ssId = getSsId(conf);
  Ss_DROP_TAB_REQ &ss = ssFind<Ss_DROP_TAB_REQ>(ssId);
  recvCONF(signal, ss);
}

void DblqhProxy::execDROP_TAB_REF(Signal *signal) {
  jam();
  const DropTabRef *ref = (const DropTabRef *)signal->getDataPtr();
  Uint32 ssId = getSsId(ref);
  Ss_DROP_TAB_REQ &ss = ssFind<Ss_DROP_TAB_REQ>(ssId);
  recvREF(signal, ss, ref->errorCode);
}

void DblqhProxy::sendDROP_TAB_CONF(Signal *signal, Uint32 ssId) {
  jam();
  Ss_DROP_TAB_REQ &ss = ssFind<Ss_DROP_TAB_REQ>(ssId);
  BlockReference dictRef = ss.m_req.senderRef;

  if (!lastReply(ss)) {
    jam();
    return;
  }

  if (ss.m_error == 0) {
    jam();
    DropTabConf *conf = (DropTabConf *)signal->getDataPtrSend();
    conf->senderRef = reference();
    conf->senderData = ss.m_req.senderData;
    conf->tableId = ss.m_req.tableId;
    sendSignal(dictRef, GSN_DROP_TAB_CONF, signal, DropTabConf::SignalLength,
               JBB);

    // inform DBTUP proxy
    DropTabReq *req = (DropTabReq *)signal->getDataPtrSend();
    *req = ss.m_req;
    EXECUTE_DIRECT(DBTUP, GSN_DROP_TAB_REQ, signal, DropTabReq::SignalLength);
  } else {
    jam();
    DropTabRef *ref = (DropTabRef *)signal->getDataPtrSend();
    ref->senderRef = reference();
    ref->senderData = ss.m_req.senderData;
    ref->tableId = ss.m_req.tableId;
    ref->errorCode = ss.m_error;
    sendSignal(dictRef, GSN_DROP_TAB_REF, signal, DropTabConf::SignalLength,
               JBB);
  }

  ssRelease<Ss_DROP_TAB_REQ>(ssId);
}

// GSN_ALTER_TAB_REQ

void DblqhProxy::execALTER_TAB_REQ(Signal *signal) {
  if (!assembleFragments(signal)) {
    jam();
    return;
  }
  jamEntry();
  const AlterTabReq *req = (const AlterTabReq *)signal->getDataPtr();
  Uint32 ssId = getSsId(req);
  Ss_ALTER_TAB_REQ &ss = ssSeize<Ss_ALTER_TAB_REQ>(ssId);
  ss.m_req = *req;
  const Uint32 sig_len = signal->getLength();
  ndbrequire(sig_len == AlterTabReq::SignalLength ||
             sig_len == AlterTabReq::SignalLengthWithTTLUnits ||
             sig_len == AlterTabReq::SignalLengthWithRingBuffer);
  ss.m_sig_len = sig_len;

  SectionHandle handle(this, signal);
  saveSections(ss, handle);

  sendREQ(signal, ss);
}

void DblqhProxy::sendALTER_TAB_REQ(Signal *signal, Uint32 ssId,
                                   SectionHandle *handle) {
  jam();
  Ss_ALTER_TAB_REQ &ss = ssFind<Ss_ALTER_TAB_REQ>(ssId);

  AlterTabReq *req = (AlterTabReq *)signal->getDataPtrSend();
  *req = ss.m_req;
  req->senderRef = reference();
  req->senderData = ssId;
  sendSignalNoRelease(workerRef(ss.m_worker), GSN_ALTER_TAB_REQ, signal,
                      ss.m_sig_len, JBB, handle);
}

void DblqhProxy::execALTER_TAB_CONF(Signal *signal) {
  jam();
  const AlterTabConf *conf = (const AlterTabConf *)signal->getDataPtr();
  Uint32 ssId = getSsId(conf);
  Ss_ALTER_TAB_REQ &ss = ssFind<Ss_ALTER_TAB_REQ>(ssId);
  recvCONF(signal, ss);
}

void DblqhProxy::execALTER_TAB_REF(Signal *signal) {
  jam();
  const AlterTabRef *ref = (const AlterTabRef *)signal->getDataPtr();
  Uint32 ssId = getSsId(ref);
  Ss_ALTER_TAB_REQ &ss = ssFind<Ss_ALTER_TAB_REQ>(ssId);
  recvREF(signal, ss, ref->errorCode);
}

void DblqhProxy::sendALTER_TAB_CONF(Signal *signal, Uint32 ssId) {
  jam();
  Ss_ALTER_TAB_REQ &ss = ssFind<Ss_ALTER_TAB_REQ>(ssId);
  BlockReference dictRef = ss.m_req.senderRef;

  if (!lastReply(ss)) {
    jam();
    return;
  }

  if (ss.m_error == 0) {
    jam();
    AlterTabConf *conf = (AlterTabConf *)signal->getDataPtrSend();
    conf->senderRef = reference();
    conf->senderData = ss.m_req.senderData;
    sendSignal(dictRef, GSN_ALTER_TAB_CONF, signal, AlterTabConf::SignalLength,
               JBB);
  } else {
    jam();
    AlterTabRef *ref = (AlterTabRef *)signal->getDataPtrSend();
    ref->senderRef = reference();
    ref->senderData = ss.m_req.senderData;
    ref->errorCode = ss.m_error;
    sendSignal(dictRef, GSN_ALTER_TAB_REF, signal, AlterTabConf::SignalLength,
               JBB);
  }

  ssRelease<Ss_ALTER_TAB_REQ>(ssId);
}

// GSN_START_FRAGREQ

void DblqhProxy::execSTART_FRAGREQ(Signal *signal) {
  jam();
  if (!NdbTick_IsValid(c_nsl_rec_start[0])) {
    jam();
    /**
     * [NODE-START] step 8 begins at the first START_FRAGREQ. In a
     * system restart the requests come from the master's DIH, which
     * read and distributed the metadata (step 7) for this node too;
     * account for that step here on the other nodes, right before
     * their restore starts. In an initial node restart the requests
     * carry no LCP and the workers copy the fragments from the live
     * nodes; step 8 covers that copy.
     */
    c_nsl_rec_start[0] = NdbTick_getCurrentTicks();
    nsl_sr_metadata_completed(refToNode(signal->getSendersBlockRef()));
    nsl_node_started(NodeStartLog::NSL_RESTORE);
  }
  StartFragReq *req = (StartFragReq *)signal->getDataPtrSend();
  Uint32 instanceNo = getInstance(req->tableId, req->fragId);
  c_nsl_workers_with_frags.set(instanceNo); /* [NODE-START] step 8 */

  // wl4391_todo impl. method that fakes senders block-ref
  sendSignal(numberToRef(DBLQH, instanceNo, getOwnNodeId()), GSN_START_FRAGREQ,
             signal, signal->getLength(), JBB);
}

// GSN_START_RECREQ

void DblqhProxy::execSTART_RECREQ(Signal *signal) {
  jam();
  if (refToMain(signal->getSendersBlockRef()) == DBLQH) {
    jam();
    execSTART_RECREQ_2(signal);
    return;
  }

  StartRecReq *req = (StartRecReq *)signal->getDataPtr();
  if (signal->getNoOfSections() >= 1) {
    jam();
    Uint32 senderVersion =
        getNodeInfo(refToNode(signal->getSendersBlockRef())).m_version;
    ndbrequire(ndbd_send_node_bitmask_in_section(senderVersion));
    SegmentedSectionPtr ptr;
    SectionHandle handle(this, signal);
    ndbrequire(handle.getSection(ptr, 0));
    ndbrequire(ptr.sz <= NdbNodeBitmask::Size);
    memset(req->sr_nodes, 0, sizeof(req->sr_nodes));
    copy(req->sr_nodes, ptr);
    releaseSections(handle);
  } else {
    memset(req->sr_nodes + NdbNodeBitmask48::Size, 0, _NDB_NBM_DIFF_BYTES);
  }
  Ss_START_RECREQ &ss = ssSeize<Ss_START_RECREQ>();
  ss.m_req = *req;
  ss.restoreFragCompletedCount = 0;
  ss.undoDDCompletedCount = 0;
  ss.execREDOLogCompletedCount = 0;
  ss.phaseToSend = 0;
  /* [NODE-START] a new local recovery: the node-wide 'started' lines of
     steps 10 and 11 are open for claiming again, see
     GlobalData::theNodeStartLogStartedClaims. */
  globalData.theNodeStartLogStartedClaims.store(0, std::memory_order_release);
  if (!NdbTick_IsValid(c_nsl_rec_start[0])) {
    jam();
    /* No START_FRAGREQ arrived: this node holds no fragment (e.g. no
       node group). Step 8 still gets its start line here, so that the
       fan-in below has a boundary to complete; in a system restart the
       master's metadata step (7) is completed for this node here too,
       the START_RECREQ comes from the master's DIH. */
    c_nsl_rec_start[0] = NdbTick_getCurrentTicks();
    nsl_sr_metadata_completed(refToNode(signal->getSendersBlockRef()));
    nsl_node_started(NodeStartLog::NSL_RESTORE);
  }

  // seize records for sub-ops
  Uint32 i;
  for (i = 0; i < ss.m_req2cnt; i++) {
    jam();
    Ss_START_RECREQ_2::Req tmp;
    tmp.proxyBlockNo = ss.m_req2[i].m_blockNo;
    Uint32 ssId2 = getSsId(&tmp);
    Ss_START_RECREQ_2 &ss2 = ssSeize<Ss_START_RECREQ_2>(ssId2);
    ss.m_req2[i].m_ssId = ssId2;

    // set wait-for bitmask in SsParallel
    setMask(ss2);
  }

  ndbrequire(signal->getLength() == StartRecReq::SignalLength ||
             signal->getLength() == StartRecReq::SignalLength_v1);
  sendREQ(signal, ss);
}

void DblqhProxy::execLOCAL_RECOVERY_COMP_REP(Signal *signal) {
  jam();
  LocalRecoveryCompleteRep *rep =
      (LocalRecoveryCompleteRep *)&signal->theData[0];

  LocalRecoveryCompleteRep::PhaseIds phaseId =
      (LocalRecoveryCompleteRep::PhaseIds)rep->phaseId;

  Uint32 ssId = rep->senderData;
  Ss_START_RECREQ &ss = ssFind<Ss_START_RECREQ>(ssId);

  switch (phaseId) {
    case LocalRecoveryCompleteRep::RESTORE_FRAG_COMPLETED: {
      jam();
      ss.restoreFragCompletedCount++;
      if (ss.restoreFragCompletedCount < c_workers) {
        jam();
        return;
      }
      nsl_node_completed(NodeStartLog::NSL_RESTORE, c_nsl_rec_start[0]);
      /**
       * Step 9 starts now, not at the first LDM's restore end: LGMAN
       * receives its START_RECREQ only once every LDM has sent one
       * (the START_RECREQ_2 fan-in), so nothing runs before this. An
       * initial node restart has nothing to undo after its copy; its
       * skipped marker belongs here too, after the step 8 completion.
       */
      c_nsl_rec_start[1] = NdbTick_getCurrentTicks();
      c_nsl_undo_dd_start.store(c_nsl_rec_start[1].getUint64(),
                                std::memory_order_release);
      if (c_nsl_start_type == NodeState::ST_INITIAL_NODE_RESTART) {
        jam();
        char buf[NodeStartLog::BUF_SIZE];
        NodeStartLog::skipped(buf, sizeof(buf), NodeStartLog::NSL_UNDO_DD,
                              c_nsl_start_type);
      } else {
        nsl_node_started(NodeStartLog::NSL_UNDO_DD);
      }
      break;
    }
    case LocalRecoveryCompleteRep::UNDO_DD_COMPLETED: {
      jam();
      ss.undoDDCompletedCount++;
      if (ss.undoDDCompletedCount == 1) {
        jam();
        c_nsl_rec_start[2] = NdbTick_getCurrentTicks(); /* first LDM: redo */
      }
      if (ss.undoDDCompletedCount < c_workers) {
        jam();
        return;
      }
      nsl_node_completed(NodeStartLog::NSL_UNDO_DD, c_nsl_rec_start[1]);
      break;
    }
    case LocalRecoveryCompleteRep::EXECUTE_REDO_LOG_COMPLETED: {
      jam();
      ss.execREDOLogCompletedCount++;
      if (ss.execREDOLogCompletedCount == 1) {
        jam();
        c_nsl_rec_start[3] = NdbTick_getCurrentTicks(); /* first LDM: index */
      }
      if (ss.execREDOLogCompletedCount < c_workers) {
        jam();
        return;
      }
      nsl_node_completed(NodeStartLog::NSL_REDO_EXEC, c_nsl_rec_start[2]);
      break;
    }
    default:
      ndbabort();
  }
  /* All LDM workers have completed this phase */
  ndbrequire(Uint32(ss.phaseToSend) == Uint32(phaseId));
  ss.phaseToSend++;
  {
    jam();
    rep->nodeId = getOwnNodeId();
    rep->phaseId = (Uint32)phaseId;
    sendSignal(ss.m_req.senderRef, GSN_LOCAL_RECOVERY_COMP_REP, signal,
               LocalRecoveryCompleteRep::SignalLengthMaster, JBB);
    return;
  }
}

void DblqhProxy::sendSTART_RECREQ(Signal *signal, Uint32 ssId,
                                  SectionHandle *handle) {
  jam();
  Ss_START_RECREQ &ss = ssFind<Ss_START_RECREQ>(ssId);

  StartRecReq *req = (StartRecReq *)signal->getDataPtrSend();
  *req = ss.m_req;

  req->senderRef = reference();
  req->senderData = ssId;
  LinearSectionPtr lsptr[3];
  lsptr[0].p = req->sr_nodes;
  lsptr[0].sz = NdbNodeBitmask::getPackedLengthInWords(req->sr_nodes);
  ndbrequire(import(handle->m_ptr[0], lsptr[0].p, lsptr[0].sz));
  handle->m_cnt = 1;
  sendSignalNoRelease(workerRef(ss.m_worker), GSN_START_RECREQ, signal,
                      StartRecReq::SignalLength, JBB, handle);
}

void DblqhProxy::execSTART_RECCONF(Signal *signal) {
  jam();
  const StartRecConf *conf = (const StartRecConf *)signal->getDataPtr();

  if (refToMain(signal->getSendersBlockRef()) != DBLQH) {
    jam();
    execSTART_RECCONF_2(signal);
    return;
  }

  Uint32 ssId = conf->senderData;
  Ss_START_RECREQ &ss = ssFind<Ss_START_RECREQ>(ssId);
  recvCONF(signal, ss);
}

void DblqhProxy::sendSTART_RECCONF(Signal *signal, Uint32 ssId) {
  jam();
  Ss_START_RECREQ &ss = ssFind<Ss_START_RECREQ>(ssId);

  if (!lastReply(ss)) {
    jam();
    return;
  }

  if (ss.m_error == 0) {
    jam();
    nsl_node_completed(NodeStartLog::NSL_INDEX_REBUILD, c_nsl_rec_start[3]);
    for (Uint32 i = 0; i < 4; i++) NdbTick_Invalidate(&c_nsl_rec_start[i]);

    /**
     * There should be no disk-ops in flight here...check it
     */
    signal->theData[0] = DumpStateOrd::LgmanCheckCallbacksClear;
    sendSignal(LGMAN_REF, GSN_DUMP_STATE_ORD, signal, 1, JBB);

    ndbrequire(ss.phaseToSend ==
               Uint32(LocalRecoveryCompleteRep::LOCAL_RECOVERY_COMPLETED));
    StartRecConf *conf = (StartRecConf *)signal->getDataPtrSend();
    conf->startingNodeId = getOwnNodeId();
    conf->senderData = ss.m_req.senderData;
    sendSignal(ss.m_req.senderRef, GSN_START_RECCONF, signal,
               StartRecConf::SignalLength, JBB);
  } else {
    ndbabort();
  }

  {
    Uint32 i;
    for (i = 0; i < ss.m_req2cnt; i++) {
      jam();
      Uint32 ssId2 = ss.m_req2[i].m_ssId;
      ssRelease<Ss_START_RECREQ_2>(ssId2);
    }
  }
  ssRelease<Ss_START_RECREQ>(ssId);
}

// GSN_START_RECREQ_2 [ sub-op, fictional gsn ]

void DblqhProxy::execSTART_RECREQ_2(Signal *signal) {
  jam();
  ndbrequire(signal->getLength() == Ss_START_RECREQ_2::Req::SignalLength);

  const Ss_START_RECREQ_2::Req *req =
      (const Ss_START_RECREQ_2::Req *)signal->getDataPtr();
  Uint32 ssId = getSsId(req);
  Ss_START_RECREQ_2 &ss = ssFind<Ss_START_RECREQ_2>(ssId);

  // reversed roles
  recvCONF(signal, ss);
}

void DblqhProxy::sendSTART_RECREQ_2(Signal *signal, Uint32 ssId) {
  jam();
  Ss_START_RECREQ_2 &ss = ssFind<Ss_START_RECREQ_2>(ssId);

  const Ss_START_RECREQ_2::Req *req =
      (const Ss_START_RECREQ_2::Req *)signal->getDataPtr();

  if (firstReply(ss)) {
    jam();
    ss.m_req = *req;
  } else {
    jam();
    /*
     * Fragments can be started from different lcpId's.  LGMAN must run
     * UNDO until lowest lcpId.  Each DBLQH instance computes the lowest
     * lcpId in START_FRAGREQ.  In MT case the proxy further computes
     * the lowest of the lcpId's from worker instances.
     */
    if (req->lcpId < ss.m_req.lcpId) {
      jam();
      ss.m_req.lcpId = req->lcpId;
    }
    ndbrequire(ss.m_req.proxyBlockNo == req->proxyBlockNo);
  }

  if (!lastReply(ss)) {
    jam();
    return;
  }

  {
    Ss_START_RECREQ_2::Req *req =
        (Ss_START_RECREQ_2::Req *)signal->getDataPtrSend();
    *req = ss.m_req;
    BlockReference ref = numberToRef(req->proxyBlockNo, getOwnNodeId());
    sendSignal(ref, GSN_START_RECREQ, signal,
               Ss_START_RECREQ_2::Req::SignalLength, JBB);
  }
}

void DblqhProxy::execSTART_RECCONF_2(Signal *signal) {
  jam();
  ndbrequire(signal->getLength() == Ss_START_RECREQ_2::Conf::SignalLength);

  const Ss_START_RECREQ_2::Conf *conf =
      (const Ss_START_RECREQ_2::Conf *)signal->getDataPtr();
  Uint32 ssId = getSsId(conf);
  Ss_START_RECREQ_2 &ss = ssFind<Ss_START_RECREQ_2>(ssId);
  ss.m_conf = *conf;

  // reversed roles
  sendREQ(signal, ss);
}

void DblqhProxy::sendSTART_RECCONF_2(Signal *signal, Uint32 ssId,
                                     SectionHandle *handle) {
  jam();
  Ss_START_RECREQ_2 &ss = ssFind<Ss_START_RECREQ_2>(ssId);

  Ss_START_RECREQ_2::Conf *conf =
      (Ss_START_RECREQ_2::Conf *)signal->getDataPtrSend();
  *conf = ss.m_conf;
  sendSignalNoRelease(workerRef(ss.m_worker), GSN_START_RECCONF, signal,
                      Ss_START_RECREQ_2::Conf::SignalLength, JBB, handle);
}

// GSN_LQH_TRANSREQ

void DblqhProxy::execLQH_TRANSREQ(Signal *signal) {
  jamEntry();

  if (!checkNodeFailSequence(signal)) {
    jam();
    return;
  }
  const LqhTransReq *req = (const LqhTransReq *)signal->getDataPtr();
  Ss_LQH_TRANSREQ &ss = ssSeize<Ss_LQH_TRANSREQ>();
  ss.m_maxInstanceId = 0;
  ss.m_req = *req;
  if (signal->getLength() < LqhTransReq::SignalLength) {
    /**
     * TC that performs take over doesn't support taking over one
     * TC instance at a time
     */
    jam();
    ss.m_req.instanceId = RNIL;
  }
  ndbrequire(signal->getLength() <= LqhTransReq::SignalLength);
  sendREQ(signal, ss);

  /**
   * See if this is a "resend" (i.e multi TC failure)
   *   and if so, mark "old" record as invalid
   */
  Uint32 nodeId = ss.m_req.failedNodeId;
  for (Uint32 i = 0; i < NDB_ARRAY_SIZE(c_ss_LQH_TRANSREQ.m_pool); i++) {
    if (c_ss_LQH_TRANSREQ.m_pool[i].m_ssId != 0 &&
        c_ss_LQH_TRANSREQ.m_pool[i].m_ssId != ss.m_ssId &&
        c_ss_LQH_TRANSREQ.m_pool[i].m_req.failedNodeId == nodeId) {
      jam();
      c_ss_LQH_TRANSREQ.m_pool[i].m_valid = false;
    }
  }
}

void DblqhProxy::sendLQH_TRANSREQ(Signal *signal, Uint32 ssId,
                                  SectionHandle *handle) {
  jam();
  Ss_LQH_TRANSREQ &ss = ssFind<Ss_LQH_TRANSREQ>(ssId);

  LqhTransReq *req = (LqhTransReq *)signal->getDataPtrSend();
  *req = ss.m_req;

  req->senderData = ssId;
  req->senderRef = reference();
  sendSignalNoRelease(workerRef(ss.m_worker), GSN_LQH_TRANSREQ, signal,
                      LqhTransReq::SignalLength, JBB, handle);
}

void DblqhProxy::execLQH_TRANSCONF(Signal *signal) {
  jam();
  const LqhTransConf* rec_conf = (const LqhTransConf*)signal->getDataPtr();
  Uint32 ssId = rec_conf->tcRef;
  Ss_LQH_TRANSREQ& ss = ssFind<Ss_LQH_TRANSREQ>(ssId);
  ss.m_conf = *rec_conf;

  BlockReference ref = signal->getSendersBlockRef();
  ndbrequire(refToMain(ref) == number());
  const Uint32 ino = refToInstance(ref);
  const Uint32 worker = workerIndex(ino);

  ndbrequire(ref == workerRef(worker));
  ndbrequire(worker < c_workers);

  if (ss.m_valid == false) {
    jam();
    /**
     * This is an in-flight signal to an old take-over "session"
     */
    if (ss.m_conf.operationStatus == LqhTransConf::LastTransConf) {
      jam();
      ssRelease<Ss_LQH_TRANSREQ>(ssId);
    }
    return;
  } else if (ss.m_conf.operationStatus == LqhTransConf::LastTransConf) {
    jam();
    /**
     * When completing(LqhTransConf::LastTransConf) a LQH_TRANSREQ
     *   also check if one can release obsoleteded records
     *
     * This could have been done on each LQH_TRANSCONF, but there is no
     *   urgency, so it's ok todo only on LastTransConf
     */
    Uint32 nodeId = ss.m_req.failedNodeId;
    for (Uint32 i = 0; i < NDB_ARRAY_SIZE(c_ss_LQH_TRANSREQ.m_pool); i++) {
      if (c_ss_LQH_TRANSREQ.m_pool[i].m_ssId != 0 &&
          c_ss_LQH_TRANSREQ.m_pool[i].m_ssId != ssId &&
          c_ss_LQH_TRANSREQ.m_pool[i].m_req.failedNodeId == nodeId &&
          c_ss_LQH_TRANSREQ.m_pool[i].m_valid == false) {
        jam();
        ssRelease<Ss_LQH_TRANSREQ>(c_ss_LQH_TRANSREQ.m_pool[i].m_ssId);
      }
    }
  }
  else
  {
    jam();
    /* Forward conf to the requesting TC, and wait for more */
    LqhTransConf* send_conf = (LqhTransConf*)signal->getDataPtrSend();
    *send_conf = ss.m_conf;
    send_conf->tcRef = ss.m_req.senderData;
    sendSignal(ss.m_req.senderRef, GSN_LQH_TRANSCONF,
               signal, LqhTransConf::SignalLength, JBB);
    // more replies from this worker expected
    return;
  }

  recvCONF(signal, ss);
}

void DblqhProxy::sendLQH_TRANSCONF(Signal *signal, Uint32 ssId) {
  jam();
  Ss_LQH_TRANSREQ &ss = ssFind<Ss_LQH_TRANSREQ>(ssId);

  ndbrequire(ss.m_conf.operationStatus == LqhTransConf::LastTransConf);
  {
    jam();

    /**
     * Maintain running max instance id, based on max seen
     * in this pass, which is only sent in LastTransConf
     * LQH_TRANSREQ from each instance.
     */
    if (ss.m_conf.maxInstanceId > ss.m_maxInstanceId) {
      ndbrequire(ss.m_conf.maxInstanceId < NDBMT_MAX_BLOCK_INSTANCES);
      ss.m_maxInstanceId = ss.m_conf.maxInstanceId;
    }
  }

  if (!lastReply(ss)) {
    jam();
    return;
  }

  if (ss.m_error == 0)
  {
    jam();
    LqhTransConf *conf = (LqhTransConf *)signal->getDataPtrSend();
    conf->tcRef = ss.m_req.senderData;
    conf->lqhNodeId = getOwnNodeId();
    conf->operationStatus = LqhTransConf::LastTransConf;
    conf->maxInstanceId = ss.m_maxInstanceId;
    sendSignal(ss.m_req.senderRef, GSN_LQH_TRANSCONF,
               signal, LqhTransConf::SignalLength, JBB);
  }
  else
  {
    ndbabort();
  }
  ssRelease<Ss_LQH_TRANSREQ>(ssId);
}

// GSN_EXEC_SR_1 [fictional gsn ]

void DblqhProxy::execEXEC_SRREQ(Signal *signal) {
  jam();
  const BlockReference senderRef = signal->getSendersBlockRef();

  if (refToInstance(senderRef) != 0) {
    jam();
    execEXEC_SR_2(signal, GSN_EXEC_SRREQ);
    return;
  }

  execEXEC_SR_1(signal, GSN_EXEC_SRREQ);
}

void DblqhProxy::execEXEC_SRCONF(Signal *signal) {
  jam();
  const BlockReference senderRef = signal->getSendersBlockRef();

  if (refToInstance(senderRef) != 0) {
    jam();
    execEXEC_SR_2(signal, GSN_EXEC_SRCONF);
    return;
  }

  execEXEC_SR_1(signal, GSN_EXEC_SRCONF);
}

void DblqhProxy::execEXEC_SR_1(Signal *signal, GlobalSignalNumber gsn) {
  jam();
  ndbrequire(signal->getLength() == Ss_EXEC_SR_1::Sig::SignalLength);

  const Ss_EXEC_SR_1::Sig *sig =
      (const Ss_EXEC_SR_1::Sig *)signal->getDataPtr();
  Uint32 ssId = getSsId(sig);
  Ss_EXEC_SR_1 &ss = ssSeize<Ss_EXEC_SR_1>(ssId);
  ss.m_gsn = gsn;
  ss.m_sig = *sig;

  DEB_EXEC_SR(("Send EXEC_SRREQ to %u workers", c_workers));
  sendREQ(signal, ss);
  ssRelease<Ss_EXEC_SR_1>(ss);
}

void DblqhProxy::sendEXEC_SR_1(Signal *signal, Uint32 ssId,
                               SectionHandle *handle) {
  jam();
  Ss_EXEC_SR_1 &ss = ssFind<Ss_EXEC_SR_1>(ssId);
  signal->theData[0] = ss.m_sig.nodeId;
  sendSignalNoRelease(workerRef(ss.m_worker), ss.m_gsn, signal, 1, JBB, handle);
}

// GSN_EXEC_SRREQ_2 [ fictional gsn ]

void DblqhProxy::execEXEC_SR_2(Signal *signal, GlobalSignalNumber gsn) {
  jam();
  ndbrequire(signal->getLength() == Ss_EXEC_SR_2::Sig::SignalLength);

  const Ss_EXEC_SR_2::Sig *sig =
      (const Ss_EXEC_SR_2::Sig *)signal->getDataPtr();
  Uint32 ssId = getSsId(sig);

  bool found = false;
  Ss_EXEC_SR_2 &ss = ssFindSeize<Ss_EXEC_SR_2>(ssId, &found);
  if (!found) {
    jam();
    setMask(ss);
  }

#ifdef DEBUG_EXEC_SR
  BlockReference ref = signal->getSendersBlockRef();
  Uint32 ino = refToInstance(ref);
  DEB_EXEC_SR(
      ("Received EXEC_SRCONF from instance: %u, found: %u", ino, found));
#endif

  ndbrequire(sig->nodeId == getOwnNodeId());
  if (ss.m_sigcount == 0) {
    jam();
    ss.m_gsn = gsn;
    ss.m_sig = *sig;
  } else {
    jam();
    ndbrequire(ss.m_gsn == gsn);
    ndbrequire(memcmp(&ss.m_sig, sig, sizeof(*sig)) == 0);
  }
  ss.m_sigcount++;

  // reversed roles
  recvCONF(signal, ss);
}

void DblqhProxy::sendEXEC_SR_2(Signal *signal, Uint32 ssId) {
  jam();
  Ss_EXEC_SR_2 &ss = ssFind<Ss_EXEC_SR_2>(ssId);

  if (!lastReply(ss)) {
    jam();
    return;
  }

  NdbNodeBitmask nodes;
  nodes.assign(NdbNodeBitmask::Size, ss.m_sig.sr_nodes);
  NodeReceiverGroup rg(DBLQH, nodes);

  signal->theData[0] = ss.m_sig.nodeId;
  sendSignal(rg, ss.m_gsn, signal, 1, JBB);

  ssRelease<Ss_EXEC_SR_2>(ssId);
}

// GSN_EXEC_FRAGREQ
void DblqhProxy::execEXEC_FRAGREQ(Signal *signal) {
  jam();
  Uint32 ref = ((ExecFragReq *)signal->getDataPtr())->dst;

  if (refToNode(ref) == getOwnNodeId()) {
    jam();
    sendSignal(ref, GSN_EXEC_FRAGREQ, signal, signal->getLength(), JBB);
  } else {
    jam();
    sendSignal(numberToRef(DBLQH, refToNode(ref)), GSN_EXEC_FRAGREQ, signal,
               signal->getLength(), JBB);
  }
}

// GSN_EXEC_FRAGCONF
void DblqhProxy::execEXEC_FRAGCONF(Signal *signal) {
  Uint32 ref = signal->theData[1];

  if (refToNode(ref) == getOwnNodeId()) {
    jam();
    sendSignal(ref, GSN_EXEC_FRAGCONF, signal, 1, JBB);
  } else {
    jam();
    sendSignal(numberToRef(DBLQH, refToNode(ref)), GSN_EXEC_FRAGCONF, signal, 2,
               JBB);
  }
}

// GSN_DROP_FRAG_REQ

void DblqhProxy::execDROP_FRAG_REQ(Signal *signal) {
  jam();
  const DropFragReq *req = (const DropFragReq *)signal->getDataPtr();
  Uint32 ssId = getSsId(req);
  Ss_DROP_FRAG_REQ &ss = ssSeize<Ss_DROP_FRAG_REQ>(ssId);
  ss.m_req = *req;
  ndbrequire(signal->getLength() == DropFragReq::SignalLength);
  sendREQ(signal, ss);
}

void DblqhProxy::sendDROP_FRAG_REQ(Signal *signal, Uint32 ssId,
                                   SectionHandle *handle) {
  jam();
  Ss_DROP_FRAG_REQ &ss = ssFind<Ss_DROP_FRAG_REQ>(ssId);

  DropFragReq *req = (DropFragReq *)signal->getDataPtrSend();
  *req = ss.m_req;
  req->senderRef = reference();
  req->senderData = ssId;
  sendSignalNoRelease(workerRef(ss.m_worker), GSN_DROP_FRAG_REQ, signal,
                      DropFragReq::SignalLength, JBB, handle);
}

void DblqhProxy::execDROP_FRAG_CONF(Signal *signal) {
  jam();
  const DropFragConf *conf = (const DropFragConf *)signal->getDataPtr();
  Uint32 ssId = getSsId(conf);
  Ss_DROP_FRAG_REQ &ss = ssFind<Ss_DROP_FRAG_REQ>(ssId);
  recvCONF(signal, ss);
}

void DblqhProxy::execDROP_FRAG_REF(Signal *signal) {
  jam();
  const DropFragRef *ref = (const DropFragRef *)signal->getDataPtr();
  Uint32 ssId = getSsId(ref);
  Ss_DROP_FRAG_REQ &ss = ssFind<Ss_DROP_FRAG_REQ>(ssId);
  recvREF(signal, ss, ref->errCode);
}

void DblqhProxy::sendDROP_FRAG_CONF(Signal *signal, Uint32 ssId) {
  jam();
  Ss_DROP_FRAG_REQ &ss = ssFind<Ss_DROP_FRAG_REQ>(ssId);
  BlockReference dictRef = ss.m_req.senderRef;

  if (!lastReply(ss)) {
    jam();
    return;
  }

  if (ss.m_error == 0) {
    jam();
    DropFragConf *conf = (DropFragConf *)signal->getDataPtrSend();
    conf->senderRef = reference();
    conf->senderData = ss.m_req.senderData;
    conf->tableId = ss.m_req.tableId;
    conf->fragId = ss.m_req.fragId;
    sendSignal(dictRef, GSN_DROP_FRAG_CONF, signal, DropFragConf::SignalLength,
               JBB);
  } else {
    jam();
    DropFragRef *ref = (DropFragRef *)signal->getDataPtrSend();
    ref->senderRef = reference();
    ref->senderData = ss.m_req.senderData;
    ref->tableId = ss.m_req.tableId;
    ref->fragId = ss.m_req.fragId;
    ref->errCode = ss.m_error;
    sendSignal(dictRef, GSN_DROP_FRAG_REF, signal, DropFragConf::SignalLength,
               JBB);
  }

  ssRelease<Ss_DROP_FRAG_REQ>(ssId);
}

// GSN_CREATE_DB_REQ

void
DblqhProxy::execCREATE_DB_REQ(Signal* signal)
{
  jam();
  const CreateDbReq* req = (const CreateDbReq*)signal->getDataPtr();
  Ss_CREATE_DB_REQ& ss = ssSeize<Ss_CREATE_DB_REQ>();
  ss.m_req = *req;
  ndbrequire(signal->getLength() == CreateDbReq::SignalLengthLQH);
  sendREQ(signal, ss);
}

void
DblqhProxy::sendCREATE_DB_REQ(Signal* signal,
                              Uint32 ssId,
                              SectionHandle* handle)
{
  jam();
  Ss_CREATE_DB_REQ& ss = ssFind<Ss_CREATE_DB_REQ>(ssId);

  CreateDbReq* req = (CreateDbReq*)signal->getDataPtrSend();
  *req = ss.m_req;
  req->senderRef = reference();
  req->senderData = ssId;
  sendSignalNoRelease(workerRef(ss.m_worker), GSN_CREATE_DB_REQ,
                      signal, CreateDbReq::SignalLengthLQH, JBB, handle);
}

void
DblqhProxy::execCREATE_DB_CONF(Signal* signal)
{
  jam();
  const CreateDbConf* conf = (const CreateDbConf*)signal->getDataPtr();
  Uint32 ssId = conf->senderData;
  Ss_CREATE_DB_REQ& ss = ssFind<Ss_CREATE_DB_REQ>(ssId);
  recvCONF(signal, ss);
}

void
DblqhProxy::execCREATE_DB_REF(Signal* signal)
{
  jam();
  const CreateDbRef* ref = (const CreateDbRef*)signal->getDataPtr();
  Uint32 ssId = ref->senderData;
  Ss_CREATE_DB_REQ& ss = ssFind<Ss_CREATE_DB_REQ>(ssId);
  recvREF(signal, ss, ref->errorCode);
}

void
DblqhProxy::sendCREATE_DB_CONF(Signal* signal, Uint32 ssId)
{
  jam();
  Ss_CREATE_DB_REQ& ss = ssFind<Ss_CREATE_DB_REQ>(ssId);
  BlockReference dictRef = ss.m_req.senderRef;

  if (!lastReply(ss))
  {
    jam();
    return;
  }

  if (ss.m_error == 0) {
    jam();
    CreateDbConf* conf = (CreateDbConf*)signal->getDataPtrSend();
    conf->senderRef = reference();
    conf->senderData = ss.m_req.senderData;
    conf->databaseId = ss.m_req.databaseId;
    sendSignal(dictRef, GSN_CREATE_DB_CONF,
               signal, CreateDbConf::SignalLength, JBB);
  } else {
    jam();
    CreateDbRef* ref = (CreateDbRef*)signal->getDataPtrSend();
    ref->senderRef = reference();
    ref->senderData = ss.m_req.senderData;
    ref->databaseId = ss.m_req.databaseId;
    ref->errorCode = ss.m_error;
    ref->errorLine = 0;
    ref->errorKey = 0;
    ref->errorStatus = 0;
    sendSignal(dictRef, GSN_CREATE_DB_REF,
               signal, CreateDbConf::SignalLength, JBB);
  }

  ssRelease<Ss_CREATE_DB_REQ>(ssId);
}

// GSN_ALTER_DB_REQ

void
DblqhProxy::execALTER_DB_REQ(Signal* signal)
{
  jam();
  const AlterDbReq* req = (const AlterDbReq*)signal->getDataPtr();
  Ss_ALTER_DB_REQ& ss = ssSeize<Ss_ALTER_DB_REQ>();
  ss.m_req = *req;
  ndbrequire(signal->getLength() == AlterDbReq::SignalLengthLQH);
  sendREQ(signal, ss);
}

void
DblqhProxy::sendALTER_DB_REQ(Signal* signal,
                             Uint32 ssId,
                             SectionHandle* handle)
{
  jam();
  Ss_ALTER_DB_REQ& ss = ssFind<Ss_ALTER_DB_REQ>(ssId);

  AlterDbReq* req = (AlterDbReq*)signal->getDataPtrSend();
  *req = ss.m_req;
  req->senderRef = reference();
  req->senderData = ssId;
  sendSignalNoRelease(workerRef(ss.m_worker), GSN_ALTER_DB_REQ,
                      signal, AlterDbReq::SignalLengthLQH, JBB, handle);
}

void
DblqhProxy::execALTER_DB_CONF(Signal* signal)
{
  jam();
  const AlterDbConf* conf = (const AlterDbConf*)signal->getDataPtr();
  Uint32 ssId = conf->senderData;
  Ss_ALTER_DB_REQ& ss = ssFind<Ss_ALTER_DB_REQ>(ssId);
  recvCONF(signal, ss);
}

void
DblqhProxy::execALTER_DB_REF(Signal* signal)
{
  jam();
  const AlterDbRef* ref = (const AlterDbRef*)signal->getDataPtr();
  Uint32 ssId = ref->senderData;
  Ss_ALTER_DB_REQ& ss = ssFind<Ss_ALTER_DB_REQ>(ssId);
  recvREF(signal, ss, ref->errorCode);
}

void
DblqhProxy::sendALTER_DB_CONF(Signal* signal, Uint32 ssId)
{
  jam();
  Ss_ALTER_DB_REQ& ss = ssFind<Ss_ALTER_DB_REQ>(ssId);
  BlockReference dictRef = ss.m_req.senderRef;

  if (!lastReply(ss))
  {
    jam();
    return;
  }

  if (ss.m_error == 0) {
    jam();
    AlterDbConf* conf = (AlterDbConf*)signal->getDataPtrSend();
    conf->senderRef = reference();
    conf->senderData = ss.m_req.senderData;
    conf->databaseId = ss.m_req.databaseId;
    sendSignal(dictRef, GSN_ALTER_DB_CONF,
               signal, AlterDbConf::SignalLength, JBB);
  } else {
    jam();
    AlterDbRef* ref = (AlterDbRef*)signal->getDataPtrSend();
    ref->senderRef = reference();
    ref->senderData = ss.m_req.senderData;
    ref->databaseId = ss.m_req.databaseId;
    ref->errorCode = ss.m_error;
    ref->errorLine = 0;
    ref->errorKey = 0;
    ref->errorStatus = 0;
    sendSignal(dictRef, GSN_ALTER_DB_REF,
               signal, AlterDbConf::SignalLength, JBB);
  }

  ssRelease<Ss_ALTER_DB_REQ>(ssId);
}

// GSN_CONNECT_TABLE_DB_REQ

void
DblqhProxy::execCONNECT_TABLE_DB_REQ(Signal* signal)
{
  jam();
  const ConnectTableDbReq* req =
    (const ConnectTableDbReq*)signal->getDataPtr();
  Ss_CONNECT_TABLE_DB_REQ& ss = ssSeize<Ss_CONNECT_TABLE_DB_REQ>();
  ss.m_req = *req;
  ndbrequire(signal->getLength() == ConnectTableDbReq::SignalLength);
  sendREQ(signal, ss);
}

void
DblqhProxy::sendCONNECT_TABLE_DB_REQ(Signal* signal,
                                     Uint32 ssId,
                                     SectionHandle* handle)
{
  jam();
  Ss_CONNECT_TABLE_DB_REQ& ss = ssFind<Ss_CONNECT_TABLE_DB_REQ>(ssId);

  ConnectTableDbReq* req = (ConnectTableDbReq*)signal->getDataPtrSend();
  *req = ss.m_req;
  req->senderRef = reference();
  req->senderData = ssId;
  sendSignalNoRelease(workerRef(ss.m_worker), GSN_CONNECT_TABLE_DB_REQ,
                      signal, ConnectTableDbReq::SignalLength, JBB, handle);
}

void
DblqhProxy::execCONNECT_TABLE_DB_CONF(Signal* signal)
{
  jam();
  const ConnectTableDbConf* conf =
    (const ConnectTableDbConf*)signal->getDataPtr();
  Uint32 ssId = conf->senderData;
  Ss_CONNECT_TABLE_DB_REQ& ss = ssFind<Ss_CONNECT_TABLE_DB_REQ>(ssId);
  recvCONF(signal, ss);
}

void
DblqhProxy::execCONNECT_TABLE_DB_REF(Signal* signal)
{
  jam();
  const ConnectTableDbRef* ref =
    (const ConnectTableDbRef*)signal->getDataPtr();
  Uint32 ssId = ref->senderData;
  Ss_CONNECT_TABLE_DB_REQ& ss = ssFind<Ss_CONNECT_TABLE_DB_REQ>(ssId);
  recvREF(signal, ss, ref->errorCode);
}

void
DblqhProxy::sendCONNECT_TABLE_DB_CONF(Signal* signal, Uint32 ssId)
{
  jam();
  Ss_CONNECT_TABLE_DB_REQ& ss = ssFind<Ss_CONNECT_TABLE_DB_REQ>(ssId);
  BlockReference dictRef = ss.m_req.senderRef;

  if (!lastReply(ss))
  {
    jam();
    return;
  }

  if (ss.m_error == 0) {
    jam();
    ConnectTableDbConf* conf = (ConnectTableDbConf*)signal->getDataPtrSend();
    conf->senderRef = reference();
    conf->senderData = ss.m_req.senderData;
    conf->requestType = ss.m_req.requestType;
    conf->databaseId = ss.m_req.databaseId;
    conf->tableId = ss.m_req.tableId;
    sendSignal(dictRef, GSN_CONNECT_TABLE_DB_CONF,
               signal, ConnectTableDbConf::SignalLength, JBB);
  } else {
    jam();
    ConnectTableDbRef* ref = (ConnectTableDbRef*)signal->getDataPtrSend();
    ref->senderRef = reference();
    ref->senderData = ss.m_req.senderData;
    ref->requestType = ss.m_req.requestType;
    ref->databaseId = ss.m_req.databaseId;
    ref->tableId = ss.m_req.tableId;
    ref->errorCode = ss.m_error;
    ref->errorLine = 0;
    ref->errorKey = 0;
    ref->errorStatus = 0;
    sendSignal(dictRef, GSN_CONNECT_TABLE_DB_REF,
               signal, ConnectTableDbConf::SignalLength, JBB);
  }
  ssRelease<Ss_CONNECT_TABLE_DB_REQ>(ssId);
}

// GSN_DISCONNECT_TABLE_DB_REQ

void
DblqhProxy::execDISCONNECT_TABLE_DB_REQ(Signal* signal)
{
  jam();
  const DisconnectTableDbReq* req =
    (const DisconnectTableDbReq*)signal->getDataPtr();
  Ss_DISCONNECT_TABLE_DB_REQ& ss = ssSeize<Ss_DISCONNECT_TABLE_DB_REQ>();
  ss.m_req = *req;
  ndbrequire(signal->getLength() == DisconnectTableDbReq::SignalLength);
  sendREQ(signal, ss);
}

void
DblqhProxy::sendDISCONNECT_TABLE_DB_REQ(Signal* signal,
                                        Uint32 ssId,
                                        SectionHandle* handle)
{
  jam();
  Ss_DISCONNECT_TABLE_DB_REQ& ss = ssFind<Ss_DISCONNECT_TABLE_DB_REQ>(ssId);

  DisconnectTableDbReq* req = (DisconnectTableDbReq*)signal->getDataPtrSend();
  *req = ss.m_req;
  req->senderRef = reference();
  req->senderData = ssId;
  sendSignalNoRelease(workerRef(ss.m_worker), GSN_DISCONNECT_TABLE_DB_REQ,
                      signal, DisconnectTableDbReq::SignalLength, JBB, handle);
}

void
DblqhProxy::execDISCONNECT_TABLE_DB_CONF(Signal* signal)
{
  jam();
  const DisconnectTableDbConf* conf =
    (const DisconnectTableDbConf*)signal->getDataPtr();
  Uint32 ssId = conf->senderData;
  Ss_DISCONNECT_TABLE_DB_REQ& ss = ssFind<Ss_DISCONNECT_TABLE_DB_REQ>(ssId);
  recvCONF(signal, ss);
}

void
DblqhProxy::execDISCONNECT_TABLE_DB_REF(Signal* signal)
{
  jam();
  const DisconnectTableDbRef* ref =
    (const DisconnectTableDbRef*)signal->getDataPtr();
  Uint32 ssId = ref->senderData;
  Ss_DISCONNECT_TABLE_DB_REQ& ss = ssFind<Ss_DISCONNECT_TABLE_DB_REQ>(ssId);
  recvREF(signal, ss, ref->errorCode);
}

void
DblqhProxy::sendDISCONNECT_TABLE_DB_CONF(Signal* signal, Uint32 ssId)
{
  jam();
  Ss_DISCONNECT_TABLE_DB_REQ& ss = ssFind<Ss_DISCONNECT_TABLE_DB_REQ>(ssId);
  BlockReference dictRef = ss.m_req.senderRef;

  if (!lastReply(ss))
  {
    jam();
    return;
  }

  if (ss.m_error == 0) {
    jam();
    DisconnectTableDbConf* conf = (DisconnectTableDbConf*)signal->getDataPtrSend();
    conf->senderRef = reference();
    conf->senderData = ss.m_req.senderData;
    conf->requestType = ss.m_req.requestType;
    conf->databaseId = ss.m_req.databaseId;
    conf->tableId = ss.m_req.tableId;
    sendSignal(dictRef, GSN_DISCONNECT_TABLE_DB_CONF,
               signal, DisconnectTableDbConf::SignalLength, JBB);
  } else {
    jam();
    DisconnectTableDbRef* ref = (DisconnectTableDbRef*)signal->getDataPtrSend();
    ref->senderRef = reference();
    ref->senderData = ss.m_req.senderData;
    ref->requestType = ss.m_req.requestType;
    ref->databaseId = ss.m_req.databaseId;
    ref->tableId = ss.m_req.tableId;
    ref->errorCode = ss.m_error;
    ref->errorLine = 0;
    ref->errorKey = 0;
    ref->errorStatus = 0;
    sendSignal(dictRef, GSN_DISCONNECT_TABLE_DB_REF,
               signal, DisconnectTableDbConf::SignalLength, JBB);
  }
  ssRelease<Ss_DISCONNECT_TABLE_DB_REQ>(ssId);
}

// GSN_DROP_DB_REQ

void
DblqhProxy::execDROP_DB_REQ(Signal* signal)
{
  jam();
  const DropDbReq* req =
    (const DropDbReq*)signal->getDataPtr();
  Ss_DROP_DB_REQ& ss = ssSeize<Ss_DROP_DB_REQ>();
  ss.m_req = *req;
  ndbrequire(signal->getLength() == DropDbReq::SignalLength);
  sendREQ(signal, ss);
}

void
DblqhProxy::sendDROP_DB_REQ(Signal* signal,
                            Uint32 ssId,
                            SectionHandle* handle)
{
  jam();
  Ss_DROP_DB_REQ& ss = ssFind<Ss_DROP_DB_REQ>(ssId);

  DropDbReq* req = (DropDbReq*)signal->getDataPtrSend();
  *req = ss.m_req;
  req->senderRef = reference();
  req->senderData = ssId;
  sendSignalNoRelease(workerRef(ss.m_worker), GSN_DROP_DB_REQ,
                      signal, DropDbReq::SignalLength, JBB, handle);
}

void
DblqhProxy::execDROP_DB_CONF(Signal* signal)
{
  jam();
  const DropDbConf* conf =
    (const DropDbConf*)signal->getDataPtr();
  Uint32 ssId = conf->senderData;
  Ss_DROP_DB_REQ& ss = ssFind<Ss_DROP_DB_REQ>(ssId);
  recvCONF(signal, ss);
}

void
DblqhProxy::execDROP_DB_REF(Signal* signal)
{
  jam();
  const DropDbRef* ref =
    (const DropDbRef*)signal->getDataPtr();
  Uint32 ssId = ref->senderData;
  Ss_DROP_DB_REQ& ss = ssFind<Ss_DROP_DB_REQ>(ssId);
  recvREF(signal, ss, ref->errorCode);
}

void
DblqhProxy::sendDROP_DB_CONF(Signal* signal, Uint32 ssId)
{
  jam();
  Ss_DROP_DB_REQ& ss = ssFind<Ss_DROP_DB_REQ>(ssId);
  BlockReference dictRef = ss.m_req.senderRef;

  if (!lastReply(ss))
  {
    jam();
    return;
  }

  if (ss.m_error == 0) {
    jam();
    DropDbConf* conf = (DropDbConf*)signal->getDataPtrSend();
    conf->senderRef = reference();
    conf->senderData = ss.m_req.senderData;
    conf->databaseId = ss.m_req.databaseId;
    sendSignal(dictRef, GSN_DROP_DB_CONF,
               signal, DropDbConf::SignalLength, JBB);
  } else {
    jam();
    DropDbRef* ref = (DropDbRef*)signal->getDataPtrSend();
    ref->senderRef = reference();
    ref->senderData = ss.m_req.senderData;
    ref->databaseId = ss.m_req.databaseId;
    ref->errorCode = ss.m_error;
    ref->errorLine = 0;
    ref->errorKey = 0;
    ref->errorStatus = 0;
    sendSignal(dictRef, GSN_DROP_DB_REF,
               signal, DropDbConf::SignalLength, JBB);
  }
  ssRelease<Ss_DROP_DB_REQ>(ssId);
}

void
DblqhProxy::execQUOTA_OVERLOAD_REP(Signal *signal)
{
  /* Distribute signal to all DBLQH instances */
  for (Uint32 i = 0; i < globalData.ndbMtLqhWorkers; i++)
  {
    BlockReference ref = numberToRef(DBLQH, i + 1, getOwnNodeId());
    sendSignal(ref, GSN_QUOTA_OVERLOAD_REP, signal,
               QuotaOverloadRep::SignalLength, JBB);
  }
}
// ---- JOIN_AGG_SETUP_REQ ----

void
DblqhProxy::sendJoinAggSetupRef(Signal *signal,
                                 Uint32 senderRef,
                                 Uint32 senderData,
                                 Uint32 requestId,
                                 Uint32 errorCode,
                                 Uint32 errorLine,
                                 Uint32 aggStateKey,
                                 Uint32 cteIndex) {
  jam();
  // Clean up partially allocated state
  if (aggStateKey != RNIL) {
    JoinAggregationState *state = getJoinAggState(aggStateKey);
    if (state != nullptr) {
      /* Null every freed field: the released slot keeps its contents
       * (the pool does not clear it), so nothing may point at freed
       * memory if a stale key ever reaches it again. */
      if (state->m_all_programs_buf != nullptr) {
        lc_ndbd_pool_free(state->m_all_programs_buf);
        state->m_all_programs_buf = nullptr;
      }
      if (state->m_column_meta_buf != nullptr) {
        lc_ndbd_pool_free(state->m_column_meta_buf);
        state->m_column_meta_buf = nullptr;
      }
      if (state->m_leaf_programs != nullptr) {
        /* RONDB-1056 Phase 6-4: release each leaf's reuse-cache handle
         * before freeing the descriptor array. An unpinned entry at
         * refcount 0 is destroyed (blob back to the code-memory
         * manager); a pinned one stays cached. Release of nullptr is a
         * no-op, so uncompiled leaves are fine. */
        for (Uint32 i = 0; i < state->m_num_leaves; i++) {
          dbtup_jit_release_agg(state->m_leaf_programs[i].m_jit_cache_handle);
          state->m_leaf_programs[i].m_jit_cache_handle = nullptr;
        }
        lc_ndbd_pool_free(state->m_leaf_programs);
        state->m_leaf_programs = nullptr;
      }
      if (state->m_receiverIds != nullptr) {
        lc_ndbd_pool_free(state->m_receiverIds);
        state->m_receiverIds = nullptr;
      }
      if (state->m_agg_interpreter != nullptr) {
        state->m_agg_interpreter->freeAllChunks();
        state->m_agg_interpreter->~JoinAggInterpreter();
        lc_ndbd_pool_free(state->m_agg_interpreter);
        state->m_agg_interpreter = nullptr;
      }
      if (state->m_per_thread_interpreters != nullptr) {
        for (Uint32 i = 0; i < state->m_num_threads; i++) {
          if (state->m_per_thread_interpreters[i] != nullptr) {
            state->m_per_thread_interpreters[i]->freeAllChunks();
            state->m_per_thread_interpreters[i]->~JoinAggInterpreter();
            lc_ndbd_pool_free(state->m_per_thread_interpreters[i]);
          }
        }
        lc_ndbd_pool_free(state->m_per_thread_interpreters);
        state->m_per_thread_interpreters = nullptr;
      }
      // Free any redistribution queue pages
      {
        auto *page = state->m_redist_page_head;
        while (page != nullptr) {
          auto *next = page->next;
          lc_ndbd_pool_free(page);
#if defined(VM_TRACE) || defined(ERROR_INSERT)
          JoinAggregationState::s_redist_pages.fetch_sub(1,
                                                       std::memory_order_relaxed);
#endif
          page = next;
        }
        state->m_redist_page_head = nullptr;
      }
      if (state->m_redist_batch_page != nullptr) {
        lc_ndbd_pool_free(state->m_redist_batch_page);
        state->m_redist_batch_page = nullptr;
      }
      releaseJoinAggState(aggStateKey);
    }
  }
  JoinAggSetupRef *ref =
    (JoinAggSetupRef *)signal->getDataPtrSend();
  ref->senderRef = reference();
  ref->senderData = senderData;
  ref->requestId = requestId;
  ref->errorCode = errorCode;
  ref->errorLine = errorLine;
  /* RONDB-1120 P2c: echo the REQ's cteIndex so DBTC accounts the REF
   * against the right counter (a CTE REF previously decremented the
   * MAIN counter). */
  ref->cteIndex = cteIndex;
  sendSignal(senderRef, GSN_JOIN_AGG_SETUP_REF,
             signal, JoinAggSetupRef::SignalLength, JBB);
}

void
DblqhProxy::execJOIN_AGG_SETUP_REQ(Signal *signal) {
  jamEntry();
  const JoinAggSetupReq *req =
    (const JoinAggSetupReq *)signal->getDataPtr();

  const Uint32 senderRef = req->senderRef;
  const Uint32 senderData = req->senderData;
  const Uint32 requestId = req->requestId;
  const Uint32 cteIndex = req->cteIndex;
  /* RONDB-1120 P2c hardening: the identity keys on the sequence
   * queryTag, never on the recyclable senderData (scanPtr.i).
   * Defensive fallback for a short signal from an out-of-tree
   * sender. */
  const Uint32 queryTag =
      (signal->getLength() >= JoinAggSetupReq::SignalLength_v1)
          ? req->queryTag : senderData;

  CRASH_INSERTION(5121);  // Crash node on SETUP_REQ for join agg NF testing

#ifdef ERROR_INSERT
  if (ERROR_INSERTED(5151)) {
    jam();
    /* RONDB-1120 P2c: hold ONE SETUP_REQ back 20 ms.  With the gate
     * flipped, consumers (LQHKEYREQ / SCAN_FRAGREQ feeds) race ahead
     * and PARK on the identity placeholder; the delayed processing
     * then flushes them on their original query threads, and DBTC's
     * H2 deferral holds any COMPLETE boundary reached meanwhile.
     * Clear-on-first so the re-arrival processes normally. */
    CLEAR_ERROR_INSERT_VALUE;
    SectionHandle handle(this, signal);
    sendSignalWithDelay(reference(), GSN_JOIN_AGG_SETUP_REQ, signal, 20,
                        signal->getLength(), &handle);
    return;
  }
  if (ERROR_INSERTED(5138)) {
    /* Test hook: hold SETUP_REQs back, 20 ms at a time, until the insert
     * is cleared, while the LDM / query instances hold the placeholder
     * sweepers (joinAggParkSweep), so consumers stay parked until the
     * test releases the SETUP and the flush replays them (PK-1, PK-4).
     * For guaranteed replay, switch extra to 0xFFFE before clearing:
     * SETUP runs while the sweepers remain held.
     * The extra value selects the SETUPs held: 0 = every one, 0xFFFF =
     * the main aggregation only, 0xFFFE = none (sweeper hold only, for
     * a test that parks signals by hand), otherwise cteIndex + 1. */
    const Uint32 sel = ERROR_INSERT_EXTRA;
    const bool hold = (sel == 0) ||
                      (sel == 0xFFFF && cteIndex == RNIL) ||
                      (sel < 0xFFFE && cteIndex != RNIL &&
                       sel == cteIndex + 1);
    if (hold) {
      jam();
      SectionHandle handle(this, signal);
      sendSignalWithDelay(reference(), GSN_JOIN_AGG_SETUP_REQ, signal, 20,
                          signal->getLength(), &handle);
      return;
    }
  }
  if (ERROR_INSERTED(5148)) {
    jam();
    /* Test hook (PK-4): the 5138 hold of every SETUP and sweeper, with
     * the extra value capping the park pool instead (one insert per
     * block instance, so the two cannot be armed together). */
    SectionHandle handle(this, signal);
    sendSignalWithDelay(reference(), GSN_JOIN_AGG_SETUP_REQ, signal, 20,
                        signal->getLength(), &handle);
    return;
  }
  if (ERROR_INSERTED(5145) &&
      getNodeInfo(refToNode(senderRef)).m_connected) {
    jam();
    /* Test hook (NF-11, NF-12): hold every SETUP_REQ, 20 ms at a time,
     * while its coordinator is alive, so consumers park on the
     * placeholder; the LDM/query instances hold their park sweepers
     * until NODE_FAILREP clears their local insert. Once the coordinator
     * disconnects, the held CTE SETUP reaches the owner-list
     * validation below, which rejects it before allocating any state. */
    SectionHandle handle(this, signal);
    sendSignalWithDelay(reference(), GSN_JOIN_AGG_SETUP_REQ, signal, 20,
                        signal->getLength(), &handle);
    return;
  }
  if ((ERROR_INSERTED(5150) || ERROR_INSERTED(5161)) &&
      getNodeInfo(refToNode(senderRef)).m_connected &&
      (joinAggIdentityParkedClasses(req->transid, queryTag, cteIndex) &
       (1u << (ERROR_INSERTED(5161) ? JAI_PARK_CLASS_SCANFRAG
                                    : JAI_PARK_CLASS_NULLROW))) == 0) {
    jam();
    /* Test hook (PK-8, PK-8b): hold the SETUP, 20 ms at a time, until a
     * JOIN_AGG_NULL_ROW_REQ (5150) or a SCAN_FRAGREQ (5161) has parked
     * on its identity (the LDM / query instances hold the sweepers
     * meanwhile), then let it succeed: the flush detaches the parked
     * consumers and the instances hold their replay until the
     * coordinator fails.  A SETUP whose coordinator is already gone
     * proceeds to the normal rejection below. */
    SectionHandle handle(this, signal);
    sendSignalWithDelay(reference(), GSN_JOIN_AGG_SETUP_REQ, signal, 20,
                        signal->getLength(), &handle);
    return;
  }
  if (ERROR_INSERTED(5139)) {
    jam();
    /* Leave ONE identity unfilled so the sweeper rejects its consumers.
     * Still complete the SETUP round: a live node silently losing its
     * reply leaves DBTC waiting forever, including during API failure.
     * Delay the REF well past the sweeper (JOIN_AGG_PARK_SWEEP_DELAY_MS)
     * so that it runs first. */
    CLEAR_ERROR_INSERT_VALUE;
    SectionHandle handle(this, signal);
    releaseSections(handle);
    signal->theData[0] = ZCONTINUE_JOIN_AGG_SETUP_REF;
    signal->theData[1] = senderRef;
    signal->theData[2] = senderData;
    signal->theData[3] = requestId;
    signal->theData[4] = cteIndex;
    sendSignalWithDelay(reference(), GSN_CONTINUEB, signal,
                        5 * JOIN_AGG_PARK_SWEEP_DELAY_MS, 5);
    return;
  }
#endif

#ifdef ERROR_INSERT
  if (ERROR_INSERTED(5125)) {
    jam();
    CLEAR_ERROR_INSERT_VALUE;
    SectionHandle handle(this, signal);
    releaseSections(handle);
    sendJoinAggSetupRef(signal, senderRef, senderData, requestId,
                        DbspjErr::OutOfQueryMemory, __LINE__, RNIL, cteIndex);
    return;
  }
#endif

  AGGT(("AGGT(%u) PROXY SETUP recv cteIndex=%u",
        instance(), req->cteIndex));

  /* RONDB-1120: the CTE owner list is DBTC's SETUP target set
   * (req->setupNodes, DBTC's snapshot of connected data nodes),
   * the same set DBSPJ reads per CTE from the aggKeys section, so every
   * node maps owner = hash % count over one list.  Check it before any
   * state is seized: a listed node this node cannot reach would leave
   * its redistribute / FINAL_REP traffic undeliverable, so answer with
   * the node-failure code and let the API retry instead of building a
   * state that can only stall. */
  const bool cteModeReq =
      (req->concurrencyStrategy & JoinAggSetupReq::CTE_MODE_FLAG) != 0;
  const bool haveSetupNodes =
      signal->getLength() >= JoinAggSetupReq::SignalLength;
  NdbNodeBitmask setupNodes;
  if (haveSetupNodes) {
    jam();
    setupNodes.assign(NdbNodeBitmask::Size, req->setupNodes);
    if (cteModeReq) {
      jam();
      if (unlikely(setupNodes.isclear())) {
        jam();
        SectionHandle handle(this, signal);
        releaseSections(handle);
        sendJoinAggSetupRef(signal, senderRef, senderData, requestId,
                            DbspjErr::InvalidRequest, __LINE__, RNIL,
                            cteIndex);
        return;
      }
      for (Uint32 nodeId = setupNodes.find_first();
           nodeId != NdbNodeBitmask::NotFound;
           nodeId = setupNodes.find_next(nodeId + 1)) {
        if (unlikely(nodeId >= MAX_NDB_NODES ||
                     !getNodeInfo(nodeId).m_connected ||
                     getNodeInfo(nodeId).m_type != NodeInfo::DB)) {
          jam();
          jamLine(nodeId);
          SectionHandle handle(this, signal);
          releaseSections(handle);
          sendJoinAggSetupRef(signal, senderRef, senderData, requestId,
                              ZNODEFAIL_BEFORE_COMMIT, __LINE__, RNIL,
                              cteIndex);
          if (!getNodeInfo(refToNode(senderRef)).m_connected) {
            /* NF-12 evidence: the late SETUP was rejected before state
             * allocation. Parked-request cleanup is checked separately
             * by the leak dumps after the insert is cleared. */
            infoEvent("[JOIN_AGG_SETUP_REJECTED node=%u failed=%u]",
                      getOwnNodeId(), refToNode(senderRef));
          }
          return;
        }
      }
    }
  }
  // Seize a JoinAggregationState record from the static pool
  Uint32 key = seizeJoinAggState();
  if (key == RNIL) {
    jam();
    /* RONDB-1124: all JoinAggStatePoolSize states are in use by the
     * queries that run now, so this is 1250 (out of join aggregation
     * state records, temporary), not 20008: a client gives an out of
     * query memory error one retry only and tells the user that the
     * query needs too much memory, while this one succeeds once other
     * queries have ended. */
    SectionHandle handle(this, signal);
    releaseSections(handle);
    sendJoinAggSetupRef(signal, senderRef, senderData, requestId,
                        ZJOIN_AGG_STATE_ALLOC_FAILED, __LINE__, RNIL,
                        cteIndex);
    return;
  }

  JoinAggregationState *state = getJoinAggState(key);
  ndbrequire(state != nullptr);

  // Initialize all fields (ArrayPool::seize doesn't call constructor).
  // Every field in JoinAggregationState must be set here to avoid
  // stale values from a previous pool occupant.
  state->m_outstanding_ops.store(0);
  state->m_failed_ops.store(0);
  state->m_agg_curr_batch_size_rows = 0;
  state->m_agg_curr_batch_size_bytes = 0;
  state->m_rows_sent = 0;
  state->m_max_batch_rows = 0;
  state->m_state.store(JoinAggregationState::IDLE);
  state->m_error_code = 0;
  state->m_release_started = false;
  state->m_agg_interpreter = nullptr;
  state->m_per_thread_interpreters = nullptr;
  state->m_num_leaves = 0;
  state->m_leaf_programs = nullptr;
  state->m_total_agg_results = 0;
  state->m_all_programs_buf = nullptr;
  state->m_column_meta_buf = nullptr;
  state->m_column_meta_len = 0;
  state->m_outer_join_agg_scan = false;
  state->m_apiRef = 0;
  state->m_memory_budget_pages = 0;
  state->m_creation_time = 0;
  state->m_last_activity_time = 0;
  state->m_redist_page_head = nullptr;
  state->m_redist_batch_page = nullptr;
#if defined(VM_TRACE) || defined(ERROR_INSERT)
  // ArrayPool::seize does not run the constructor, including on reuse.
  state->m_redist_test_hold = false;
  state->m_redist_test_cookie = 0;
#endif

  // Populate immutable identification fields
  state->m_transid[0] = req->transid[0];
  state->m_transid[1] = req->transid[1];
  state->m_senderData = senderData;
  state->m_queryTag = queryTag;
  state->m_requestId = requestId;
  state->m_senderRef = senderRef;

  // Result routing
  state->m_resultRef = req->resultRef;
  state->m_resultData = req->resultData;
  state->m_routeRef = req->routeRef;

  // Concurrency strategy (CTE_MODE_FLAG / CTE_SINGLE_ROW_FLAG in the
  // upper bits)
  const Uint32 strategy = req->concurrencyStrategy;
  state->m_cte_mode =
      (strategy & JoinAggSetupReq::CTE_MODE_FLAG) != 0;
  state->m_cte_single_row =
      (strategy & JoinAggSetupReq::CTE_SINGLE_ROW_FLAG) != 0;
  state->m_cte_limit =
      (strategy & JoinAggSetupReq::CTE_LIMIT_FLAG) != 0;
  state->m_cte_single_group =
      (strategy & JoinAggSetupReq::CTE_SINGLE_GROUP_FLAG) != 0;
  state->m_cte_index = req->cteIndex;
  if ((strategy & ~(JoinAggSetupReq::CTE_MODE_FLAG |
                    JoinAggSetupReq::CTE_SINGLE_ROW_FLAG |
                    JoinAggSetupReq::CTE_LIMIT_FLAG |
                    JoinAggSetupReq::CTE_SINGLE_GROUP_FLAG)) ==
      JoinAggSetupReq::STRATEGY_MUTEX_FREE) {
    state->m_strategy = JoinAggregationState::MUTEX_FREE;
  } else {
    state->m_strategy = JoinAggregationState::MUTEX_BASED;
  }
  state->m_num_threads = globalData.ndbMtQueryWorkers;

  /* Phase L (E.1): pin all subsequent COMPLETE work for this
   * aggregation (and, for CTE mode, REDISTRIBUTE / FINAL_REP too) to
   * a single LDM worker on this node.  Senders address the owner
   * with numberToRef(DBLQH, m_owner_instance, ownNode) so concurrent
   * multi-LDM access of the aggregation state is impossible by
   * construction.  Applied to both main-SELECT and CTE aggregation
   * — same routing rule, single source of truth.  Echoed in
   * JOIN_AGG_SETUP_CONF so DBTC routes without duplicating
   * worker-count math.  Use LDM worker count (not query worker
   * count) since the owner is a DBLQH instance.
   * See cte_filter_phase_l.md. */
  {
    Uint32 workers = globalData.ndbMtLqhWorkers;
    if (workers == 0) workers = 1;
    state->m_owner_instance = (key % workers) + 1;
  }

  // CTE mode: initialize CTE-specific fields and build node list.
  // Non-CTE queries never touch these fields so they can be skipped.
  if (state->m_cte_mode) {
    jam();
    memset(state->m_cte_remote_ownerInstances, 0,
           sizeof(state->m_cte_remote_ownerInstances));
    state->m_cte_waiting_conf = false;
    state->m_cte_redist_batch_bytes = 0;
    state->m_cte_redist_bucket = 0;
    /* ArrayPool::seize skips the constructor: a stale true here would
     * suppress the COMPLETE_REF in abortCteRedistribution and trip the
     * ndbrequire in checkCteReady for the next occupant of this slot. */
    state->m_cte_complete_reply_sent = false;
    state->m_cte_export_scalar = false;
    state->m_cte_complete_senderRef = 0;
    state->m_cte_complete_senderData = 0;
    state->m_cte_complete_requestId = 0;
    state->m_cte_complete_transid[0] = 0;
    state->m_cte_complete_transid[1] = 0;
    state->m_cte_complete_hb_scanFragPtrI = RNIL;
    state->m_cte_complete_last_hb_time = NDB_TICKS();
    state->m_cteScan_transId[0] = 0;
    state->m_cteScan_transId[1] = 0;
    state->m_cteScan_groupsSent = 0;
    state->m_cteScan_iterBucket = 0;
    state->m_cteScan_iterRaw = nullptr;
    state->m_redist_page_ptr = nullptr;
    state->m_redist_page_remaining = 0;
    state->m_redist_queue_head = nullptr;
    state->m_redist_queue_tail = nullptr;
    state->m_redist_queue_count = 0;
    state->m_cte_num_nodes = 0;
    state->m_cte_redistribution_done = false;
    state->m_cte_scalar_shipped = false;
    if (haveSetupNodes) {
      jam();
      /* DBTC's set, checked above, in ascending node order: the order
       * every DBLQH and every DBSPJ worker use for owner = hash % count. */
      for (Uint32 i = setupNodes.find_first();
           i != NdbNodeBitmask::NotFound;
           i = setupNodes.find_next(i + 1)) {
        jamDebug();
        jamDataDebug(i);
        ndbrequire(state->m_cte_num_nodes <
                   NDB_ARRAY_SIZE(state->m_cte_node_list));
        state->m_cte_node_list[state->m_cte_num_nodes] = i;
        state->m_cte_num_nodes++;
      }
    } else {
      jam();
      /* Legacy-length request (block unit tests driving DBLQH directly,
       * no DBTC to decide the set): this node's connected data nodes. */
      for (Uint32 i = 1; i < MAX_NDB_NODES; i++) {
        jamDebug();
        jamDataDebug(i);
        if (getNodeInfo(i).m_connected &&
            getNodeInfo(i).m_type == NodeInfo::DB) {
          jamDebug();
          jamDataDebug(i);
          state->m_cte_node_list[state->m_cte_num_nodes] = i;
          state->m_cte_num_nodes++;
        }
      }
    }
    state->m_cte_node_fail_count =
        JoinAggregationState::s_node_fail_count.load();
    state->m_cte_nodes_finalized.clear();
    memset(state->m_cte_redist_sent, 0, sizeof(state->m_cte_redist_sent));
    memset(state->m_cte_redist_applied, 0, sizeof(state->m_cte_redist_applied));
    memset(state->m_cte_redist_expected, 0, sizeof(state->m_cte_redist_expected));
  }

  // Expected operations
  state->m_total_ops_expected = req->expectedOpCount;

  // Copy aggregation program(s) (section 0) and receiver IDs (section 1).
  //
  // Section 0 multi-leaf format:
  //   Word 0: numLeaves
  //   For each leaf: [progLen, program words...]
  //
  // A single allocation (m_all_programs_buf) holds the entire section.
  // Each LeafProgram::m_agg_program points into this buffer.
  // The LeafProgram array itself is a second allocation.
  //
  state->m_num_leaves = 0;
  state->m_leaf_programs = nullptr;
  state->m_total_agg_results = 0;
  state->m_all_programs_buf = nullptr;
  state->m_column_meta_buf = nullptr;
  state->m_column_meta_len = 0;
  state->m_receiverIds = nullptr;
  state->m_numReceiverIds = 0;
  {
    const Uint32 noOfSections = signal->getNoOfSections();
    if (unlikely(noOfSections != 2 && noOfSections != 3)) {
      jam();
      SectionHandle handle(this, signal);
      releaseSections(handle);
      sendJoinAggSetupRef(signal, senderRef, senderData, requestId,
                          DbspjErr::InvalidRequest, __LINE__, key, cteIndex);
      return;
    }
    SectionHandle handle(this, signal);

    // Copy entire section 0 into a single buffer, followed by room for
    // the instruction-start bitmap of each leaf (checkProgram below):
    // insnStartWords of each leaf length, at most one word per leaf
    // more than insnStartWords of their sum.
    SegmentedSectionPtr ptr;
    ndbrequire(handle.getSection(ptr,
                                 JoinAggSetupReq::AggProgramSectionNum));
    Uint32 totalWords = ptr.sz;
    const Uint32 insnStartsWords =
        AggInterpreterBase::insnStartWords(totalWords) +
        NDB_SPJ_MAX_TREE_NODES;
    Uint32 *allProgsBuf =
      (Uint32 *)lc_ndbd_pool_malloc(
          (totalWords + insnStartsWords) * sizeof(Uint32),
          RG_QUERY_MEMORY, getThreadId(), false);
    if (unlikely(allProgsBuf == nullptr)) {
      jam();
      releaseSections(handle);
      sendJoinAggSetupRef(signal, senderRef, senderData, requestId,
                          DbspjErr::OutOfQueryMemory, __LINE__, key, cteIndex);
      return;
    }
    copy(allProgsBuf, ptr);
    state->m_all_programs_buf = allProgsBuf;

    // Section 0 format:
    //   New: Word 0 = (0x0722 << 16) | numLeaves, then per leaf [progLen, prog...]
    //   Old: Flat single program starting with (0x0721 << 16) | progLen
    Uint32 pos = 0;
    /* An empty section is an unrecognized format: the words after it
     * are the bitmap room, never copied into. */
    Uint32 word0 = (totalWords > 0) ? allProgsBuf[0] : 0;
    Uint32 numLeaves;
    if ((word0 >> 16) == 0x0722) {
      jam();
      // New section header format
      numLeaves = word0 & 0xFFFF;
      if (unlikely(numLeaves == 0 || numLeaves > NDB_SPJ_MAX_TREE_NODES)) {
        jam();
        lc_ndbd_pool_free(allProgsBuf);
        state->m_all_programs_buf = nullptr;
        releaseSections(handle);
        sendJoinAggSetupRef(signal, senderRef, senderData, requestId,
                            DbspjErr::InvalidRequest, __LINE__, key, cteIndex);
        return;
      }
      pos = 1;
    } else if ((word0 >> 16) == 0x0721) {
      jam();
      // Old flat format — entire section is one program, no wrapper
      numLeaves = 1;
    } else {
      jam();
      // Unrecognized format
      lc_ndbd_pool_free(allProgsBuf);
      state->m_all_programs_buf = nullptr;
      releaseSections(handle);
      sendJoinAggSetupRef(signal, senderRef, senderData, requestId,
                          DbspjErr::InvalidRequest, __LINE__, key, cteIndex);
      return;
    }

    // Allocate LeafProgram descriptor array, cleared: a REF from inside
    // the fill loop below releases every leaf's JIT handle
    // (sendJoinAggSetupRef), including the leaves not filled yet.
    state->m_leaf_programs =
      (LeafProgram *)lc_ndbd_pool_malloc(numLeaves * sizeof(LeafProgram),
                                          RG_QUERY_MEMORY, getThreadId(),
                                          true);
    if (unlikely(state->m_leaf_programs == nullptr)) {
      jam();
      lc_ndbd_pool_free(allProgsBuf);
      state->m_all_programs_buf = nullptr;
      releaseSections(handle);
      sendJoinAggSetupRef(signal, senderRef, senderData, requestId,
                          DbspjErr::OutOfQueryMemory, __LINE__, key, cteIndex);
      return;
    }
    state->m_num_leaves = numLeaves;
    DEB_STAR_AGG(("STAR_AGG SETUP: key=%u numLeaves=%u totalWords=%u",
                  key, numLeaves, totalWords));

    // Fill each LeafProgram — pointers into allProgsBuf, no extra copies
    Uint32 accOffset = 0;
    Uint32 *insnStarts = allProgsBuf + totalWords;
    for (Uint32 i = 0; i < numLeaves; i++) {
      Uint32 progLen;
      Uint32 *progStart;
      if (pos == 0 && numLeaves == 1) {
        /* Old flat format. The program's OWN header word 0 is
         * (0x0721 << 16) | progLen — use THAT length, not the
         * section size: a CTE consumer feed's section carries
         * trailing data after the program, and the interpreter
         * (which re-reads the header / ends every row via the
         * embedded STOP-or-skip) never touches it, but the JIT
         * bridge walks [start_pos, m_agg_program_len) at compile
         * time — with the section size it marched past the program
         * into the trailing words (out-of-bounds reads, then a
         * garbage-guided MALFORMED reject at positions like 65546).
         * ronsql_jit slice 2 item 8. */
        progLen = word0 & 0xFFFF;
        if (unlikely(progLen < 8 || progLen > totalWords)) {
          jam();
          lc_ndbd_pool_free(allProgsBuf);
          state->m_all_programs_buf = nullptr;
          releaseSections(handle);
          sendJoinAggSetupRef(signal, senderRef, senderData, requestId,
                              DbspjErr::InvalidRequest, __LINE__, key,
                              cteIndex);
          return;
        }
        progStart = allProgsBuf;
        pos = totalWords;
      } else {
        /* A section that ends before this leaf's length word gives
         * length 0, rejected below. */
        progLen = (pos < totalWords) ? allProgsBuf[pos] : 0;
        pos++;
        /* New format: per-leaf lengths are explicit — bound them to
         * the section so a malformed frame can never walk out of the
         * copied buffer (same hardening rationale as above). */
        if (unlikely(progLen < 8 || progLen > totalWords - pos)) {
          jam();
          lc_ndbd_pool_free(allProgsBuf);
          state->m_all_programs_buf = nullptr;
          releaseSections(handle);
          sendJoinAggSetupRef(signal, senderRef, senderData, requestId,
                              DbspjErr::InvalidRequest, __LINE__, key,
                              cteIndex);
          return;
        }
        progStart = &allProgsBuf[pos];
        pos += progLen;
        /* item 9 post-mortem: do NOT override progLen with the
         * program header's word-0 length here. For filter-carrying
         * leaves the FRAME length is the execution length (base
         * program + appended cross-table filter); truncating to the
         * header length cut the filter off the interpreter path
         * (rows aggregated unfiltered — the M11 wrong-result). The
         * r4/d28 census family this override chased was actually the
         * WRITE_INTERPRETER_OUTPUT STOP_PROGRAM sentinel, fixed in
         * the bridge (BR_CASE_JUMP_STOP). */
      }

      /* The program comes from the API.  Check every leaf here, once:
       * below, every leaf is optimized and compiled, and the per-row
       * leaf switch runs leaves 1..N without the interpreter's Init,
       * which only sees leaf 0.  kOpAvg needs slots after the
       * program's own (JoinAggInterpreter::Init), which a multi-leaf
       * layout does not have (setTotalAggResults). */
      {
        bool usesAvg = false;
        const char *reason = AggInterpreterBase::checkProgram(
            progStart, progLen, insnStarts, &usesAvg);
        if (reason == nullptr && usesAvg && numLeaves > 1) {
          reason = "AVG in a multi-leaf program";
        }
        if (unlikely(reason != nullptr)) {
          jam();
          g_eventLogger->warning(
              "DblqhProxy: JOIN_AGG_SETUP_REQ leaf %u of %u rejected: %s",
              i, numLeaves, reason);
          lc_ndbd_pool_free(allProgsBuf);
          state->m_all_programs_buf = nullptr;
          releaseSections(handle);
          sendJoinAggSetupRef(signal, senderRef, senderData, requestId,
                              DbspjErr::InvalidRequest, __LINE__, key,
                              cteIndex);
          return;
        }
      }

      // Read n_agg_results and n_gb_cols from program header word 1
      Uint32 headerWord1 = progStart[1];
      Uint32 leafNAggResults = headerWord1 & 0xFFFF;
      Uint32 leafNGBCols = (headerWord1 >> 16) & 0xFFFF;

      state->m_leaf_programs[i].m_agg_program = progStart;
      state->m_leaf_programs[i].m_agg_program_len = progLen;
      state->m_leaf_programs[i].m_acc_offset = accOffset;
      state->m_leaf_programs[i].m_n_agg_results = leafNAggResults;
      state->m_leaf_programs[i].m_agg_prog_start_pos = 8 + leafNGBCols;
      state->m_leaf_programs[i].m_insn_starts = insnStarts;
      insnStarts += AggInterpreterBase::insnStartWords(progLen);
      /* JIT result fields default to nullptr; the actual
       * compile attempt happens further down, after
       * OptimizeProgramBuffer has type-specialised the bytecode. */
      state->m_leaf_programs[i].m_jit_cache_handle = nullptr;
      state->m_leaf_programs[i].m_jit_entry = nullptr;
      DEB_STAR_AGG(("STAR_AGG SETUP: leaf[%u] progLen=%u n_gb=%u "
                    "n_agg=%u acc_off=%u prog_start=%u",
                    i, progLen, leafNGBCols, leafNAggResults,
                    accOffset, 8 + leafNGBCols));
      accOffset += leafNAggResults;
    }
    /* Each leaf has at most MAX_AGG_N_RESULTS slots (checkProgram); the
     * combined row, from which every leaf takes its slots at its
     * offset, must have no more either (setTotalAggResults, the
     * interpreters' slot buffers). */
    if (unlikely(accOffset > MAX_AGG_N_RESULTS)) {
      jam();
      g_eventLogger->warning(
          "DblqhProxy: JOIN_AGG_SETUP_REQ rejected: %u leaves with %u "
          "aggregate results in all", numLeaves, accOffset);
      lc_ndbd_pool_free(allProgsBuf);
      state->m_all_programs_buf = nullptr;
      releaseSections(handle);
      sendJoinAggSetupRef(signal, senderRef, senderData, requestId,
                          DbspjErr::InvalidRequest, __LINE__, key, cteIndex);
      return;
    }
    state->m_total_agg_results = accOffset;

    // Copy receiver IDs (section 1 — unchanged)
    SegmentedSectionPtr rcvPtr;
    ndbrequire(handle.getSection(rcvPtr,
                                 JoinAggSetupReq::ReceiverIdsSectionNum));
    Uint32 numIds = rcvPtr.sz;
    Uint32 *idsBuf =
      (Uint32 *)lc_ndbd_pool_malloc(numIds * sizeof(Uint32),
                                     RG_QUERY_MEMORY, getThreadId(), false);
    if (unlikely(idsBuf == nullptr)) {
      jam();
      releaseSections(handle);
      sendJoinAggSetupRef(signal, senderRef, senderData, requestId,
                          DbspjErr::OutOfQueryMemory, __LINE__, key, cteIndex);
      return;
    }
    copy(idsBuf, rcvPtr);
    state->m_receiverIds = idsBuf;
    state->m_numReceiverIds = numIds;

    if (noOfSections == 3) {
      jam();
      SegmentedSectionPtr metaPtr;
      ndbrequire(handle.getSection(
          metaPtr, JoinAggSetupReq::ColumnMetaSectionNum));
      const Uint32 metaWords = metaPtr.sz;
      if (unlikely(metaWords < 3)) {
        jam();
        releaseSections(handle);
        sendJoinAggSetupRef(signal, senderRef, senderData, requestId,
                            DbspjErr::InvalidRequest, __LINE__, key, cteIndex);
        return;
      }

      Uint32 *metaBuf =
          (Uint32 *)lc_ndbd_pool_malloc(metaWords * sizeof(Uint32),
                                        RG_QUERY_MEMORY, getThreadId(), false);
      if (unlikely(metaBuf == nullptr)) {
        jam();
        releaseSections(handle);
        sendJoinAggSetupRef(signal, senderRef, senderData, requestId,
                            DbspjErr::OutOfQueryMemory, __LINE__, key, cteIndex);
        return;
      }
      copy(metaBuf, metaPtr);

      const Uint32 entryCount = metaBuf[2];
      if (unlikely(entryCount == 0 ||
                   entryCount > (metaWords - 3) / JOIN_AGG_META_ENTRY_WORDS)) {
        jam();
        lc_ndbd_pool_free(metaBuf);
        releaseSections(handle);
        sendJoinAggSetupRef(signal, senderRef, senderData, requestId,
                            DbspjErr::InvalidRequest, __LINE__, key, cteIndex);
        return;
      }
      const Uint32 expectedWords =
          3 + (entryCount * JOIN_AGG_META_ENTRY_WORDS);
      if (unlikely(metaBuf[0] != JOIN_AGG_META_MARKER ||
                   metaBuf[1] != JOIN_AGG_META_VERSION ||
                   expectedWords != metaWords)) {
        jam();
        lc_ndbd_pool_free(metaBuf);
        releaseSections(handle);
        sendJoinAggSetupRef(signal, senderRef, senderData, requestId,
                            DbspjErr::InvalidRequest, __LINE__, key, cteIndex);
        return;
      }

      state->m_column_meta_buf = metaBuf;
      state->m_column_meta_len = metaWords;
    }

    releaseSections(handle);
  }

  // Determine memory budget from global query memory availability.
  Resource_limit rl;
  m_ctx.m_mm.get_resource_limit_nolock(RG_QUERY_MEMORY, rl);
  Uint32 available_pages = (rl.m_max > rl.m_curr)
                             ? (rl.m_max - rl.m_curr) : 0;
  Uint32 free_shared = m_ctx.m_mm.get_free_shared_nolock();
  if (available_pages > free_shared) {
    available_pages = free_shared;
  }
  // Initial budget: 1% of available pages, min 4 pages.
  // Grows incrementally via bookMoreMemory() when more is needed.
  Uint32 budget_pages = available_pages / 100;
  if (budget_pages < 4) {
    budget_pages = 4;
  }
  state->m_memory_budget_pages = budget_pages;

  // Optimize all leaf programs in-place: replace generic opcodes (kOpSum,
  // kOpPlus, etc.) with type-specific variants (kOpSumBigint, kOpSumDouble,
  // etc.).  Done once here in JoinAggregationState before interpreter
  // creation so all interpreters (MUTEX_BASED shared or MUTEX_FREE
  // per-thread) and all leaf program switches see optimized programs.
  for (Uint32 i = 0; i < state->m_num_leaves; i++) {
    jam();
    LeafProgram &lp = state->m_leaf_programs[i];
    jamDataDebug(lp.m_agg_program_len);
    jamDataDebug(lp.m_agg_prog_start_pos);
    PushdownInterpreter::OptimizeProgramBuffer(
        lp.m_agg_program, lp.m_agg_program_len, lp.m_agg_prog_start_pos);
  }

  /* Phase 4 RONDB-1056: JIT compile attempt.
   *
   * Run for single-leaf programs only: only m_leaf_programs[0] is
   * ever compiled (multi-leaf/star is Phase 6-3, which must also make
   * the per-row leaf switch in processRecWithLinkedAttrs select the
   * current leaf's entry — the interpreter holds a single
   * m_jit_entry). A failed attempt (bridge or admission reject)
   * leaves m_jit_entry == nullptr so the JoinAggInterpreter runs the
   * interpreter loop on every row. The decision is per-program at
   * setup; no per-row re-evaluation downstream.
   *
   * Bytecode handed to the bridge starts at lp.m_agg_program +
   * lp.m_agg_prog_start_pos (header words 0..7+n_gb_cols precede
   * the actual aggregation instructions). */
#ifdef ERROR_INSERT
  /* 5127/5120, NOT the DBTUP-side 4xxx inserts: Cmvmi::execTAMPER_ORD
   * routes `all error N` by number range (4000-4999 -> DBTUP,
   * 5000-5999 -> DBLQH), so a 4xxx insert can never arm this block's
   * ERROR_INSERTED. The proxy's compile-time diagnostics:
   *   5127 = dump program + translation at JOIN_AGG_SETUP compile
   *          (DEBUG_JIT builds only)
   *   5120 = compile failure is fatal (abort with the reject reason).
   *          ronsql_jit slice 3 lifted this out of DEBUG_JIT: the
   *          suite-wide strict arming (paired with DBTUP's 4064)
   *          must work on every ERROR_INSERT build. */
  const bool fatal_compile_failure = ERROR_INSERTED(5120);
#else
  const bool fatal_compile_failure = false;
#endif
#ifdef DEBUG_JIT
#ifdef ERROR_INSERT
  const bool dump_jit_program = ERROR_INSERTED(5127);
#else
  const bool dump_jit_program = false;
#endif
  const bool log_jit_decision = dump_jit_program || fatal_compile_failure;
#endif
  if (dbtup_jit_enabled()) {
    jam();
    /* First JIT activity on this node may be a join-agg compile — make
     * sure the JIT-CRASH signal interposer is installed (idempotent). */
    dbtup_jit_install_crash_handler();
    /* Phase 6-3: EVERY leaf compiles independently — the per-row leaf
     * switch in processRecWithLinkedAttrs installs the current leaf's
     * entry and accumulator count, so a leaf that fails admission
     * leaves only ITS OWN entry null (that leaf's rows run the
     * interpreter; the others stay native). Under ERROR_INSERT 5120
     * any leaf's bridge/compile reject is fatal — the old "skip
     * multi-leaf entirely" arm is gone. */
    for (Uint32 jit_leaf = 0; jit_leaf < state->m_num_leaves; jit_leaf++) {
      LeafProgram &lp = state->m_leaf_programs[jit_leaf];
      Uint32 bc_off = lp.m_agg_prog_start_pos;
      if (bc_off < lp.m_agg_program_len) {
        Uint32 bc_words = lp.m_agg_program_len - bc_off;
  #ifdef DEBUG_JIT
        if (dump_jit_program) {
          g_eventLogger->info("[RONDB-1056] ERROR_INSERT 5127: "
                              "dumping JIT setup for key=%u leaf=%u",
                              key, jit_leaf);
          ndb_jit_bridge_dump_input(lp.m_agg_program, bc_off,
                                    lp.m_agg_program + bc_off, bc_words,
                                    ndb_jit_event_logger, nullptr);
        }
  #endif
        /* ronsql_jit item 15: kOpAvg's hidden COUNT slot is placed at
         * n_visible_results + ordinal — the LeafProgram's header count
         * (Init later grows the interpreter's own count). Single-leaf
         * only: in multi-leaf mode the hidden slots sit beyond the
         * COMBINED total, past the leaf's slice. */
        const Uint32 n_vis = (state->m_num_leaves == 1)
                                 ? lp.m_n_agg_results
                                 : NDB_JIT_NO_AVG_SLOTS;
        Program p;
        JitBridgeError berr;
        /*
         * Two-stage compiler pipeline:
         *
         * 1. ndb_jit_bridge_translate() understands NDB aggregation bytecode
         *    (kOp* word encoding, embedded normal-interpreter blocks, NDB-side
         *    admission/reject reasons) and lowers it into the normalized
         *    internal Program/Op[] form used by the JIT engine.
         *
         * 2. jit1_compile() is deliberately NDB-agnostic. It validates the
         *    normalized Program, copies machine-code stencils, patches operand
         *    holes, seals executable memory, and returns a callable entry point.
         *
         * The stencils copied by jit1_compile() are generated offline:
         *
         *   a. stencils_src.c is compiled to ordinary object code using the
         *      pinned upstream clang version.
         *   b. extract_stencils reads that object file, extracts each op_*
         *      function's machine-code bytes and patch holes, and writes the
         *      checked-in stencils_x86_64.h / stencils_arm64.h headers.
         *   c. Normal ndbd builds include those generated headers. At setup
         *      time jit1_compile() uses copy-and-patch on the checked-in byte
         *      arrays; it does not invoke clang or the extractor.
         *
         * Phase 6-4: on a cache MISS both stages run inside the agg
         * reuse cache's compile callback (dbtup_jit_compile_agg below);
         * on a HIT neither runs. The translate right here is the
         * DIAGNOSTIC pass: it keeps the bridge-reject fallback site
         * ("join-agg bridge"), the 5127 dump and the 5120 fatal detail
         * exactly as before — a bridge-rejected program never reaches
         * the cache (negative results are not cached), and for accepted
         * programs this linear pass costs microseconds per setup.
         */
        JitBridgeReason brc =
            ndb_jit_bridge_translate_ex(lp.m_agg_program + bc_off,
                                         bc_words, n_vis, &p, &berr);
        if (brc == JIT_BRIDGE_OK) {
  #ifdef DEBUG_JIT
          if (dump_jit_program) {
            ndb_jit_bridge_dump_program(&p, ndb_jit_event_logger, nullptr);
          }
  #endif
          /* Phase 6-4: acquire from the node-global agg reuse cache,
           * keyed on the exact bytecode words. Hit → shared blob
           * (refcount bump, counts programs_reused). Miss → the cache
           * callback translates + compiles (counts programs_compiled +
           * compile_ns_total). Released per leaf at JOIN_AGG teardown
           * via dbtup_jit_release_agg; a PINNED entry — the program
           * carried AGG_PROG_FLAG_REUSABLE (RonSQL / prepared
           * statements, prog[3] bit 0) — survives release at refcount
           * 0, so the next execution of the identical program (e.g. a
           * re-sent CTE stage) hits instead of recompiling. */
          const bool jit_pinned =
              (lp.m_agg_program[3] & AGG_PROG_FLAG_REUSABLE) != 0;
          void *cache_handle = nullptr;
          void *entry = dbtup_jit_compile_agg(lp.m_agg_program + bc_off,
                                              bc_words, &cache_handle,
                                              jit_pinned, n_vis);
          if (entry != nullptr) {
            lp.m_jit_cache_handle = cache_handle;
            lp.m_jit_entry = reinterpret_cast<JitEntry>(entry);
            DEB_JIT_IF(log_jit_decision,
                       ("[RONDB-1056] JIT ready key=%u "
                        "leaf %u (%u bytecode words, cached%s)",
                        key, jit_leaf, bc_words,
                        jit_pinned ? ", pinned" : ""));
          } else {
            /* Admission reject or code-memory OOM inside the cache's
             * compile callback, which already counted the fallback
             * (site "aggregation compile"). jit1_last_admit_error() is
             * fresh: the callback ran on THIS thread and its translate
             * succeeded (ours just did), so the failure was
             * jit1_compile's. On a pure OOM the admit error may carry
             * an earlier reject — test-only diagnostics, acceptable. */
            const Jit1AdmitError *aerr = jit1_last_admit_error();
            DEB_JIT_IF(log_jit_decision,
                       ("[RONDB-1056] JIT admission rejected key=%u "
                        "leaf=%u reason=%d pc=%u target=%u kind=%u (%s) - "
                        "interpreter fallback",
                        key, jit_leaf, (int)aerr->reason,
                        (unsigned)aerr->offending_pc,
                        (unsigned)aerr->offending_target,
                        (unsigned)aerr->offending_kind,
                        ndb_jit_bridge_jit_op_name(aerr->offending_kind)));
            if (fatal_compile_failure) {
              g_eventLogger->error(
                  "ERROR_INSERT 5120: JIT admission rejected key=%u "
                  "leaf=%u reason=%d pc=%u target=%u kind=%u (%s). Aborting.",
                  key, jit_leaf, (int)aerr->reason,
                  (unsigned)aerr->offending_pc,
                  (unsigned)aerr->offending_target,
                  (unsigned)aerr->offending_kind,
                  ndb_jit_bridge_jit_op_name(aerr->offending_kind));
              abort();
            }
          }
        } else {
          dbtup_jit_note_fallback("join-agg bridge", (int)brc,
                                  berr.offending_op, berr.offending_word,
                                  lp.m_agg_program + bc_off, bc_words);
          Uint32 ow = (berr.offending_word < bc_words)
                         ? (lp.m_agg_program + bc_off)[berr.offending_word]
                         : 0u;
          DEB_JIT_IF(log_jit_decision,
                     ("[RONDB-1056] JIT bridge rejected key=%u "
                      "leaf=%u reason=%d (%s) word=%u op=%u (%s) value=0x%08x "
                      "- interpreter fallback",
                      key, jit_leaf, (int)brc,
                      ndb_jit_bridge_reason_name(brc),
                      (unsigned)berr.offending_word,
                      (unsigned)berr.offending_op,
                      ndb_jit_bridge_agg_op_name(berr.offending_op),
                      ow));
          if (fatal_compile_failure) {
  #ifdef DEBUG_JIT
            if (!dump_jit_program) {
              ndb_jit_bridge_dump_input(lp.m_agg_program, bc_off,
                                        lp.m_agg_program + bc_off, bc_words,
                                        ndb_jit_event_logger, nullptr);
            }
  #endif
            g_eventLogger->error(
                "ERROR_INSERT 5120: JIT bridge rejected key=%u "
                "leaf=%u reason=%d (%s) word=%u op=%u (%s) value=0x%08x. "
                "Aborting.",
                key, jit_leaf, (int)brc, ndb_jit_bridge_reason_name(brc),
                (unsigned)berr.offending_word,
                (unsigned)berr.offending_op,
                ndb_jit_bridge_agg_op_name(berr.offending_op),
                ow);
            abort();
          }
        }
      } else if (lp.m_n_agg_results == 0) {
        /* A single-row CTE projection program (NdbAggregator::
         * SetSingleRowMode, cte_single_row_kernel_plan.md) declares its
         * outputs as GROUP BY columns and has zero aggregate slots, so
         * no instructions follow the header: there is nothing to
         * compile and the interpreter runs none per row.  That is not
         * a compile failure, so 5120 does not apply. */
        jam();
        DEB_JIT_IF(log_jit_decision,
                   ("[RONDB-1056] JIT not needed key=%u leaf %u "
                    "(no aggregate slots, no bytecode)",
                    key, jit_leaf));
      } else if (fatal_compile_failure) {
        g_eventLogger->error(
            "ERROR_INSERT 5120: JIT setup found no aggregation bytecode "
            "for key=%u leaf=%u (start=%u len=%u). Aborting.",
            key, jit_leaf, (unsigned)bc_off, (unsigned)lp.m_agg_program_len);
        abort();
      }
    }
  }

  // Allocate JoinAggInterpreter(s) based on strategy.
  // Init with leaf 0's program; for multi-leaf, override accumulator count.
  const LeafProgram &leaf0 = state->m_leaf_programs[0];
  if (state->m_strategy == JoinAggregationState::MUTEX_BASED) {
    jam();
    void *page = lc_ndbd_pool_malloc(sizeof(JoinAggInterpreter),
                                     RG_QUERY_MEMORY, getThreadId(), false);
    if (unlikely(page == nullptr)) {
      jam();
      sendJoinAggSetupRef(signal, senderRef, senderData, requestId,
                          DbspjErr::OutOfQueryMemory, __LINE__, key, cteIndex);
      return;
    }
    JoinAggInterpreter *interp =
      new (page) JoinAggInterpreter(leaf0.m_agg_program_len,
                                    req->tableId,
                                    0,
                                    getThreadId());
    state->m_agg_interpreter = interp;
    if (unlikely(!interp->Init(leaf0.m_agg_program))) {
      jam();
      /* Without its buffer block the interpreter would fail every row
       * with 1869: out of query memory (temporary) unless the block was
       * allocated or the program itself was rejected. */
      sendJoinAggSetupRef(signal, senderRef, senderData, requestId,
                          (interp->has_buf_block() ||
                           interp->program_rejected())
                              ? DbspjErr::InvalidRequest
                              : DbspjErr::OutOfQueryMemory,
                          __LINE__, key, cteIndex);
      return;
    }
    if (state->m_num_leaves > 1) {
      interp->setTotalAggResults(state->m_total_agg_results);
      interp->cacheMultiLeafAggOps(state->m_leaf_programs,
                                    state->m_num_leaves);
    }
    interp->setUseMutex(true);
    interp->setCteMode(state->m_cte_mode);
    if (state->m_column_meta_buf != nullptr) {
      Int32 ret = interp->initGBTypesFromMetadata(state->m_column_meta_buf,
                                                  state->m_column_meta_len,
                                                  jamBuffer());
      if (unlikely(ret != 0)) {
        jam();
        sendJoinAggSetupRef(signal, senderRef, senderData, requestId,
                            ret == ZJOIN_AGG_ALLOC_MEM_FAILED
                                ? DbspjErr::OutOfQueryMemory
                                : DbspjErr::InvalidRequest,
                            __LINE__, key, cteIndex);
        return;
      }
    }
    interp->initChunkAllocator(getThreadId(), budget_pages, available_pages);
    /* Phase 4: pass the cached JIT entry to the interpreter so
     * ProcessRec can dispatch via the JIT path. nullptr is the
     * normal interpreter-only case. */
    interp->setJitEntry(leaf0.m_jit_entry);
    state->m_agg_interpreter = interp;
  } else {
    jam();
    Uint32 num_threads = state->m_num_threads;
    JoinAggInterpreter **arr = (JoinAggInterpreter **)lc_ndbd_pool_malloc(
        num_threads * sizeof(JoinAggInterpreter *),
        RG_QUERY_MEMORY, getThreadId(), false);
    if (unlikely(arr == nullptr)) {
      jam();
      sendJoinAggSetupRef(signal, senderRef, senderData, requestId,
                          DbspjErr::OutOfQueryMemory, __LINE__, key, cteIndex);
      return;
    }
    for (Uint32 i = 0; i < num_threads; i++) {
      arr[i] = nullptr;
    }
    state->m_per_thread_interpreters = arr;
    Uint32 per_thread_budget = budget_pages / num_threads;
    if (per_thread_budget < 4) {
      per_thread_budget = 4;
    }
    for (Uint32 i = 0; i < num_threads; i++) {
      void *page = lc_ndbd_pool_malloc(sizeof(JoinAggInterpreter),
                                       RG_QUERY_MEMORY, getThreadId(), false);
      if (unlikely(page == nullptr)) {
        jam();
        sendJoinAggSetupRef(signal, senderRef, senderData, requestId,
                            DbspjErr::OutOfQueryMemory, __LINE__, key, cteIndex);
        return;
      }
      JoinAggInterpreter *interp =
        new (page) JoinAggInterpreter(leaf0.m_agg_program_len,
                                      req->tableId,
                                      0,
                                      getThreadId());
      arr[i] = interp;
      if (unlikely(!interp->Init(leaf0.m_agg_program))) {
        jam();
        sendJoinAggSetupRef(signal, senderRef, senderData, requestId,
                            (interp->has_buf_block() ||
                             interp->program_rejected())
                                ? DbspjErr::InvalidRequest
                                : DbspjErr::OutOfQueryMemory,
                            __LINE__, key, cteIndex);
        return;
      }
      if (state->m_num_leaves > 1) {
        interp->setTotalAggResults(state->m_total_agg_results);
        interp->cacheMultiLeafAggOps(state->m_leaf_programs,
                                      state->m_num_leaves);
      }
      interp->setCteMode(state->m_cte_mode);
      if (state->m_column_meta_buf != nullptr) {
        Int32 ret = interp->initGBTypesFromMetadata(state->m_column_meta_buf,
                                                    state->m_column_meta_len,
                                                    jamBuffer());
        if (unlikely(ret != 0)) {
          jam();
          sendJoinAggSetupRef(signal, senderRef, senderData, requestId,
                              ret == ZJOIN_AGG_ALLOC_MEM_FAILED
                                  ? DbspjErr::OutOfQueryMemory
                                  : DbspjErr::InvalidRequest,
                              __LINE__, key, cteIndex);
          return;
        }
      }
      interp->initChunkAllocator(getThreadId(), per_thread_budget,
                                   available_pages);
      /* Phase 4: pass the cached JIT entry. All MUTEX_FREE
       * interpreters share leaf0's compiled blob (or fall back
       * uniformly when m_jit_entry is nullptr). */
      interp->setJitEntry(leaf0.m_jit_entry);
      arr[i] = interp;
    }
  }

  state->m_state.store(JoinAggregationState::SETUP_COMPLETE);

  if (ERROR_INSERTED(5126) || ERROR_INSERTED(5170)) {
    jam();
    // Force eviction by limiting each interpreter to 3 groups max
    // (5170 also routes the evicted groups through DBTC,
    // Dblqh::joinAggResultRoute).
    // When a 4th distinct group arrives, processRecWithLinkedAttrs()
    // returns AGG_EVICT_NEEDED, triggering the eviction path in
    // handleJoinAggRow().
    if (state->m_strategy == JoinAggregationState::MUTEX_BASED) {
      state->m_agg_interpreter->setMaxGroups(3);
    } else {
      for (Uint32 i = 0; i < state->m_num_threads; i++) {
        state->m_per_thread_interpreters[i]->setMaxGroups(3);
      }
    }
  }

  AGGT(("AGGT(%u) PROXY SETUP done key=%u cte=%u",
        instance(), key, (Uint32)state->m_cte_mode));
  /* RONDB-1120 P0 (joinagg_setup_overlap_plan.md): register the
   * identity -> aggStateKey mapping.  Placed after FULL state
   * construction and before the CONF, per plan 2.2 — under the P2
   * un-gating this ordering (plus the partition mutex inside the
   * insert) is what publishes the constructed state to consumer
   * threads.  A failed insert is a failed SETUP: from P1 on the
   * identity IS how consumers find the state, and a DUPLICATE means a
   * lookup would resolve to the wrong live state (the mis-addressing
   * bug class) — so REF now, keeping P0 -> P1 failure semantics
   * identical.  sendJoinAggSetupRef releases the partial state; its
   * safety-net identity removal is key-qualified, so the other live
   * entry survives the duplicate case. */
  Uint32 jaWaiters = RNIL;
#ifdef ERROR_INSERT
  if (ERROR_INSERTED(5149)) {
    /* Test hook (PK-5): refuse the SETUP as if the identity table were
     * full once it holds at least `extra` entries. */
    Uint32 entries = 0, placeholders = 0, parked = 0;
    joinAggIdentityStats(&entries, &placeholders, &parked);
    if (entries >= ERROR_INSERT_EXTRA) {
      jam();
      g_eventLogger->info(
          "DblqhProxy: error insert 5149 refuses SETUP at %u identity "
          "entries (cap %u)", entries, ERROR_INSERT_EXTRA);
      sendJoinAggSetupRef(signal, senderRef, senderData, requestId,
                          DbspjErr::OutOfQueryMemory, __LINE__, key,
                          cteIndex);
      return;
    }
  }
#endif
  const JoinAggIdentityInsertResult idRes = joinAggIdentityInsert(
      state->m_transid, state->m_queryTag, state->m_cte_index, key,
      &jaWaiters);
  if (unlikely(idRes != JAI_INSERT_OK)) {
    jam();
    g_eventLogger->info(
        "DblqhProxy: JoinAgg identity insert failed (%s): "
        "transid=(0x%x,0x%x) queryTag=%u cteId=%u key=%u",
        (idRes == JAI_INSERT_DUPLICATE) ? "duplicate" : "no memory",
        state->m_transid[0], state->m_transid[1], state->m_queryTag,
        state->m_cte_index, key);
    /* A duplicate identity means a second SETUP for a live state
     * (queryTag collision, a missed removal, or a sender replaying a
     * request): refuse it in every build, the REF is the safe answer
     * and the first state stays intact (PK-7).  Memory exhaustion is a
     * legal resource failure. */
    sendJoinAggSetupRef(signal, senderRef, senderData, requestId,
                        (idRes == JAI_INSERT_DUPLICATE)
                            ? DbspjErr::InvalidRequest
                            : DbspjErr::OutOfQueryMemory,
                        __LINE__, key, cteIndex);
    return;
  }

  if (unlikely(jaWaiters != RNIL)) {
    jam();
    /* RONDB-1120 P2: consumers raced ahead of this SETUP and parked
     * on the placeholder we just filled.  Wake each one on the LDM
     * that parked it — a flush CONTINUEB carrying the park record;
     * the LDM rebuilds the ORIGINAL signal (incl. the original
     * header sender, which SCAN_FRAGCONF targets) and re-executes.
     * Read m_next BEFORE sending: once the flush is in flight the
     * LDM owns (and frees) the record. */
    Uint32 i = jaWaiters;
    while (i != RNIL) {
      JoinAggParkRec *rec = joinAggGetParkRec(i);
      const Uint32 next = rec->m_next;
      const Uint32 destRef = rec->m_destRef;
      signal->theData[0] = ZCONTINUE_JOIN_AGG_FLUSH_PARKED;
      signal->theData[1] = i;
      sendSignal(destRef, GSN_CONTINUEB, signal, 2, JBB);
      i = next;
    }
  }

  // Send CONF with the pool key
  JoinAggSetupConf *conf =
    (JoinAggSetupConf *)signal->getDataPtrSend();
  conf->senderRef = reference();
  conf->senderData = senderData;
  conf->requestId = requestId;
  conf->aggStateKey = key;
  conf->cteIndex = state->m_cte_index;
  /* Phase L (E.1): owner instance is meaningful for both main-SELECT
   * and CTE aggregation — DBTC routes every JOIN_AGG_COMPLETE_REQ
   * (and, for CTE, every cross-LDM signal) to this owner. */
  conf->ownerInstance = state->m_owner_instance;
  sendSignal(senderRef, GSN_JOIN_AGG_SETUP_CONF,
             signal, JoinAggSetupConf::SignalLength, JBB);
}

// ---- JOIN_AGG_RELEASE_REQ ----

void
DblqhProxy::execJOIN_AGG_RELEASE_REQ(Signal *signal) {
  jamEntry();
  const JoinAggReleaseReq *req =
    (const JoinAggReleaseReq *)signal->getDataPtr();

  const Uint32 senderRef = req->senderRef;
  const Uint32 senderData = req->senderData;
  const Uint32 requestId = req->requestId;
  const Uint32 aggStateKey = req->aggStateKey;
  const Uint32 noReply = req->noReply;

  CRASH_INSERTION(5123);  // Crash node on RELEASE_REQ for join agg NF testing

  if (ERROR_INSERTED(5136)) {
    jam();
    /* Test hook: queue an exact duplicate of this release behind it. The
     * duplicate must find m_release_started set, start no second teardown
     * chain, and still CONF when a reply was requested. */
    CLEAR_ERROR_INSERT_VALUE;
    sendSignal(reference(), GSN_JOIN_AGG_RELEASE_REQ, signal,
               JoinAggReleaseReq::SignalLength, JBB);
  }

  JoinAggregationState *state = getJoinAggState(aggStateKey);
  if (state != nullptr &&
      (state->m_requestId != requestId ||
       (senderRef != reference() && state->m_senderRef != senderRef) ||
       ((req->transid[0] != 0 || req->transid[1] != 0) &&
        (state->m_transid[0] != req->transid[0] ||
         state->m_transid[1] != req->transid[1])))) {
    jam();
    // The pool slot belongs to another query. Stale-SETUP reclaim has
    // no transaction id, but must still match coordinator and SETUP id.
    // Treat a mismatch as already released and acknowledge if requested.
    state = nullptr;
  }
  if (state != nullptr && state->m_release_started) {
    jam();
    // Teardown already owns this record. Still send CONF if requested,
    // but do not start another continuation chain for the same key.
    state = nullptr;
  }
  if (state != nullptr) {
    jam();
    state->m_release_started = true;
    /* The teardown below frees what the owner LDM works on, so no owner
     * work may be in progress and no peer group may still be on its way
     * to the state:
     *  - DBTC sends RELEASE only after every COMPLETE_REQ it sent was
     *    answered (close_scan_req defers until then; the stale-SETUP
     *    reclaim follows the same close). The owner answers CONF only
     *    when done: COMPLETED, or CTE_READY once every peer's FINAL_REP
     *    count was applied, so nothing is left in flight to it. It
     *    answers REF only with the state failed (ERROR).
     *  - JOIN_AGG_NODE_FAIL_REP reclaims only states outside the owner
     *    phases, after every LDM stopped its continuations for the
     *    failed coordinator (NODE_FAIL_ABORT).
     * Neither teardown nor the pool resets m_state, so a late
     * REDISTRIBUTE_REQ (a peer's group sent before that peer aborted)
     * finds ERROR / NODE_FAIL_ABORT and is REFed without being queued or
     * merged. A path that refuses a CTE COMPLETE while the state lives
     * must therefore fail the state, not only the request. */
#ifdef VM_TRACE
    {
      const JoinAggregationState::State phase = state->m_state.load();
      ndbassert(phase != JoinAggregationState::FINALIZING &&
                phase != JoinAggregationState::SENDING_RESULTS &&
                phase != JoinAggregationState::CTE_REDISTRIBUTING);
    }
#endif
    /* RONDB-1120 P0: unregister the identity at RELEASE processing
     * time — NOT at the end of the CONTINUEB-sliced teardown — so a
     * back-to-back query on the same transaction can re-register
     * immediately (plan 2.2).  Idempotent; releaseJoinAggState keeps
     * a safety-net removal for bypassing release paths. */
#ifdef VM_TRACE
    {
      const Uint32 lookedUp = joinAggIdentityLookup(
          state->m_transid, state->m_queryTag, state->m_cte_index);
      /* Node-failure cleanup can send duplicate RELEASEs — a missing
       * entry (RNIL) is legal; a DIFFERENT live key for this identity
       * is not. */
      ndbassert(lookedUp == aggStateKey || lookedUp == RNIL);
    }
#endif
    joinAggIdentityRemove(state->m_transid, state->m_queryTag,
                          state->m_cte_index, aggStateKey);
    // Free aggregation program buffer(s)
    if (state->m_all_programs_buf != nullptr) {
      lc_ndbd_pool_free(state->m_all_programs_buf);
      state->m_all_programs_buf = nullptr;
    }
    if (state->m_column_meta_buf != nullptr) {
      lc_ndbd_pool_free(state->m_column_meta_buf);
      state->m_column_meta_buf = nullptr;
      state->m_column_meta_len = 0;
    }
    if (state->m_leaf_programs != nullptr) {
      /* RONDB-1056 Phase 6-4: release each leaf's reuse-cache handle
       * before freeing the descriptor array. All workers have finished
       * by the RELEASE phase, so no row is executing the blob; the loop
       * runs before m_num_leaves is zeroed. Unpinned entries die at
       * refcount 0; pinned ones stay cached for the next execution. */
      for (Uint32 i = 0; i < state->m_num_leaves; i++) {
        dbtup_jit_release_agg(state->m_leaf_programs[i].m_jit_cache_handle);
        state->m_leaf_programs[i].m_jit_cache_handle = nullptr;
      }
      lc_ndbd_pool_free(state->m_leaf_programs);
      state->m_leaf_programs = nullptr;
      state->m_num_leaves = 0;
    }
    // Free receiver IDs array
    if (state->m_receiverIds != nullptr) {
      lc_ndbd_pool_free(state->m_receiverIds);
      state->m_receiverIds = nullptr;
      state->m_numReceiverIds = 0;
    }

    /* Step 4d: mark all interpreters for chunked teardown.  The
     * interpreters themselves are torn down by continueJoinAggTeardown
     * via CONTINUEB so we don't stall the LDM thread walking thousands
     * of groups synchronously.  We do NOT call freeAllChunks here —
     * that pattern (chunks freed before destructor walks m_gb_map) is
     * UB if the map is non-empty; tearDownChunk handles the proper
     * order (per-group string slot free → erase from map → freeGroupData
     * → eventually freeAllChunks once the map is drained). */
    if (state->m_agg_interpreter != nullptr) {
      jam();
      state->m_agg_interpreter->beginTeardown();
    }
    if (state->m_per_thread_interpreters != nullptr) {
      jam();
      for (Uint32 i = 0; i < state->m_num_threads; i++) {
        if (state->m_per_thread_interpreters[i] != nullptr) {
          state->m_per_thread_interpreters[i]->beginTeardown();
        }
      }
    }

    // Clear queue pointers — entries live in pages being freed below
    state->m_redist_queue_head = nullptr;
    state->m_redist_queue_tail = nullptr;
    state->m_redist_queue_count = 0;
  }

  // Send CONF before teardown — caller need not wait
  if (!noReply) {
    jam();
    JoinAggReleaseConf *conf =
      (JoinAggReleaseConf *)signal->getDataPtrSend();
    conf->senderRef = reference();
    conf->senderData = senderData;
    conf->requestId = requestId;
    sendSignal(senderRef, GSN_JOIN_AGG_RELEASE_CONF,
               signal, JoinAggReleaseConf::SignalLength, JBB);
  }

  /* Step 4d: drive interpreter teardown + redist-page free chain via
   * CONTINUEB.  continueJoinAggTeardown walks the shared + per-thread
   * interpreters one chunk at a time; when all are torn down it falls
   * through to continueFreeRedistPages (or releaseJoinAggState if no
   * pages remain).  State stays alive until the whole chain finishes. */
  if (state != nullptr) {
    jam();
#ifdef ERROR_INSERT
    if (ERROR_INSERTED(5146) &&
        refToNode(state->m_senderRef) != getOwnNodeId()) {
      /* NF-10: RELEASE owns this state and its identity is removed,
       * but the teardown continuation below will hold the pool record.
       * Emit once on entry, not on every delayed continuation. */
      infoEvent("[CTE_NF10_TEARDOWN_HELD node=%u iteration=%u "
                "coordinator=%u key=%u]",
                getOwnNodeId(), ERROR_INSERT_EXTRA,
                refToNode(state->m_senderRef), aggStateKey);
    }
#endif
    continueJoinAggTeardown(signal, aggStateKey);
  }
}

void
DblqhProxy::execJOIN_AGG_NODE_FAIL_REP(Signal *signal) {
  jamEntry();
  const JoinAggNodeFailRep *rep =
    (const JoinAggNodeFailRep *)signal->getDataPtr();
  const Uint32 failedNodeId = rep->failedNodeId;

  /**
   * All blocks have completed node failure handling for this node.
   * Release agg states owned by the failed DBTC node by sending
   * fire-and-forget RELEASE_REQ to ourselves for each one.
   */
  const Uint32 poolSize = getJoinAggStatePoolSize();
  Uint32 releasesQueued = 0;
  for (Uint32 k = 0; k < poolSize; k++) {
    JoinAggregationState *state = getJoinAggState(k);
    if (state == nullptr) continue;
    if (refToNode(state->m_senderRef) != failedNodeId) continue;
    // An earlier RELEASE already owns teardown, including pool release.
    if (state->m_release_started) {
      jam();
#ifdef ERROR_INSERT
      if (ERROR_INSERTED(5146)) {
        /* NF-10 matches this to the held key and coordinator. The
         * hold remains armed until the test observes this skip. */
        infoEvent("[CTE_NF10_RECLAIM_SKIPPED node=%u iteration=%u "
                  "failed=%u key=%u]",
                  getOwnNodeId(), ERROR_INSERT_EXTRA, failedNodeId, k);
      }
#endif
      continue;
    }
    const JoinAggregationState::State aggState = state->m_state.load();
    /* CTE owners mark NODE_FAIL_ABORT in their node-failure sweep,
     * including paused redistribution and ready states. Other aggregation
     * continuations mark it in checkJoinAggNodeFailed. Reclaim these and
     * the remaining inactive phases only after local failure cleanup. */
    if (aggState == JoinAggregationState::NODE_FAIL_ABORT ||
        aggState == JoinAggregationState::SETUP_COMPLETE ||
        aggState == JoinAggregationState::COMPLETED ||
        aggState == JoinAggregationState::ERROR ||
        aggState == JoinAggregationState::WAITING_SEND_CONF ||
        aggState == JoinAggregationState::CTE_READY) {
      jam();
      JoinAggReleaseReq *req =
          (JoinAggReleaseReq *)signal->getDataPtrSend();
      req->senderRef = reference();
      req->senderData = 0;
      // Snapshot the identity before queueing this local release.
      req->requestId = state->m_requestId;
      req->transid[0] = state->m_transid[0];
      req->transid[1] = state->m_transid[1];
      req->aggStateKey = k;
      req->noReply = 1;
      sendSignal(reference(), GSN_JOIN_AGG_RELEASE_REQ, signal,
                 JoinAggReleaseReq::SignalLength, JBB);
      releasesQueued++;
    }
  }
  if (releasesQueued > 0) {
    jam();
    /* Report queued releases for the failed coordinator's states.
     * Teardown runs later; NF-8/NF-9 verify completion with leak checks. */
    infoEvent("[JOIN_AGG_RELEASES_QUEUED node=%u failed=%u count=%u]",
              getOwnNodeId(), failedNodeId, releasesQueued);
  }
}

/* RONDB-1124: the pages a signal frees, so that it executes for no more
 * than about 10 microseconds at 100 ns a page (it was 256).  The same
 * loop and figure as in DblqhMain.cpp (AGG_PAGE_FREE_NS, measured there
 * at 41 to 62 ns a page). */
static const Uint32 REDIST_PAGES_PER_FREE_BATCH = 100;

void
DblqhProxy::execCONTINUEB(Signal *signal) {
  jamEntry();
  switch (signal->theData[0]) {
#ifdef ERROR_INSERT
    case ZCONTINUE_JOIN_AGG_SETUP_REF: {
      jam();
      const Uint32 senderRef = signal->theData[1];
      const Uint32 senderData = signal->theData[2];
      const Uint32 requestId = signal->theData[3];
      const Uint32 cteIndex = signal->theData[4];
      sendJoinAggSetupRef(signal, senderRef, senderData, requestId,
                          ZJOIN_AGG_SETUP_NOT_RECEIVED, __LINE__, RNIL,
                          cteIndex);
      break;
    }
#endif
    case ZCONTINUE_FREE_REDIST_PAGES:
      jam();
      continueFreeRedistPages(signal, signal->theData[1]);
      break;
    case ZCONTINUE_JOIN_AGG_TEARDOWN:
      jam();
      continueJoinAggTeardown(signal, signal->theData[1]);
      break;
    default:
      ndbabort();
  }
}

/**
 * continueFreeRedistPages — free redistribution pages in batches.
 * Frees up to REDIST_PAGES_PER_FREE_BATCH pages per invocation.
 * If more pages remain, schedules a CONTINUEB to continue later.
 * When all pages are freed, releases the pool record.
 *
 * CONTINUEB signal format:
 *   theData[0] = ZCONTINUE_FREE_REDIST_PAGES
 *   theData[1] = aggStateKey
 */
void
DblqhProxy::continueFreeRedistPages(Signal *signal, Uint32 aggStateKey) {
  JoinAggregationState *state = getJoinAggState(aggStateKey);
  if (state == nullptr) {
    jam();
    return;
  }

  auto *page = state->m_redist_page_head;
  Uint32 count = 0;
  while (page != nullptr && count < REDIST_PAGES_PER_FREE_BATCH) {
    jam();
    auto *next = page->next;
    lc_ndbd_pool_free(page);
#if defined(VM_TRACE) || defined(ERROR_INSERT)
    JoinAggregationState::s_redist_pages.fetch_sub(1,
                                                 std::memory_order_relaxed);
#endif
    page = next;
    count++;
  }
  state->m_redist_page_head = page;

  if (page != nullptr) {
    /* More pages remain — schedule continuation */
    jam();
    sendSignal(reference(), GSN_CONTINUEB, signal, 2, JBB);
    return;
  }

  /* All pages freed — release pool record */
  state->m_redist_page_ptr = nullptr;
  state->m_redist_page_remaining = 0;
  releaseJoinAggState(aggStateKey);
}

/**
 * Step 4d — chunked teardown of JoinAggInterpreter(s) attached to a
 * JoinAggregationState.
 *
 * Walks the shared MUTEX_BASED interpreter (if present) and every
 * non-null entry of the MUTEX_FREE per-thread array, calling
 * tearDownChunk(N) on each.  When an interpreter completes its
 * tearDownChunk chain, it is destructed and its slot is nulled out;
 * the CONTINUEB re-fires to advance to the next one.  Once all
 * interpreters are gone and the per-thread array itself is freed, we
 * hand off to the existing continueFreeRedistPages chain (or directly
 * release the state if no pages remain).
 *
 * Uses the nullptr-marker pattern: a fully-torn-down interpreter has
 * been removed from its slot, so a fresh scan over the state finds
 * the next non-null one.  No extra teardown-position state needed on
 * JoinAggregationState.
 *
 * Signal format:
 *   theData[0] = ZCONTINUE_JOIN_AGG_TEARDOWN
 *   theData[1] = aggStateKey
 */
void
DblqhProxy::continueJoinAggTeardown(Signal *signal, Uint32 aggStateKey) {
  static const Uint32 JOIN_AGG_TEARDOWN_GROUPS_PER_BATCH = 16;
  JoinAggregationState *state = getJoinAggState(aggStateKey);
  if (state == nullptr) {
    jam();
    return;
  }

#ifdef ERROR_INSERT
  if (ERROR_INSERTED(5146) &&
      refToNode(state->m_senderRef) != getOwnNodeId()) {
    jam();
    /* Keep RELEASE's teardown ownership and the pool record until the
     * test clears the insert, including after coordinator failure.
     * Rearm this one continuation per held state; duplicate RELEASEs
     * must not start another chain. The key cannot be recycled while
     * this chain owns the state. */
    signal->theData[0] = ZCONTINUE_JOIN_AGG_TEARDOWN;
    signal->theData[1] = aggStateKey;
    sendSignalWithDelay(reference(), GSN_CONTINUEB, signal, 20, 2);
    return;
  }
#endif

  /* Phase 1: shared MUTEX_BASED interpreter, if present. */
  if (state->m_agg_interpreter != nullptr) {
    jam();
    JoinAggInterpreter *interp = state->m_agg_interpreter;
    if (!interp->tearDownChunk(ERROR_INSERTED(5137)
                                   ? 1 : JOIN_AGG_TEARDOWN_GROUPS_PER_BATCH)) {
      jam();
      signal->theData[0] = ZCONTINUE_JOIN_AGG_TEARDOWN;
      signal->theData[1] = aggStateKey;
      sendSignal(reference(), GSN_CONTINUEB, signal, 2, JBB);
      return;
    }
    /* tearDownChunk returned true: drained.  Destruct + free. */
    interp->~JoinAggInterpreter();
    lc_ndbd_pool_free(interp);
    state->m_agg_interpreter = nullptr;
    /* Re-enter to advance to next phase. */
    signal->theData[0] = ZCONTINUE_JOIN_AGG_TEARDOWN;
    signal->theData[1] = aggStateKey;
    sendSignal(reference(), GSN_CONTINUEB, signal, 2, JBB);
    return;
  }

  /* Phase 2: MUTEX_FREE per-thread interpreters. */
  if (state->m_per_thread_interpreters != nullptr) {
    for (Uint32 i = 0; i < state->m_num_threads; i++) {
      JoinAggInterpreter *interp = state->m_per_thread_interpreters[i];
      if (interp == nullptr) continue;
      jam();
      if (!interp->tearDownChunk(ERROR_INSERTED(5137)
                                   ? 1 : JOIN_AGG_TEARDOWN_GROUPS_PER_BATCH)) {
        jam();
        signal->theData[0] = ZCONTINUE_JOIN_AGG_TEARDOWN;
        signal->theData[1] = aggStateKey;
        sendSignal(reference(), GSN_CONTINUEB, signal, 2, JBB);
        return;
      }
      interp->~JoinAggInterpreter();
      lc_ndbd_pool_free(interp);
      state->m_per_thread_interpreters[i] = nullptr;
      signal->theData[0] = ZCONTINUE_JOIN_AGG_TEARDOWN;
      signal->theData[1] = aggStateKey;
      sendSignal(reference(), GSN_CONTINUEB, signal, 2, JBB);
      return;
    }
    /* All per-thread slots torn down — free the array itself. */
    jam();
    lc_ndbd_pool_free(state->m_per_thread_interpreters);
    state->m_per_thread_interpreters = nullptr;
  }

  /* The open requests of a redistribution that did not end (RONDB-1124,
   * JoinAggregationState::m_redist_batch_page): one allocation. */
  if (state->m_redist_batch_page != nullptr) {
    jam();
    lc_ndbd_pool_free(state->m_redist_batch_page);
    state->m_redist_batch_page = nullptr;
  }

  /* Phase 3: redist pages (existing batched-free path).  If pages
   * remain, kick off continueFreeRedistPages which will eventually
   * call releaseJoinAggState.  Otherwise release directly. */
  if (state->m_redist_page_head != nullptr) {
    jam();
    continueFreeRedistPages(signal, aggStateKey);
    return;
  }
  jam();
  releaseJoinAggState(aggStateKey);
}

BLOCK_FUNCTIONS(DblqhProxy)
