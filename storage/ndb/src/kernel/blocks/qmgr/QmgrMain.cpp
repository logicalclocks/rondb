/*
   Copyright (c) 2003, 2026, Oracle and/or its affiliates.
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

#define QMGR_C
#include <NdbSleep.h>
#include <NdbTick.h>
#include <ndb_version.h>
#include <DebuggerNames.hpp>
#include <NodeInfo.hpp>
#include <OwnProcessInfo.hpp>
#include <pc.hpp>
#include <signaldata/ApiBroadcast.hpp>
#include <signaldata/ApiRegSignalData.hpp>
#include <signaldata/ApiVersion.hpp>
#include <signaldata/ArbitSignalData.hpp>
#include <signaldata/BlockCommitOrd.hpp>
#include <signaldata/CheckNodeGroups.hpp>
#include <signaldata/CloseComReqConf.hpp>
#include <signaldata/DihRestart.hpp>
#include <signaldata/MaliciousSignalReport.hpp>
#include <kernel/ViolationType.hpp>
#include <signaldata/DisconnectRep.hpp>
#include <signaldata/DumpStateOrd.hpp>
#include <signaldata/EnableCom.hpp>
#include <signaldata/EventReport.hpp>
#include <signaldata/FailRep.hpp>
#include <signaldata/GetNumMultiTrp.hpp>
#include <signaldata/IsolateOrd.hpp>
#include <signaldata/LocalSysfile.hpp>
#include <signaldata/NFCompleteRep.hpp>
#include <signaldata/NodeFailRep.hpp>
#include <signaldata/NodePing.hpp>
#include <signaldata/NodeRecoveryStatusRep.hpp>
#include <signaldata/PrepFailReqRef.hpp>
#include <signaldata/ProcessInfoRep.hpp>
#include <signaldata/ReadNodesConf.hpp>
#include <signaldata/RouteOrd.hpp>
#include <signaldata/StartOrd.hpp>
#include <signaldata/StopReq.hpp>
#include <signaldata/Sync.hpp>
#include <signaldata/SyncThreadViaReqConf.hpp>
#include <signaldata/TakeOverTcConf.hpp>
#include <signaldata/TrpKeepAlive.hpp>
#include <signaldata/Activate.hpp>
#include <signaldata/SetHostname.hpp>
#include <signaldata/SetDomainId.hpp>
#include <signaldata/SetConfigParam.hpp>
#include <Configuration.hpp>
#ifdef _WIN32
#include <ws2tcpip.h>
#endif

#include <signaldata/Upgrade.hpp>
#include "Qmgr.hpp"
#include "portlib/NdbTCP.h"
#include "portlib/ndb_sockaddr.h"

#include <TransporterRegistry.hpp>  // Get connect address

#include <EventLogger.hpp>
#include "../dbdih/Dbdih.hpp"

extern EventLogger * g_eventLogger;
extern NodeBitmask g_not_active_nodes;

#if (defined(VM_TRACE) || defined(ERROR_INSERT))
#define DEBUG_MULTI_SETUP 1
#define DEBUG_MULTI_TRP 1
//#define DEBUG_STARTUP 1
//#define DEBUG_ARBIT 1
//#define DEBUG_ACTIVATE 1
//#define DEBUG_REGREQ 1
#endif

#ifdef DEBUG_ACTIVATE
#define DEB_ACTIVATE(arglist) do { g_eventLogger->info arglist ; } while (0)
#else
#define DEB_ACTIVATE(arglist) do { } while (0)
#endif

#ifdef DEBUG_ARBIT
#define DEB_ARBIT(arglist)       \
  do {                           \
    g_eventLogger->info arglist; \
  } while (0)
#else
#define DEB_ARBIT(arglist) \
  do {                     \
  } while (0)
#endif

#ifdef DEBUG_MULTI_SETUP
#define DEB_MULTI_SETUP(arglist) do { g_eventLogger->info arglist ; } while (0)
#else
#define DEB_MULTI_SETUP(arglist) do { } while (0)
#endif

#ifdef DEBUG_MULTI_TRP
#define DEB_MULTI_TRP(arglist)   \
  do {                           \
    g_eventLogger->info arglist; \
  } while (0)
#else
#define DEB_MULTI_TRP(arglist) \
  do {                         \
  } while (0)
#endif

#ifdef DEBUG_STARTUP
#define DEB_STARTUP(arglist)     \
  do {                           \
    g_eventLogger->info arglist; \
  } while (0)
#else
#define DEB_STARTUP(arglist) \
  do {                       \
  } while (0)
#endif

// #define DEBUG_QMGR_START
#ifdef DEBUG_QMGR_START
#include <DebuggerNames.hpp>
#define QMGR_DEBUG(x) ndbout << "QMGR " << __LINE__ << ": " << x << endl
#define DEBUG_START(gsn, node, msg) \
  QMGR_DEBUG(getSignalName(gsn) << " to: " << node << " - " << msg)
#define DEBUG_START2(gsn, rg, msg)                                       \
  {                                                                      \
    char nodes[NdbNodeBitmask::TextLength + 1];                          \
    QMGR_DEBUG(getSignalName(gsn)                                        \
               << " to: " << rg.m_nodes.getText(nodes) << " - " << msg); \
  }
#define DEBUG_START3(signal, msg)                                            \
  QMGR_DEBUG(getSignalName(signal->header.theVerId_signalNumber)             \
             << " from " << refToNode(signal->getSendersBlockRef()) << " - " \
             << msg);
#else
#define QMGR_DEBUG(x)
#define DEBUG_START(gsn, node, msg)
#define DEBUG_START2(gsn, rg, msg)
#define DEBUG_START3(signal, msg)
#endif

#define JAM_FILE_ID 360

/**
 * QMGR provides the following services:
 *
 * 1) Node id allocation
 * ---------------------
 *    This is a service provided to the Management server when a node is
 *    requesting a config.
 *
 * 2) Heartbeat service for data nodes
 * -----------------------------------
 *    This is a service provided to the upper levels in NDB. When the
 *    heartbeat discovers a failure it will send a FAIL_REP signal to
 *    NDBCNTR.
 *
 * 3) Master assignment
 * --------------------
 *    NDB relies on that a new master can be allocated at each failure
 *    through the usage of an algorithm to calculate the next master.
 *    To handle this nodes are entering the cluster one node at a time.
 *    This gives each node a dynamic node id, the new master is simply
 *    selected as the node with the lowest dynamic id.
 *
 *    When the cluster is started from scratch it is important to select
 *    a master that is actually part of the cluster startup and not
 *    started later through a node restart handling. To handle this
 *    QMGR makes use of the DIH_RESTART service provided by DIH.
 *    This service will provide the GCI that the node can be started
 *    from. This GCI is sent in each CM_REGREQ signal to ensure that
 *    each node can decide whether they should be assigned as master
 *    of the cluster.
 *
 *    In QMGR the master is called President and in DIH, NDBCNTR and DICT
 *    the node is called master node. All these roles are always given
 *    to the same node. Most protocols have a master role and thus most
 *    protocols need to handle master take over.
 *
 * 4) Transactional node failure service
 * -------------------------------------
 *    Whenever a node fails, we need to ensure that all nodes agree on the
 *    failed nodes. To handle this QMGR uses a prepare phase where the
 *    president sends a list of failed nodes, other nodes can add to this
 *    list in which case a new prepare phase is started. After all nodes
 *    have agreed on the list of failed nodes the QMGR president sends a
 *    list of nodes in the COMMIT_FAILREQ signal that specifies which nodes
 *    have failed. This list is then sent up to NDBCNTR that handles the
 *    spreading of this information to all other blocks in the NDB data
 *    node.
 *
 *    The information is also sent to the connected API nodes.
 *
 * 5) Arbitration service
 * ----------------------
 *    In the case where we are not sure if the cluster has been partitioned,
 *    we need to query an arbitrator to decide whether our node should survive
 *    the crash. If no arbitrator is assigned, the node will fail. The
 *    arbitrator must be prepared before the crash happens, the arbitrator
 *    can only be used for one response. After this response a new arbitrator
 *    must be selected.
 *
 *    It is also possible to not use any arbitrator service provided by NDB.
 *    In this case QMGR will write a message to the Cluster log and the
 *    external arbitrator needs to take action and shut down the node that
 *    it wants to not survive.
 *
 * 6) Skip node service
 * --------------------
 *    When starting a data node it is possible to select a set of nodes to not
 *    wait for in cluster restart. These nodes are provided as startup
 *    parameter in ndbmtd/ndbd, --nowait-nodes.
 *
 * 7) Heartbeat service for API nodes
 * ----------------------------------
 *    QMGR sends heartbeat signals to all API nodes connected with some delay.
 *    If API doesn't send any response, it will shut down the API connection.
 *
 * 8) Read nodes service
 * ---------------------
 *    This is used to check nodes in certain situations.
 *
 * 9) Connectivity check service
 * -----------------------------
 *    In the case of node failures we can configure NDB to make a full
 *    connectivity check before deciding which nodes to assign as failed
 *    nodes.
 *
 * 10) Ndbinfo membership table
 * ----------------------------
 *    Reports the current setup of nodes, their dynamic ids and neighbours.
 *
 * 11) Ndbinfo process table
 * -------------------------
 *    Reports various information required to manage NDB Cluster.
 *
 * 12) Isolate node service
 * ------------------------
 *    Connected to the connectivity check service.
 *
 * 13) Global node state service
 * -----------------------------
 *    Service used by many other blocks to inform them of node status.
 *
 * QMGR uses the following services:
 *
 * 1) Connect service
 * ------------------
 *    The transporter will inform QMGR about nodes connected through the
 *    CONNECT_REP signal.
 *
 * 2) Check node group service in DIH
 * ----------------------------------
 *    Used by master assignment service and node failure services.
 *
 * 3) DIH_RESTART service in DIH
 * -----------------------------
 *    See above in master assignment service.
 *
 * 4) Block commit service
 * -----------------------
 *    Block commits when we form a new cluster after node failures.
 *    This service is provided by DIH.
 *
 * 5) Close communication service
 * ------------------------------
 *    We need to inform transporter when a node has failed to ensure
 *    the transporter will close the communication to this node.
 *
 * 6) Enable communication service
 * -------------------------------
 *    We need to enable communication to a node after we finished node
 *    failure handling for a node.
 */

/**
 * c_start.m_gsn = GSN_CM_REGREQ
 *   Possible for all nodes
 *   c_start.m_nodes contains all nodes in config
 *
 * c_start.m_gsn = GSN_CM_NODEINFOREQ;
 *   Set when receiving CM_REGCONF
 *   State possible for starting node only (not in cluster)
 *
 *   c_start.m_nodes contains all node in alive cluster that
 *                   that has not replied to GSN_CM_NODEINFOREQ
 *                   passed by president in GSN_CM_REGCONF
 *
 * c_start.m_gsn = GSN_CM_ADD
 *   Possible for president only
 *   Set when receiving and accepting CM_REGREQ (to include node)
 *
 *   c_start.m_nodes contains all nodes in alive cluster + starting node
 *                   that has not replied to GSN_CM_ADD
 *                   by sending GSN_CM_ACKADD
 *
 * c_start.m_gsn = GSN_CM_NODEINFOCONF
 *   Possible for non presidents only
 *     c_start.m_nodes contains a node that has been accepted by president
 *     but has not connected to us yet
 */

// Signal entries and statement blocks
/* 4  P R O G R A M        */
/*******************************/
/* CMHEART_BEAT               */
/*******************************/
void Qmgr::execCM_HEARTBEAT(Signal *signal) {
  NodeRecPtr hbNodePtr;
  jamEntry();
  hbNodePtr.i = signal->theData[0];
  ptrCheckGuard(hbNodePtr, MAX_NDB_NODES, nodeRec);
  set_hb_count(hbNodePtr.i) = 0;
  return;
}  // Qmgr::execCM_HEARTBEAT()

/*******************************/
/* CM_NODEINFOREF             */
/*******************************/
void Qmgr::execCM_NODEINFOREF(Signal *signal) {
  jamEntry();
  systemErrorLab(signal, __LINE__);
  return;
}  // Qmgr::execCM_NODEINFOREF()

/*******************************/
/* CONTINUEB                  */
/*******************************/
void Qmgr::execCONTINUEB(Signal *signal) {
  jamEntry();
  const Uint32 tcontinuebType = signal->theData[0];
  const Uint32 tdata0 = signal->theData[1];
  const Uint32 tdata1 = signal->theData[2];
  switch (tcontinuebType) {
    case ZREGREQ_TIMELIMIT:
      jam();
      if (c_start.m_startKey != tdata0 || c_start.m_startNode != tdata1) {
        jam();
        return;
      }  // if
      regreqTimeLimitLab(signal);
      break;
    case ZREGREQ_MASTER_TIMELIMIT:
      jam();
      if (c_start.m_startKey != tdata0 || c_start.m_startNode != tdata1) {
        jam();
        return;
      }  // if
      regreqMasterTimeLimitLab(signal);
      return;
    case ZTIMER_HANDLING:
      jam();
      timerHandlingLab(signal);
      return;
    case ZARBIT_HANDLING:
      jam();
      runArbitThread(signal);
      return;
    case ZNSL_JOIN_REPORT: {
      jam();
      if (!c_nsl_join_timer.is_active()) {
        jam();
        /* Joined: the report tick ends with the step. */
        c_nsl_join_tick_armed = false;
        return;
      }
      const Uint32 freq = globalData.theNodeStartLogReportFrequency;
      if (c_nsl_join_timer.report_due(freq)) {
        jam();
        nsl_report_inclusion_wait();
      }
      signal->theData[0] = ZNSL_JOIN_REPORT;
      sendSignalWithDelay(reference(), GSN_CONTINUEB, signal,
                          c_nsl_join_timer.next_tick_delay_ms(freq), 1);
      return;
    }
    case ZSTART_FAILURE_LIMIT: {
      if (cpresident != ZNIL) {
        jam();
        return;
      }
      const NDB_TICKS now = NdbTick_getCurrentTicks();
      const Uint64 elapsed =
          NdbTick_Elapsed(c_start_election_time, now).milliSec();
      if (c_restartFailureTimeout != Uint32(~0) &&
          elapsed > c_restartFailureTimeout) {
        jam();
        BaseString tmp;
        tmp.append(
            "Shutting down node as total restart time exceeds "
            " StartFailureTimeout as set in config file ");
        if (c_restartFailureTimeout == (Uint32)~0)
          tmp.append(" 0 (inifinite)");
        else
          tmp.appfmt(" %d", c_restartFailureTimeout);

        progError(__LINE__, NDBD_EXIT_SYSTEM_ERROR, tmp.c_str());
      }
      signal->theData[0] = ZSTART_FAILURE_LIMIT;
      sendSignalWithDelay(reference(), GSN_CONTINUEB, signal, 3000, 1);
      return;
    }
    case ZNOTIFY_STATE_CHANGE: {
      jam();
      handleStateChange(signal, tdata0);
      return;
    }
    case ZCHECK_MULTI_TRP_CONNECT: {
      jam();
      check_connect_multi_transporter(signal, tdata0);
      return;
    }
    case ZRESEND_GET_NUM_MULTI_TRP_REQ: {
      jam();
      send_get_num_multi_trp_req(signal, signal->theData[1]);
      return;
    }
    case ZSWITCH_MULTI_TRP: {
      jam();
      send_switch_multi_transporter(signal, signal->theData[1], true);
      return;
    }
    case ZSEND_TRP_KEEP_ALIVE: {
      jam();
      send_trp_keep_alive(signal);
      return;
    }
    default:
      jam();
      // ZCOULD_NOT_OCCUR_ERROR;
      systemErrorLab(signal, __LINE__);
      return;
  }  // switch
  return;
}  // Qmgr::execCONTINUEB()

void Qmgr::execDEBUG_SIG(Signal *signal) {
  NodeRecPtr debugNodePtr;
  jamEntry();
  debugNodePtr.i = signal->theData[0];
  ptrCheckGuard(debugNodePtr, MAX_NODES, nodeRec);
  return;
}  // Qmgr::execDEBUG_SIG()

/*******************************/
/* FAIL_REP                   */
/*******************************/
void Qmgr::execFAIL_REP(Signal *signal) {
  const FailRep *const failRep = (FailRep *)&signal->theData[0];
  const NodeId failNodeId = failRep->failNodeId;
  const FailRep::FailCause failCause = (FailRep::FailCause)failRep->failCause;
  Uint32 failSource = failRep->getFailSourceNodeId(signal->length());
  if (ERROR_INSERT_VALUE >= 951 && ERROR_INSERT_VALUE <= 960) {
    CRASH_INSERTION3();
  }
  if (!failSource) {
    /* Failure source not included, use sender of signal as 'source' */
    failSource = refToNode(signal->getSendersBlockRef());
  }

  CRASH_INSERTION(948);

  jamEntry();
  failReportLab(signal, failNodeId, failCause, failSource);
  return;
}  // Qmgr::execFAIL_REP()

/*******************************/
/* PRES_TOREQ                 */
/*******************************/
void Qmgr::execPRES_TOREQ(Signal *signal) {
  jamEntry();
  BlockReference Tblockref = signal->theData[0];
  signal->theData[0] = getOwnNodeId();
  signal->theData[1] = ccommitFailureNr;
  sendSignal(Tblockref, GSN_PRES_TOCONF, signal, 2, JBA);
  return;
}  // Qmgr::execPRES_TOREQ()

void Qmgr::execREAD_CONFIG_REQ(Signal *signal) {
  jamEntry();

  const ReadConfigReq *req = (ReadConfigReq *)signal->getDataPtr();

  Uint32 ref = req->senderRef;
  Uint32 senderData = req->senderData;

  const ndb_mgm_configuration_iterator *p =
      m_ctx.m_config.getOwnConfigIterator();
  ndbrequire(p != 0);

  m_graceful_shutdown_timeout_ms = 270000;
  ndb_mgm_get_int_parameter(p, CFG_DB_GRACEFUL_SHUTDOWN_TIMEOUT,
                            &m_graceful_shutdown_timeout_ms);

  m_num_multi_trps = 0;
  if (globalData.ndbMtSendThreads) {
    ndb_mgm_get_int_parameter(p, CFG_DB_NODE_GROUP_TRANSPORTERS,
                              &m_num_multi_trps);
    if (m_num_multi_trps == 0) {
      jam();
      /**
       * The default assignment is to use the same number of multi
       * transporters as there are LDM instances in this node.
       * So essentially each LDM thread will have its own transporter
       * to the corresponding LDM thread in the other nodes in the
       * same node group. This will ensure that I can assign the
       * transporter to the send thread the LDM thread assists as
       * well.
       */
      m_num_multi_trps = globalData.ndbMtLqhWorkers;
    }
    else
    {
      jam();
      /**
       * No reason to use more sockets than the maximum threads in one
       * thread group. We select the socket to use based on the
       * instance id of the receiving thread. So if we use more sockets
       * than threads in the largest thread group, there will be unused
       * sockets.
       *
       * So we select the configured number unless the maximum number of
       * LDM and/or TC threads is smaller than this number.
       *
       * We use ndbMtTcWorkers which is equal to ndbMtTcThreads if tc
       * threads are used and otherwise is equal to the number of
       * receive threads with one TC worker per receive thread.
       */
      m_num_multi_trps = MIN(m_num_multi_trps,
                         MAX(globalData.ndbMtLqhWorkers,
                             globalData.ndbMtTcWorkers));
    }
    /**
     * Whatever value this node has chosen, we will never be able to use
     * more transporters than the other node permits as well. This will be
     * established in the setup phase of multi transporters.
     */
  }
  if (m_num_multi_trps == 0) {
    jam();
    m_num_multi_trps = 1;
  }
  m_num_multi_trps = MIN(m_num_multi_trps, MAX_NODE_GROUP_TRANSPORTERS);
  g_eventLogger->info("NodeGroupTransporters set to: %u", m_num_multi_trps);
  ReadConfigConf * conf = (ReadConfigConf*)signal->getDataPtrSend();
  conf->senderRef = reference();
  conf->senderData = senderData;
  sendSignal(ref, GSN_READ_CONFIG_CONF, signal, ReadConfigConf::SignalLength,
             JBB);
}

void Qmgr::execSTART_ORD(Signal *signal) {
  /**
   * Start timer handling
   */
  const NDB_TICKS now = NdbTick_getCurrentTicks();
  signal->theData[0] = ZTIMER_HANDLING;
  signal->theData[1] = Uint32(now.getUint64() >> 32);
  signal->theData[2] = Uint32(now.getUint64());
  sendSignal(QMGR_REF, GSN_CONTINUEB, signal, 3, JBB);
}

/*
4.2  ADD NODE MODULE*/
/*##########################################################################*/
/*
4.2.1 STTOR     */
/**--------------------------------------------------------------------------
 * Start phase signal, must be handled by all blocks.
 * QMGR is only interested in the first phase.
 * During phase one we clear all registered applications.
 *---------------------------------------------------------------------------*/
/**
 * Helpers for the [NODE-START] step 2 (join) reports.
 */
static const char *get_regref_cause_string(Uint32 code) {
  switch (code) {
    case CmRegRef::ZBUSY:
      return "president busy, a node is leaving the cluster or our"
             " inclusion was aborted";
    case CmRegRef::ZBUSY_PRESIDENT:
      return "president busy including another node";
    case CmRegRef::ZBUSY_TO_PRES:
      return "president take-over in progress";
    case CmRegRef::ZNOT_IN_CFG:
      return "not in configuration";
    case CmRegRef::ZELECTION:
      return "election in progress";
    case CmRegRef::ZNOT_PRESIDENT:
      return "receiver is not the president";
    case CmRegRef::ZNOT_DEAD:
      return "previous instance not yet declared dead";
    case CmRegRef::ZINCOMPATIBLE_VERSION:
      return "incompatible version";
    case CmRegRef::ZINCOMPATIBLE_START_TYPE:
      return "incompatible start type";
    case CmRegRef::ZSINGLE_USER_MODE:
      return "single user mode";
    default:
      return "generic refusal";
  }
}

static void nsl_append_node_list(char *buf, size_t len,
                                 const NdbNodeBitmask &mask) {
  size_t pos = 0;
  bool first = true;
  buf[0] = 0;
  for (Uint32 i = 1; i < MAX_NDB_NODES; i++) {
    if (mask.get(i)) {
      const int ret = BaseString::snprintf(buf + pos, len - pos, "%s%u",
                                           first ? "" : ",", i);
      if (ret < 0 || (size_t)ret >= len - pos) break;
      pos += (size_t)ret;
      first = false;
    }
  }
  if (first) {
    BaseString::snprintf(buf, len, "none");
  }
}

/**
 * [NODE-START] step 2 sub-step 3 heartbeat, see nsl_report_inclusion_wait.
 * Armed once the president is known: by execCM_REGCONF on a joining
 * node, by electionWon on the president while co-starting nodes remain
 * to be included. The tick ends with the step (sendSttorryLab).
 */
void Qmgr::nsl_arm_join_tick(Signal *signal) {
  const Uint32 freq = globalData.theNodeStartLogReportFrequency;
  if (freq != 0 && !c_nsl_join_tick_armed && c_nsl_join_timer.is_active()) {
    jam();
    c_nsl_join_tick_armed = true;
    signal->theData[0] = ZNSL_JOIN_REPORT;
    sendSignalWithDelay(reference(), GSN_CONTINUEB, signal,
                        NodeStartLog::tickDelayMillis(freq), 1);
  }
}

void Qmgr::nsl_report_inclusion_wait() {
  /**
   * President known, inclusion protocol running. On a joining node:
   * first the node information exchange with every running node, then
   * the president's CM_ADD commit which makes this node a running
   * member. On the president: the CM_ADD of every co-starting node
   * (execCM_ACKADD completes the step when the last one is in).
   */
  char buf[NodeStartLog::BUF_SIZE];
  if (cpresident == ZNIL) {
    /* Our inclusion was aborted, regreqTimeLimitLab reports the retries */
    return;
  }
  if (cpresident == getOwnNodeId()) {
    char including[100];
    including[0] = 0;
    if (c_start.m_startNode != 0 && c_start.m_gsn == GSN_CM_ADD) {
      BaseString::snprintf(including, sizeof(including),
                           ", including node %u, waiting for CM_ACKADD"
                           " from nodes %s",
                           c_start.m_startNode,
                           BaseString::getPrettyTextShort(
                               c_start.m_nodes.getNodeBitmask())
                               .c_str());
    }
    NodeStartLog::line(buf, sizeof(buf), NodeStartLog::NSL_JOIN, 3,
                       NodeState::ST_ILLEGAL_TYPE, "waiting",
                       (Int64)c_nsl_join_timer.elapsed_sec(),
                       "we are the president, waiting to include the"
                       " co-starting nodes %s (CM_ADD)%s",
                       BaseString::getPrettyTextShort(c_start.m_starting_nodes)
                           .c_str(),
                       including);
  } else if (c_start.m_gsn == GSN_CM_NODEINFOREQ && !c_start.m_nodes.done()) {
    NodeStartLog::line(buf, sizeof(buf), NodeStartLog::NSL_JOIN, 3,
                       NodeState::ST_ILLEGAL_TYPE, "waiting",
                       (Int64)c_nsl_join_timer.elapsed_sec(),
                       "exchanging node information, waiting for"
                       " CM_NODEINFOCONF from nodes %s",
                       BaseString::getPrettyTextShort(
                           c_start.m_nodes.getNodeBitmask())
                           .c_str());
  } else {
    NodeStartLog::line(buf, sizeof(buf), NodeStartLog::NSL_JOIN, 3,
                       NodeState::ST_ILLEGAL_TYPE, "waiting",
                       (Int64)c_nsl_join_timer.elapsed_sec(),
                       "president node %u has not committed our"
                       " inclusion yet (CM_ADD)",
                       cpresident);
  }
  if (c_nsl_join_timer.escalate_due()) {
    jam();
    infoEvent("%s", buf);
  }
}

/*******************************/
/* STTOR                      */
/*******************************/
void Qmgr::execSTTOR(Signal *signal) {
  jamEntry();

  switch (signal->theData[1]) {
    case 1:
      jam();
      initData(signal);
      g_eventLogger->info("Starting QMGR phase 1");
      c_ndbcntr = (Ndbcntr *)globalData.getBlock(NDBCNTR);
      c_dbdih = (Dbdih *)globalData.getBlock(DBDIH);
      startphase1(signal);
      recompute_version_info(NodeInfo::DB);
      recompute_version_info(NodeInfo::API);
      recompute_version_info(NodeInfo::MGM);
      return;
    case 3:
      jam();
      break;
    case 7:
      jam();
      if (cpresident == getOwnNodeId()) {
        jam();
        switch (arbitRec.method) {
          case ArbitRec::DISABLED:
            jam();
            break;

          case ArbitRec::METHOD_EXTERNAL:
          case ArbitRec::METHOD_DEFAULT:
            /**
             * Start arbitration thread.  This could be done as soon as
             * we have all nodes (or a winning majority).
             */
            jam();
            handleArbitStart(signal);
            break;
        }
      }
      break;
    case 9: {
      jam();
      /**
       * Enable communication to all API nodes by setting state
       *   to ZFAIL_CLOSING (which will make it auto-open in
       * checkStartInterface)
       */
      if (ERROR_INSERTED(949)) {
        jam();
        g_eventLogger->info("QMGR : Delaying allow-api-connect processing");
        sendSignalWithDelay(reference(), GSN_STTOR, signal, 1000, 2);
        return;
      }
      c_allow_api_connect = 1;
      NodeRecPtr nodePtr;
      for (nodePtr.i = 1; nodePtr.i < MAX_NODES; nodePtr.i++) {
        Uint32 type = getNodeInfo(nodePtr.i).m_type;
        if (type != NodeInfo::API) continue;

        ptrAss(nodePtr, nodeRec);
        jam();
        jamLine(Uint16(nodePtr.i));
        if (nodePtr.p->phase == ZAPI_INACTIVE) {
          jam();
          set_hb_count(nodePtr.i) = 3;
          nodePtr.p->phase = ZFAIL_CLOSING;
          nodePtr.p->failState = NORMAL;
        }
      }
    }
  }

  sendSttorryLab(signal, false);
  return;
}  // Qmgr::execSTTOR()

void Qmgr::sendSttorryLab(Signal *signal, bool first_phase) {
  if (first_phase) {
    g_eventLogger->info(
        "Include node protocol completed, phase 1 in QMGR"
        " completed");
    if (c_nsl_join_timer.is_active()) {
      char buf[NodeStartLog::BUF_SIZE];
      NodeStartLog::line(buf, sizeof(buf), NodeStartLog::NSL_JOIN, 0,
                         NodeState::ST_ILLEGAL_TYPE, "completed",
                         (Int64)c_nsl_join_timer.elapsed_sec(),
                         "included in heartbeat protocol, president node %u",
                         cpresident);
      c_nsl_join_timer.stop_step();
    }
  }
  /*****************************/
  /*  STTORRY                  */
  /*****************************/
  signal->theData[3] = 3;
  signal->theData[4] = 7;
  signal->theData[5] = 9;
  signal->theData[6] = 255;
  sendSignal(NDBCNTR_REF, GSN_STTORRY, signal, 7, JBB);
  return;
}  // Qmgr::sendSttorryLab()

void Qmgr::startphase1(Signal *signal) {
  jamEntry();

  c_nsl_join_timer.start_step();
  {
    char buf[NodeStartLog::BUF_SIZE];
    NodeStartLog::line(buf, sizeof(buf), NodeStartLog::NSL_JOIN, 0,
                       NodeState::ST_ILLEGAL_TYPE, "started", -1);
  }

  NodeRecPtr nodePtr;
  nodePtr.i = getOwnNodeId();
  ptrAss(nodePtr, nodeRec);
  nodePtr.p->phase = ZSTARTING;
  DEB_STARTUP(("phase(%u) = ZSTARTING", nodePtr.i));

  DihRestartReq *req = CAST_PTR(DihRestartReq, signal->getDataPtrSend());
  req->senderRef = reference();
  sendSignal(DBDIH_REF, GSN_DIH_RESTARTREQ, signal, DihRestartReq::SignalLength,
             JBB);
  return;
}

void Qmgr::execDIH_RESTARTREF(Signal *signal) {
  jamEntry();

  ndbrequire(signal->getNoOfSections() == 1);
  SectionHandle handle(this, signal);
  SegmentedSectionPtr ptr;
  ndbrequire(handle.getSection(ptr, 0));
  ndbrequire(ptr.sz <= NdbNodeBitmask::Size);
  c_start.m_no_nodegroup_nodes.clear();
  copy(c_start.m_no_nodegroup_nodes.rep.data, ptr);
  releaseSections(handle);

  g_eventLogger->info(
      "DIH reported initial start, now starting the"
      " Node Inclusion Protocol");
  c_start.m_latest_gci = 0;
  execCM_INFOCONF(signal);
}

void Qmgr::execDIH_RESTARTCONF(Signal *signal) {
  jamEntry();

  ndbrequire(signal->getNoOfSections() == 1);
  SectionHandle handle(this, signal);
  SegmentedSectionPtr ptr;
  ndbrequire(handle.getSection(ptr, 0));
  ndbrequire(ptr.sz <= NdbNodeBitmask::Size);
  c_start.m_no_nodegroup_nodes.clear();
  copy(c_start.m_no_nodegroup_nodes.rep.data, ptr);
  releaseSections(handle);

  const DihRestartConf *conf =
      CAST_CONSTPTR(DihRestartConf, signal->getDataPtr());
  c_start.m_latest_gci = conf->latest_gci;
  sendReadLocalSysfile(signal);
}

void Qmgr::sendReadLocalSysfile(Signal *signal) {
  ReadLocalSysfileReq *req = (ReadLocalSysfileReq *)signal->getDataPtrSend();
  req->userPointer = 0;
  req->userReference = reference();
  sendSignal(NDBCNTR_REF, GSN_READ_LOCAL_SYSFILE_REQ, signal,
             ReadLocalSysfileReq::SignalLength, JBB);
}

void Qmgr::execREAD_LOCAL_SYSFILE_CONF(Signal *signal) {
  ReadLocalSysfileConf *conf = (ReadLocalSysfileConf *)signal->getDataPtr();
  if (conf->nodeRestorableOnItsOwn ==
      ReadLocalSysfileReq::NODE_RESTORABLE_ON_ITS_OWN) {
    g_eventLogger->info(
        "DIH reported normal start, now starting the"
        " Node Inclusion Protocol");
  } else if (conf->nodeRestorableOnItsOwn ==
             ReadLocalSysfileReq::NODE_NOT_RESTORABLE_ON_ITS_OWN) {
    /**
     * We set gci = 1 and rely here on that gci here is simply used
     * as a tool to decide which nodes can be started up on their
     * own and which node to choose as master node. Only nodes
     * where m_latest_gci is set to a real GCI can be chosen as
     * master nodes.
     */
    g_eventLogger->info(
        "Node not restorable on its own, now starting the"
        " Node Inclusion Protocol");
    c_start.m_latest_gci = ZUNDEFINED_GCI_LIMIT;
  } else {
    g_eventLogger->info(
        "Node requires initial start, now starting the"
        " Node Inclusion Protocol");
    c_start.m_latest_gci = 0;
  }
  execCM_INFOCONF(signal);
}

void Qmgr::setHbDelay(UintR aHbDelay) {
  const NDB_TICKS now = NdbTick_getCurrentTicks();
  // Send heartbeat twice as frequent than checking them.
  hb_send_timer.setDelay(aHbDelay < 20 ? 10 : aHbDelay / 2);
  hb_send_timer.reset(now);
  hb_check_timer.setDelay(aHbDelay < 10 ? 10 : aHbDelay);
  hb_check_timer.reset(now);
}

void Qmgr::setHbApiDelay(Uint32 nodeId, UintR aHbApiDelay) {
  const NDB_TICKS now = NdbTick_getCurrentTicks();
  chbApiDelay[nodeId] = (aHbApiDelay < 100 ? 100 : aHbApiDelay);
  hb_api_timer[nodeId].setDelay(chbApiDelay[nodeId]);  // Per-node timer
  hb_api_timer[nodeId].reset(now);
}

void Qmgr::setArbitTimeout(UintR aArbitTimeout) {
  arbitRec.timeout = (aArbitTimeout < 10 ? 10 : aArbitTimeout);
}

void Qmgr::setCCDelay(UintR aCCDelay) {
  const NDB_TICKS now = NdbTick_getCurrentTicks();
  if (aCCDelay == 0) {
    /* Connectivity check disabled */
    m_connectivity_check.m_enabled = false;
    m_connectivity_check.m_timer.setDelay(0);
  } else {
    m_connectivity_check.m_enabled = true;
    m_connectivity_check.m_timer.setDelay(aCCDelay < 10 ? 10 : aCCDelay);
    m_connectivity_check.m_timer.reset(now);
  }
}

void Qmgr::setTrpKeepAliveSendDelay(Uint32 delay) {
  const NDB_TICKS now = NdbTick_getCurrentTicks();
  ka_send_timer.setDelay(delay);
  ka_send_timer.reset(now);
}

void Qmgr::execCONNECT_REP(Signal *signal) {
  jamEntry();
  const Uint32 connectedNodeId = signal->theData[0];

  if (ERROR_INSERTED(931)) {
    jam();
    infoEvent("Discarding CONNECT_REP(%d)", connectedNodeId);
    return;
  }

  if (ERROR_INSERTED(941) &&
      getNodeInfo(connectedNodeId).getType() == NodeInfo::API) {
    jam();
    CLEAR_ERROR_INSERT_VALUE;
    infoEvent("Discarding one API CONNECT_REP(%d)", connectedNodeId);
    return;
  }

  if (c_connectedNodes.get(connectedNodeId) == false) {
    jam();
    setNodeInfo(connectedNodeId).m_version = 0;
    setNodeInfo(connectedNodeId).m_mysql_version = 0;
  }

  c_connectedNodes.set(connectedNodeId);
  DEB_STARTUP(("c_connectedNodes(%u) set", connectedNodeId));

  {
    NodeRecPtr connectedNodePtr;
    connectedNodePtr.i = connectedNodeId;
    ptrCheckGuard(connectedNodePtr, MAX_NODES, nodeRec);
    connectedNodePtr.p->m_secret = 0;
  }

  NodeRecPtr myNodePtr;
  myNodePtr.i = getOwnNodeId();
  ptrCheckGuard(myNodePtr, MAX_NODES, nodeRec);
  NodeInfo connectedNodeInfo = getNodeInfo(connectedNodeId);
  switch (myNodePtr.p->phase) {
    case ZRUNNING:
      jam();
      if (connectedNodeInfo.getType() == NodeInfo::DB) {
        ndbrequire(!c_clusterNodes.get(connectedNodeId));
      }
      break;
    case ZSTARTING:
      jam();
      break;
    case ZPREPARE_FAIL:
    case ZFAIL_CLOSING:
      jam();
      return;
    case ZAPI_ACTIVATION_ONGOING:
      ndbabort();
    case ZAPI_ACTIVE:
      ndbabort();
    case ZAPI_INACTIVE:
      ndbabort();
    case ZINIT:
      ndbrequire(getNodeInfo(connectedNodeId).m_type == NodeInfo::MGM);
      break;
    default:
      ndbabort();
  }

  if (connectedNodeInfo.getType() != NodeInfo::DB) {
    jam();
    return;
  }

  switch (c_start.m_gsn) {
    case GSN_CM_REGREQ:
      jam();
      sendCmRegReq(signal, connectedNodeId);

      /**
       * We're waiting for CM_REGCONF c_start.m_nodes contains all configured
       *   nodes
       */
      ndbrequire(myNodePtr.p->phase == ZSTARTING);
      ndbrequire(c_start.m_nodes.isWaitingFor(connectedNodeId));
      return;
    case GSN_CM_NODEINFOREQ:
      jam();

      if (c_start.m_nodes.isWaitingFor(connectedNodeId)) {
        jam();
        ndbrequire(getOwnNodeId() != cpresident);
        ndbrequire(myNodePtr.p->phase == ZSTARTING);
        sendCmNodeInfoReq(signal, connectedNodeId, myNodePtr.p);
        return;
      }
      return;
    case GSN_CM_NODEINFOCONF: {
      jam();

      ndbrequire(getOwnNodeId() != cpresident);
      ndbrequire(myNodePtr.p->phase == ZRUNNING);
      if (c_start.m_nodes.isWaitingFor(connectedNodeId)) {
        jam();
        c_start.m_nodes.clearWaitingFor(connectedNodeId);
        c_start.m_gsn = RNIL;

        NodeRecPtr addNodePtr;
        addNodePtr.i = connectedNodeId;
        ptrCheckGuard(addNodePtr, MAX_NDB_NODES, nodeRec);
        cmAddPrepare(signal, addNodePtr, myNodePtr.p);
        return;
      }
    }
    default:
      (void)1;
  }

  ReadNodesReq *req = (ReadNodesReq *)&signal->theData[0];
  ndbrequire(!c_start.m_nodes.isWaitingFor(connectedNodeId));
  ndbrequire(!c_readnodes_nodes.get(connectedNodeId));
  c_readnodes_nodes.set(connectedNodeId);
  req->myRef = reference();
  req->myVersion = NDB_VERSION_D;
  sendSignal(calcQmgrBlockRef(connectedNodeId), GSN_READ_NODESREQ, signal,
             ReadNodesReq::SignalLength, JBA);
  return;
}  // Qmgr::execCONNECT_REP()

void Qmgr::execREAD_NODESCONF(Signal *signal) {
  jamEntry();
  if (signal->getNoOfSections() > 0) {
    jam();
    const ReadNodesConf *readNodes = (ReadNodesConf *)&signal->theData[0];
    ndbrequire(signal->getNoOfSections() == 1);
    SegmentedSectionPtr ptr;
    SectionHandle handle(this, signal);
    ndbrequire(handle.getSection(ptr, 0));
    ndbrequire(ptr.sz == 5 * NdbNodeBitmask::Size);
    copy((Uint32 *)&readNodes->definedNodes.rep.data, ptr);
    releaseSections(handle);
  } else {
    jam();

    /**
     * Handle transformation from old signal format with 5 bitmask with
     * 2 words in each bitmask to 5 bitmasks with 5 words in each bitmask.
     */
    const ReadNodesConf_v1 *readNodes_v1 =
        (ReadNodesConf_v1 *)&signal->theData[0];
    ReadNodesConf *readNodes = (ReadNodesConf *)&signal->theData[0];

    NdbNodeBitmask48 defined48Nodes;
    NdbNodeBitmask48 inactive48Nodes;
    NdbNodeBitmask48 cluster48Nodes;
    NdbNodeBitmask48 starting48Nodes;
    NdbNodeBitmask48 started48Nodes;

    defined48Nodes.assign(NdbNodeBitmask48::Size, readNodes_v1->definedNodes);
    inactive48Nodes.assign(NdbNodeBitmask48::Size, readNodes_v1->inactiveNodes);
    cluster48Nodes.assign(NdbNodeBitmask48::Size, readNodes_v1->clusterNodes);
    starting48Nodes.assign(NdbNodeBitmask48::Size, readNodes_v1->startingNodes);
    started48Nodes.assign(NdbNodeBitmask48::Size, readNodes_v1->startedNodes);

    NdbNodeBitmask clear_bitmask;
    readNodes->definedNodes = clear_bitmask;
    readNodes->inactiveNodes = clear_bitmask;
    readNodes->clusterNodes = clear_bitmask;
    readNodes->startingNodes = clear_bitmask;
    readNodes->startedNodes = clear_bitmask;

    readNodes->definedNodes = defined48Nodes;
    readNodes->inactiveNodes = inactive48Nodes;
    readNodes->clusterNodes = cluster48Nodes;
    readNodes->startingNodes = starting48Nodes;
    readNodes->startedNodes = started48Nodes;
  }

  check_readnodes_reply(signal, refToNode(signal->getSendersBlockRef()),
                        GSN_READ_NODESCONF);
}

void Qmgr::execREAD_NODESREF(Signal *signal) {
  jamEntry();
  check_readnodes_reply(signal, refToNode(signal->getSendersBlockRef()),
                        GSN_READ_NODESREF);
}

/**
 * Heartbeat Inclusion Protocol Handling
 * -------------------------------------
 * The protocol to include our node in the heartbeat protocol starts when
 * we call execCM_INFOCONF. We start by opening communication to all nodes
 * in the cluster. When we start this protocol we don't know anything about
 * which nodes are up and running and we don't which node is currently the
 * president of the heartbeat protocol.
 *
 * For us to be successful with being included in the heartbeat protocol we
 * need to be connected to all nodes currently in the heartbeat protocol. It
 * is important to remember that QMGR sees a node as alive if it is included
 * in the heartbeat protocol. Higher level notions of aliveness is handled
 * primarily by the DBDIH block, but also to some extent by NDBCNTR.
 *
 * The protocol starts by the new node sending CM_REGREQ to all nodes it is
 * connected to. Only the president will respond to this message. We could
 * have a situation where there currently isn't a president chosen. In this
 * case an election is held whereby a new president is assigned. In the rest
 * of this comment we assume that a president already exists.
 *
 * So if we were connected to the president we will get a response to the
 * CM_REGREQ from the president with CM_REGCONF. The CM_REGCONF contains
 * the set of nodes currently included in the heartbeat protocol.
 *
 * The president will send in parallel to sending CM_REGCONF a CM_ADD(prepare)
 * message to all nodes included in the protocol.
 *
 * When receiving CM_REGCONF the new node will send CM_NODEINFOREQ with
 * information about version of the binary, number of LDM workers and
 * MySQL version of binary.
 *
 * The nodes already included in the heartbeat protocol will wait until it
 * receives both the CM_ADD(prepare) from the president and the
 * CM_NODEINFOREQ from the starting node. When it receives those two
 * messages it will send CM_ACKADD(prepare) to the president and
 * CM_NODEINFOCONF to the starting node with its own node information.
 *
 * When the president received CM_ACKADD(prepare) from all nodes included
 * in the heartbeat protocol then it sends CM_ADD(AddCommit) to all nodes
 * included in the heartbeat protocol.
 *
 * When the nodes receives CM_ADD(AddCommit) from the president then
 * they will enable communication to the new node and immediately start
 * sending heartbeats to the new node. They will also include the new
 * node in their view of the nodes included in the heartbeat protocol.
 * Next they will send CM_ACKADD(AddCommit) back to the president.
 *
 * When the president has received CM_ACKADD(AddCommit) from all nodes
 * included in the heartbeat protocol then it sends CM_ADD(CommitNew)
 * to the starting node.
 *
 * This is also the point where we report the node as included in the
 * heartbeat protocol to DBDIH as from here the rest of the protocol is
 * only about informing the new node about the outcome of inclusion
 * protocol. When we receive the response to this message the new node
 * can already have proceeded a bit into its restart.
 *
 * The starting node after receiving CM_REGCONF waits for all nodes
 * included in the heartbeat protocol to send CM_NODEINFOCONF and
 * also for receiving the CM_ADD(CommitNew) from the president. When
 * all this have been received the new nodes adds itself and all nodes
 * it have been informed about into its view of the nodes included in
 * the heartbeat protocol and enables communication to all other
 * nodes included therein. Finally it sends CM_ACKADD(CommitNew) to
 * the president.
 *
 * When the president has received CM_ACKADD(CommitNew) from the starting
 * node the inclusion protocol is completed and the president is ready
 * to receive a new node into the cluster.
 *
 * It is the responsibility of the starting nodes to retry after a failed
 * node inclusion, they will do so with 3 seconds delay. This means that
 * at most one node per 3 seconds will normally be added to the cluster.
 * So this phase of adding nodes to the cluster can add up to a little bit
 * more than a minute of delay in a large cluster starting up.
 *
 * We try to depict the above in a graph here as well:
 *
 * New node           Nodes included in the heartbeat protocol        President
 * ----------------------------------------------------------------------------
 * ----CM_REGREQ--------------------->>
 * ----CM_REGREQ---------------------------------------------------------->
 *
 * <----------------CM_REGCONF---------------------------------------------
 *                                   <<------CM_ADD(Prepare)---------------
 *
 * -----CM_NODEINFOREQ--------------->>
 *
 * Nodes included in heartbeat protocol can receive CM_ADD(Prepare) and
 * CM_NODEINFOREQ in any order.
 *
 * <<---CM_NODEINFOCONF-------------- --------CM_ACKADD(Prepare)--------->>
 *
 *                                   <<-------CM_ADD(AddCommit)------------
 *
 * Here nodes enables communication to new node and starts sending heartbeats
 *
 *                                   ---------CM_ACKADD(AddCommit)------->>
 *
 * Here we report to DBDIH about new node included in heartbeat protocol
 * in master node.
 *
 * <----CM_ADD(CommitNew)--------------------------------------------------
 *
 * Here new node enables communication to new nodes and starts sending
 * heartbeat messages.
 *
 * -----CM_ACKADD(CommitNew)---------------------------------------------->
 *
 * Here the president can complete the inclusion protocol and is ready to
 * receive new nodes into the heartbeat protocol.
 *
 * The new node sends CM_NODEINFOREQ only to the nodes it is connected to.
 * If it cannot connect to one of the nodes included in the heartbeat
 * protocol, that node never sends CM_ACKADD(Prepare), and the president
 * refuses every other new node while it waits. So the president
 * supervises the prepare phase: when it has not completed within
 * ZINCLUSION_TIME_LIMIT, the president aborts the inclusion
 * (regreqMasterTimeLimitLab):
 *
 * <----CM_ADD(Abort)---------------------------------------------------
 *                                   <<------CM_ADD(Abort)-----------------
 *
 * The nodes forget the new node. When the cluster has started, the new
 * node exits, its node restart fails. In a cluster start it stays
 * connected and goes back to sending CM_REGREQ, the president includes it
 * again when ZINCLUSION_RETRY_DELAY has passed. When that attempt is
 * aborted as well, the new node exits, its angel starts it again. A
 * cluster start goes on without it if the other nodes can restore all
 * data, else it completes once the new node or another node of its node
 * group can be included. Every CM_ACKADD carries the dynamic id of the
 * attempt, so that the president tells an acknowledgement of an aborted
 * attempt from one of the next attempt of the same node.
 *
 * A node that has not joined the cluster is allowed to fail. It has
 * joined when the president has started to commit its inclusion, from
 * then on its failure is a node failure as before. Before that, the
 * president aborts its inclusion when it disconnects, and the members
 * leave the decision to the president (lost_starting_node): members
 * deciding on their own could disagree whether it had joined
 * (bug#42422). A member that has not started does not exit when a node
 * that has not joined disconnects, and neither does a node that has not
 * joined either but is connected to the president or to another member
 * (start_survives_disconnect): it depends on the members only. A node
 * without a president is in the election, which counts the nodes it
 * hears from, and exits.
 *
 * A node that has joined but not started exits when a member disconnects.
 * So the president does not include a node while a member is leaving the
 * cluster (get_leaving_nodes): it answers CM_REGREQ with ZBUSY and the new
 * node asks again until the member is gone. When it is the president that
 * leaves, the new node goes on asking and the next president includes it.
 * In return DBDIH does not permit a graceful stop while the president is
 * including a node (is_including_node), nor while a node that has joined
 * is below the restart barrier.
 */
/*******************************/
/* CM_INFOCONF                */
/*******************************/
void Qmgr::execCM_INFOCONF(Signal *signal) {
  {
    char buf[NodeStartLog::BUF_SIZE];
    NodeStartLog::line(buf, sizeof(buf), NodeStartLog::NSL_JOIN, 1,
                       NodeState::ST_ILLEGAL_TYPE, "completed",
                       (Int64)c_nsl_join_timer.elapsed_sec(),
                       "newest GCI on disk: %u", c_start.m_latest_gci);
  }

  /**
   * Open communication to all DB nodes
   */
  signal->theData[0] = 0;  // no answer
  signal->theData[1] = 0;  // no id
  signal->theData[2] = NodeInfo::DB;
  sendSignal(TRPMAN_REF, GSN_OPEN_COMORD, signal, 3, JBB);

  cpresident = ZNIL;
  cpresidentAlive = ZFALSE;
  c_start_election_time = NdbTick_getCurrentTicks();

  signal->theData[0] = ZSTART_FAILURE_LIMIT;
  sendSignalWithDelay(reference(), GSN_CONTINUEB, signal, 3000, 1);

  cmInfoconf010Lab(signal);

  return;
}  // Qmgr::execCM_INFOCONF()

Uint32 g_start_type = 0;

extern NdbNodeBitmask g_nowait_nodes;
extern NodeBitmask g_not_active_nodes;

void Qmgr::cmInfoconf010Lab(Signal *signal) {
  /**
   * A new key per round, so that only the CONTINUEB of this round
   * continues the CM_REGREQ loop. One of an earlier loop can be pending
   * when the loop starts again after an aborted inclusion.
   */
  c_start.m_startKey++;
  c_start.m_startNode = getOwnNodeId();
  c_start.m_nodes.clearWaitingFor();
  c_start.m_gsn = GSN_CM_REGREQ;
  c_start.m_starting_nodes.clear();
  c_start.m_starting_nodes_w_log.clear();
  c_start.m_regReqReqSent = 0;
  c_start.m_regReqReqRecv = 0;
  c_start.m_skip_nodes = g_nowait_nodes;
  c_start.m_skip_nodes.bitAND(c_definedNodes);
  c_start.m_start_type = g_start_type;

  NodeRecPtr nodePtr;
  cnoOfNodes = 0;
  for (nodePtr.i = 1; nodePtr.i < MAX_NDB_NODES; nodePtr.i++) {
    jam();
    ptrAss(nodePtr, nodeRec);

    if (getNodeInfo(nodePtr.i).getType() != NodeInfo::DB) continue;

    c_start.m_nodes.setWaitingFor(nodePtr.i);
    cnoOfNodes++;

    if (!c_connectedNodes.get(nodePtr.i)) continue;

    sendCmRegReq(signal, nodePtr.i);
  }

  //----------------------------------------
  /* Wait for a while. When it returns    */
  /* we will check if we got any CM_REGREF*/
  /* or CM_REGREQ (lower nodeid than our  */
  /* own).                                */
  //----------------------------------------
  signal->theData[0] = ZREGREQ_TIMELIMIT;
  signal->theData[1] = c_start.m_startKey;
  signal->theData[2] = c_start.m_startNode;
  sendSignalWithDelay(QMGR_REF, GSN_CONTINUEB, signal, ZREGREQ_LOOP_DELAY, 3);

  creadyDistCom = ZTRUE;
  return;
}  // Qmgr::cmInfoconf010Lab()

void Qmgr::sendCmRegReq(Signal *signal, Uint32 nodeId) {
  CmRegReq *req = (CmRegReq *)&signal->theData[0];
  req->blockRef = reference();
  req->nodeId = getOwnNodeId();
  req->version = NDB_VERSION;
  req->mysql_version = NDB_MYSQL_VERSION_D;
  req->latest_gci = c_start.m_latest_gci;
  req->start_type = c_start.m_start_type;
  const Uint32 ref = calcQmgrBlockRef(nodeId);
  /**
   *  Clear the additional bits, see comment above CmRegReq::SignalLength
   *  in CmRegSignalData for details.
   */
  memset(req->unused_words, 0, sizeof(req->unused_words));
  sendSignal(ref, GSN_CM_REGREQ, signal, CmRegReq::SignalLength, JBB);
  DEB_STARTUP(("CM_REGREQ sent to node %u", nodeId));
  DEBUG_START(GSN_CM_REGREQ, nodeId, "");

  c_start.m_regReqReqSent++;
}

/*
4.4.11 CM_REGREQ */
/**--------------------------------------------------------------------------
 * If this signal is received someone tries to get registrated.
 * Only the president have the authority make decisions about new nodes,
 * so only a president or a node that claims to be the president may send a
 * reply to this signal.
 * This signal can occur any time after that STTOR was received.
 * CPRESIDENT:             Timelimit has expired and someone has
 *                         decided to enter the president role
 * CPRESIDENT_CANDIDATE:
 *     Assigned when we receive a CM_REGREF, if we got more than one REF
 *     then we always keep the lowest nodenumber.
 *     We accept this nodeno as president when our timelimit expires
 * We should consider the following cases:
 * 1- We are the president. If we are busy by adding new nodes to cluster,
 *    then we have to refuse this node to be added.
 *    The refused node will try in ZREFUSE_ADD_TIME seconds again.
 *    If we are not busy then we confirm
 *
 * 2- We know the president, we dont bother us about this REQ.
 *    The president has also got this REQ and will take care of it.
 *
 * 3- The president isn't known. An election is currently ongoing.
 *    This election will not be decided until all nodes in the cluster
 *    except those specifically in skip list has been started.
 *    The skip list comes from the startup parameter --nowait-nodes.
 *    So if no one knows the President it means that we are performing
 *    a cluster startup, either initial or a normal System restart of
 *    the cluster.
 *
 *    In this case we wait until all nodes except those in the skip list
 *    have sent CM_REGREQ to us. If this is the case the node with the
 *    lowest node id AND that can start from the highest GCI promotes itself
 *    to President. Since all nodes follow the same algorithm we are certain
 *    that this will bring us to a point where all nodes has the same node
 *    as President.
 *    In addition this election ensures that the President in QMGR is also
 *    selected as Master in NDBCNTR. It should not be possible that
 *    CNTR_START_REQ gets a response where the Master says that it isn't
 *    the master.
 *
 *     To ensure that the President is equal to the Master we send the
 *     start GCI a node can handle in CM_REGREQ. This enables us to elect
 *     a President that can also act as Master for NDBCNTR.
 *--------------------------------------------------------------------------*/
/*******************************/
/* CM_REGREQ                  */
/*******************************/
static int check_start_type(Uint32 starting, Uint32 own) {
  if (starting == (1 << NodeState::ST_INITIAL_START) &&
      ((own & (1 << NodeState::ST_INITIAL_START)) == 0)) {
    return 1;
  }
  return 0;
}

void Qmgr::execCM_REGREQ(Signal *signal) {
  DEBUG_START3(signal, "");

  NodeRecPtr addNodePtr;
  jamEntry();

  CmRegReq *const cmRegReq = (CmRegReq *)&signal->theData[0];
  const BlockReference Tblockref = cmRegReq->blockRef;
  const Uint32 startingVersion = cmRegReq->version;
  Uint32 startingMysqlVersion = cmRegReq->mysql_version;
  addNodePtr.i = cmRegReq->nodeId;
  Uint32 gci = 1;
  Uint32 start_type = ~0;

  if (cmRegReq->nodeId >= MAX_NDB_NODES) {
    jam();
    sendCmRegrefLab(signal, Tblockref, CmRegRef::ZNOT_IN_CFG, startingVersion);
    return;
  }

  if (!c_connectedNodes.get(cmRegReq->nodeId)) {
    jam();

    /**
     * With ndbmtd, there is a race condition such that
     *   CM_REGREQ can arrive prior to CONNECT_REP
     *   since CONNECT_REP is sent from CMVMI
     *
     * In such cases, ignore the CM_REGREQ which is safe
     *   as it will anyway be resent by starting node
     */
    g_eventLogger->info(
        "discarding CM_REGREQ from %u "
        "as we're not yet connected (ndbmtd: true)",
        cmRegReq->nodeId);

    return;
  }

  if (signal->getLength() == CmRegReq::SignalLength) {
    jam();
    gci = cmRegReq->latest_gci;
    start_type = cmRegReq->start_type;
  }

  if (creadyDistCom == ZFALSE) {
    jam();
    DEB_STARTUP(("Not ready for distributed communication yet"));
    /* NOT READY FOR DISTRIBUTED COMMUNICATION.*/
    return;
  }  // if

  if (!ndbCompatible_ndb_ndb(NDB_VERSION, startingVersion)) {
    jam();
    DEB_STARTUP(("Incompatible versions"));
    sendCmRegrefLab(signal, Tblockref, CmRegRef::ZINCOMPATIBLE_VERSION,
                    startingVersion);
    return;
  }

  if (!ndbd_upgrade_ok(startingVersion)) {
    jam();
    infoEvent("Connection from node %u refused as it's not ok to upgrade from",
              addNodePtr.i);
    sendCmRegrefLab(signal, Tblockref, CmRegRef::ZINCOMPATIBLE_VERSION,
                    startingVersion);
    return;
  }

  if (MAX_NODES > (OLD_MAX_NODES + 1)) {
    jam();
    if (!ndbd_support_2k_api_nodes(startingVersion)) {
      /**
       * If configuration contains nodes with high node ids we must have higher
       * requirements on the version used.
       */
      jam();
      sendCmRegrefLab(signal, Tblockref, CmRegRef::ZINCOMPATIBLE_VERSION,
                      startingVersion);
      return;
    }
  }

  if (MAX_NODES > (PREV_MAX_NODES + 1)) {
    jam();
    if (!ndbd_support_8k_api_nodes(startingVersion)) {
      /**
       * The configuration contains node ids above 2039 (the 8k tier).
       * Every joining data node must run a version supporting it.
       */
      jam();
      sendCmRegrefLab(signal, Tblockref, CmRegRef::ZINCOMPATIBLE_VERSION,
                      startingVersion);
      return;
    }
  }

  if (check_start_type(start_type, c_start.m_start_type)) {
    jam();
    DEB_STARTUP(("Incompatible start types"));
    sendCmRegrefLab(signal, Tblockref, CmRegRef::ZINCOMPATIBLE_START_TYPE,
                    startingVersion);
    return;
  }

  if (cpresident != getOwnNodeId()) {
    jam();

    if (cpresident == ZNIL) {
      /***
       * We don't know the president.
       * If the node to be added has lower node id
       * than it will be our president candidate. Set it as
       * candidate.
       */
      jam();
      if (gci != ZUNDEFINED_GCI_LIMIT &&
          (gci > c_start.m_president_candidate_gci ||
           (gci == c_start.m_president_candidate_gci &&
            addNodePtr.i < c_start.m_president_candidate))) {
        jam();
        c_start.m_president_candidate = addNodePtr.i;
        c_start.m_president_candidate_gci = gci;
        DEB_STARTUP(("President candidate: %u, gci: %u", addNodePtr.i, gci));
      }
      DEB_STARTUP(("Election error to %x", Tblockref));
      sendCmRegrefLab(signal, Tblockref, CmRegRef::ZELECTION, startingVersion);
      return;
    }

    /**
     * We are not the president.
     * We know the president.
     * President will answer.
     */
    DEB_STARTUP(("Not president error"));
    sendCmRegrefLab(signal, Tblockref, CmRegRef::ZNOT_PRESIDENT,
                    startingVersion);
    return;
  }  // if

  if (c_start.m_startNode != 0) {
    jam();
    /**
     * President busy by adding another node
     */
    DEB_STARTUP(("Busy president error"));
    sendCmRegrefLab(signal, Tblockref, CmRegRef::ZBUSY_PRESIDENT,
                    startingVersion);
    return;
  }

  if (c_aborted_inclusions.get(addNodePtr.i)) {
    /**
     * The inclusion of this node was aborted, see
     * regreqMasterTimeLimitLab. It waits ZINCLUSION_RETRY_DELAY, so that
     * the other starting nodes are included before a node that may still
     * lack connections is tried again. It is not kept out longer: a
     * cluster start that cannot complete without it would then never
     * complete, also once its connections are up.
     */
    const Uint64 elapsed =
        NdbTick_Elapsed(c_aborted_inclusion_time[addNodePtr.i],
                        NdbTick_getCurrentTicks())
            .milliSec();
    if (elapsed < ZINCLUSION_RETRY_DELAY) {
      jam();
      DEB_STARTUP(("Aborted inclusion, busy president error"));
      sendCmRegrefLab(signal, Tblockref, CmRegRef::ZBUSY, startingVersion);
      return;
    }
  }

  if (ctoStatus == Q_ACTIVE) {
    jam();
    /**
     * Active taking over as president
     */
    DEB_STARTUP(("President take over error"));
    sendCmRegrefLab(signal, Tblockref, CmRegRef::ZBUSY_TO_PRES,
                    startingVersion);
    return;
  }  // if

  if (getNodeInfo(addNodePtr.i).m_type != NodeInfo::DB) {
    jam();
    /**
     * The new node is not in config file
     */
    DEB_STARTUP(("Not in cfg error"));
    sendCmRegrefLab(signal, Tblockref, CmRegRef::ZNOT_IN_CFG, startingVersion);
    return;
  }

  if (getNodeState().getSingleUserMode()) {
    /**
     * The cluster is in single user mode.
     * Data node is not allowed to get added in the cluster
     * while in single user mode.
     */
    // handle rolling upgrade
    jam();
    DEB_STARTUP(("Single user mode error"));
    sendCmRegrefLab(signal, Tblockref, CmRegRef::ZSINGLE_USER_MODE,
                    startingVersion);
    return;
  }  // if

  ptrCheckGuard(addNodePtr, MAX_NDB_NODES, nodeRec);
  Phase phase = addNodePtr.p->phase;
  if (phase != ZINIT) {
    jam();
    QMGR_DEBUG("phase = " << phase);
    DEB_STARTUP(("Not dead error"));
    sendCmRegrefLab(signal, Tblockref, CmRegRef::ZNOT_DEAD, startingVersion);
    return;
  }

  const NdbNodeBitmask leavingNodes = get_leaving_nodes();
  if (!leavingNodes.isclear()) {
    jam();
    /**
     * The new node would exit when the leaving node disconnects, unless it
     * has reached the restart barrier by then. It waits outside the
     * cluster and asks again until the leaving node is gone.
     */
    if (!c_waits_for_leaving_nodes.get(addNodePtr.i)) {
      jam();
      c_waits_for_leaving_nodes.set(addNodePtr.i);
      infoEvent(
          "Node %u waits to join the cluster until node(s) %s have left it",
          addNodePtr.i, BaseString::getPrettyText(leavingNodes).c_str());
    }
    sendCmRegrefLab(signal, Tblockref, CmRegRef::ZBUSY, startingVersion);
    return;
  }
  c_waits_for_leaving_nodes.clear(addNodePtr.i);

  jam();
  /**
   * WE ARE PRESIDENT AND WE ARE NOT BUSY ADDING ANOTHER NODE.
   * WE WILL TAKE CARE OF THE INCLUSION OF THIS NODE INTO THE CLUSTER.
   * WE NEED TO START TIME SUPERVISION OF THIS. SINCE WE CANNOT STOP
   * TIMED SIGNAL IF THE INCLUSION IS INTERRUPTED WE IDENTIFY
   * EACH INCLUSION WITH A UNIQUE IDENTITY. THIS IS CHECKED WHEN
   * THE SIGNAL ARRIVES. IF IT HAS CHANGED THEN WE SIMPLY IGNORE
   * THE TIMED SIGNAL.
   */

  /**
   * Update start record
   */
  c_start.m_startKey++;
  c_start.m_startNode = addNodePtr.i;
  DEB_STARTUP(("Node %u is starting node", addNodePtr.i));

  /**
   * Assign dynamic id
   */
  UintR TdynId = (++c_maxDynamicId) & 0xFFFF;
  TdynId |= (addNodePtr.p->hbOrder << 16);
  setNodeInfo(addNodePtr.i).m_version = startingVersion;
  setNodeInfo(addNodePtr.i).m_mysql_version = startingMysqlVersion;
  recompute_version_info(NodeInfo::DB, startingVersion);
  addNodePtr.p->ndynamicId = TdynId;

  /**
   * Reply with CM_REGCONF
   */
  CmRegConf *const cmRegConf = (CmRegConf *)&signal->theData[0];
  cmRegConf->presidentBlockRef = reference();
  cmRegConf->presidentNodeId = getOwnNodeId();
  cmRegConf->presidentVersion = getNodeInfo(getOwnNodeId()).m_version;
  cmRegConf->presidentMysqlVersion =
      getNodeInfo(getOwnNodeId()).m_mysql_version;
  cmRegConf->dynamicId = TdynId;
  const Uint32 packed_nodebitmask_length =
      c_clusterNodes.getPackedLengthInWords();
#ifdef DEBUG_STARTUP
  {
    char node_mask[NdbNodeBitmask::TextLength + 1];
    c_clusterNodes.getText(node_mask);
    DEB_STARTUP(
        ("Sending CM_REGCONF from president, c_clusterNodes: %s", node_mask));
  }
#endif
  if (ndbd_send_node_bitmask_in_section(startingVersion)) {
    jam();
    // Send node bitmask in linear section.
    LinearSectionPtr lsptr[3];

    // 8192 is the size of signal->theData array.
    static_assert(CmRegConf::SignalLength_v1 + NdbNodeBitmask::Size <=
                  NDB_ARRAY_SIZE(signal->theData));
    c_clusterNodes.copyto(packed_nodebitmask_length,
                          &signal->theData[CmRegConf::SignalLength_v1]);
    lsptr[0].p = &signal->theData[CmRegConf::SignalLength_v1];
    lsptr[0].sz = packed_nodebitmask_length;

    DEB_STARTUP(("Sending CM_REGCONF to %x", Tblockref));
    sendSignal(Tblockref, GSN_CM_REGCONF, signal, CmRegConf::SignalLength, JBA,
               lsptr, 1);
  } else if (packed_nodebitmask_length <= NdbNodeBitmask48::Size) {
    jam();
    c_clusterNodes.copyto(NdbNodeBitmask48::Size, cmRegConf->allNdbNodes_v1);
    DEB_STARTUP(("2:Sending CM_REGCONF to %x", Tblockref));
    sendSignal(Tblockref, GSN_CM_REGCONF, signal, CmRegConf::SignalLength_v1,
               JBA);
  } else {
    infoEvent(
        "Connection from node %u refused as it does not support node "
        "bitmask in signal section.",
        addNodePtr.i);
    DEB_STARTUP(("Incompatible start types"));
    sendCmRegrefLab(signal, Tblockref, CmRegRef::ZINCOMPATIBLE_START_TYPE,
                    startingVersion);
  }
  DEBUG_START(GSN_CM_REGCONF, refToNode(Tblockref), "");

  /**
   * Send CmAdd to all nodes (including starting)
   */
  c_start.m_nodes = c_clusterNodes;
  c_start.m_nodes.setWaitingFor(addNodePtr.i);
  c_start.m_gsn = GSN_CM_ADD;

  NodeReceiverGroup rg(QMGR, c_start.m_nodes);
  CmAdd *const cmAdd = (CmAdd *)signal->getDataPtrSend();
  cmAdd->requestType = CmAdd::Prepare;
  cmAdd->startingNodeId = addNodePtr.i;
  cmAdd->startingVersion = startingVersion;
  cmAdd->startingMysqlVersion = startingMysqlVersion;
  sendSignal(rg, GSN_CM_ADD, signal, CmAdd::SignalLength, JBA);
  DEBUG_START2(GSN_CM_ADD, rg, "Prepare");

  /**
   * Set timer, see regreqMasterTimeLimitLab.
   */
  c_start.m_startNodeTime = NdbTick_getCurrentTicks();
  signal->theData[0] = ZREGREQ_MASTER_TIMELIMIT;
  signal->theData[1] = c_start.m_startKey;
  signal->theData[2] = c_start.m_startNode;
  sendSignalWithDelay(QMGR_REF, GSN_CONTINUEB, signal, 1000, 3);
  return;
}  // Qmgr::execCM_REGREQ()

void Qmgr::sendCmRegrefLab(Signal *signal, BlockReference TBRef,
                           CmRegRef::ErrorCode Terror,
                           Uint32 remote_node_version) {
  const Uint32 remoteNodeVersion = remote_node_version;

  CmRegRef *ref = (CmRegRef *)signal->getDataPtrSend();
  ref->blockRef = reference();
  ref->nodeId = getOwnNodeId();
  ref->errorCode = Terror;
  ref->presidentCandidate =
      (cpresident == ZNIL ? c_start.m_president_candidate : cpresident);
  ref->candidate_latest_gci = c_start.m_president_candidate_gci;
  ref->latest_gci = c_start.m_latest_gci;
  ref->start_type = c_start.m_start_type;
  Uint32 packed_nodebitmask_length =
      c_start.m_skip_nodes.getPackedLengthInWords();

  if (ndbd_send_node_bitmask_in_section(remoteNodeVersion)) {
    jam();
    // Send node bitmask in linear section.
    LinearSectionPtr lsptr[3];
    c_start.m_skip_nodes.copyto(packed_nodebitmask_length,
                                &signal->theData[CmRegRef::SignalLength_v1]);
    lsptr[0].p = &signal->theData[CmRegRef::SignalLength_v1];
    lsptr[0].sz = packed_nodebitmask_length;

    sendSignal(TBRef, GSN_CM_REGREF, signal, CmRegRef::SignalLength, JBB, lsptr,
               1);
  } else if (packed_nodebitmask_length <= NdbNodeBitmask48::Size) {
    jam();
    c_start.m_skip_nodes.copyto(NdbNodeBitmask48::Size, ref->skip_nodes_v1);
    sendSignal(TBRef, GSN_CM_REGREF, signal, CmRegRef::SignalLength_v1, JBB);
  } else {
    /**
     * Node bitmask cannot be sent to other node since it is longer
     * than two words. We crash if the error is not ZINCOMPATIBLE_VERSION
     * or ZINCOMPATIBLE_START_TYPE since other errors may change the state
     * of qmgr. Also, other errors require us to have the correct bitmask
     * for proper functioning.
     */
    ndbrequire((Terror == CmRegRef::ZINCOMPATIBLE_VERSION) ||
               (Terror == CmRegRef::ZINCOMPATIBLE_START_TYPE));
    memset(ref->skip_nodes_v1, 0, sizeof(ref->skip_nodes_v1));
    sendSignal(TBRef, GSN_CM_REGREF, signal, CmRegRef::SignalLength_v1, JBB);
  }
  DEBUG_START(GSN_CM_REGREF, refToNode(TBRef), "");
  return;
}  // Qmgr::sendCmRegrefLab()

/*
4.4.11 CM_REGCONF */
/**--------------------------------------------------------------------------
 * President gives permission to a node which wants to join the cluster.
 * The president will prepare the cluster that a new node will be added to
 * cluster. When the new node has set up all connections to the cluster,
 * the president will send commit to all clusternodes so the phase of the
 * new node can be changed to ZRUNNING.
 *--------------------------------------------------------------------------*/
/*******************************/
/* CM_REGCONF                 */
/*******************************/
void Qmgr::execCM_REGCONF(Signal *signal) {
  DEBUG_START3(signal, "");

  NodeRecPtr myNodePtr;
  NodeRecPtr nodePtr;
  jamEntry();

  CmRegConf *const cmRegConf = (CmRegConf *)&signal->theData[0];

  DEB_STARTUP(("Received CM_REGCONF"));
  NdbNodeBitmask allNdbNodes;
  if (signal->getNoOfSections() >= 1) {
    // copy node bitmask to cmRegConf->allNdbNodes from the signal section
    jam();
    ndbrequire(ndbd_send_node_bitmask_in_section(cmRegConf->presidentVersion));
    SectionHandle handle(this, signal);
    SegmentedSectionPtr ptr;
    ndbrequire(handle.getSection(ptr, 0));
    ndbrequire(ptr.sz <= NdbNodeBitmask::Size);
    copy(allNdbNodes.rep.data, ptr);
    releaseSections(handle);
  } else {
    allNdbNodes.assign(NdbNodeBitmask48::Size, cmRegConf->allNdbNodes_v1);
  }

  if (!ndbCompatible_ndb_ndb(NDB_VERSION, cmRegConf->presidentVersion)) {
    jam();
    char buf[128];
    BaseString::snprintf(buf, sizeof(buf),
                         "incompatible version own=0x%x other=0x%x, "
                         " shutting down",
                         NDB_VERSION, cmRegConf->presidentVersion);
    progError(__LINE__, NDBD_EXIT_UNSUPPORTED_VERSION, buf);
    return;
  }

  if (!ndbd_upgrade_ok(cmRegConf->presidentVersion)) {
    jam();
    char buf[128];
    BaseString::snprintf(buf, sizeof(buf),
                         "Not okay to upgrade from 0x%x, "
                         "shutting down",
                         cmRegConf->presidentVersion);
    progError(__LINE__, NDBD_EXIT_UNSUPPORTED_VERSION, buf);
    return;
  }

  myNodePtr.i = getOwnNodeId();
  ptrCheckGuard(myNodePtr, MAX_NDB_NODES, nodeRec);

  ndbrequire(c_start.m_gsn == GSN_CM_REGREQ);
  ndbrequire(myNodePtr.p->phase == ZSTARTING);

  /* Fail before we have joined, see start_survives_disconnect */
  CRASH_INSERTION(963);

  cpdistref = cmRegConf->presidentBlockRef;
  cpresident = cmRegConf->presidentNodeId;
  c_known_president = cpresident;
  UintR TdynamicId = cmRegConf->dynamicId;
  c_maxDynamicId = TdynamicId & 0xFFFF;
  c_clusterNodes.assign(allNdbNodes);

  myNodePtr.p->ndynamicId = TdynamicId;

  {
    char buf[NodeStartLog::BUF_SIZE];
    NodeStartLog::line(buf, sizeof(buf), NodeStartLog::NSL_JOIN, 2,
                       NodeState::ST_ILLEGAL_TYPE, "completed",
                       (Int64)c_nsl_join_timer.elapsed_sec(),
                       "president is node %u", cpresident);
  }

  // set own MT config here or in REF, and others in CM_NODEINFOREQ/CONF
  setNodeInfo(getOwnNodeId()).m_lqh_workers = globalData.ndbMtLqhWorkers;
  setNodeInfo(getOwnNodeId()).m_query_threads = globalData.ndbMtQueryWorkers;
  setNodeInfo(getOwnNodeId()).m_log_parts = globalData.ndbLogParts;

#ifdef DEBUG_STARTUP
  {
    char node_mask[NdbNodeBitmask::TextLength + 1];
    c_clusterNodes.getText(node_mask);
    DEB_STARTUP(("CM_REGCONF from president: %u, c_clusterNodes: %s",
                 cpresident, node_mask));
  }
#endif
  /*--------------------------------------------------------------*/
  // Send this as an EVENT REPORT to inform about hearing about
  // other NDB node proclaiming to be president.
  /*--------------------------------------------------------------*/
  signal->theData[0] = NDB_LE_CM_REGCONF;
  signal->theData[1] = getOwnNodeId();
  signal->theData[2] = cpresident;
  signal->theData[3] = TdynamicId;
  sendSignal(CMVMI_REF, GSN_EVENT_REP, signal, 4, JBB);

  for (nodePtr.i = 1; nodePtr.i < MAX_NDB_NODES; nodePtr.i++) {
    if (c_clusterNodes.get(nodePtr.i)) {
      jamLine(nodePtr.i);
      ptrAss(nodePtr, nodeRec);

      DEB_MULTI_TRP(("Node %u in ZRUNNING", nodePtr.i));
      ndbrequire(nodePtr.p->phase == ZINIT);
      nodePtr.p->phase = ZRUNNING;
      DEB_STARTUP(("phase(%u) = ZRUNNING", nodePtr.i));

      if (c_connectedNodes.get(nodePtr.i)) {
        jam();
        sendCmNodeInfoReq(signal, nodePtr.i, myNodePtr.p);
      }
    }
  }

  c_start.m_gsn = GSN_CM_NODEINFOREQ;
  c_start.m_nodes = c_clusterNodes;

  nsl_arm_join_tick(signal);

  if (ERROR_INSERTED(937)) {
    CLEAR_ERROR_INSERT_VALUE;
    signal->theData[0] = 9999;
    sendSignalWithDelay(CMVMI_REF, GSN_NDB_TAMPER, signal, 500, 1);
  }

  return;
}  // Qmgr::execCM_REGCONF()

void Qmgr::check_readnodes_reply(Signal *signal, Uint32 nodeId, Uint32 gsn) {
  NodeRecPtr myNodePtr;
  myNodePtr.i = getOwnNodeId();
  ptrCheckGuard(myNodePtr, MAX_NDB_NODES, nodeRec);

  NodeRecPtr nodePtr;
  nodePtr.i = nodeId;
  ptrCheckGuard(nodePtr, MAX_NDB_NODES, nodeRec);

  ndbrequire(c_readnodes_nodes.get(nodeId));
  ReadNodesConf *conf = (ReadNodesConf *)signal->getDataPtr();
  ReadNodesReq *req = (ReadNodesReq *)signal->getDataPtrSend();
  if (gsn == GSN_READ_NODESREF) {
    jam();
  retry:
    req->myRef = reference();
    req->myVersion = NDB_VERSION_D;
    sendSignal(calcQmgrBlockRef(nodeId), GSN_READ_NODESREQ, signal,
               ReadNodesReq::SignalLength, JBA);
    return;
  }

  if (conf->masterNodeId == ZNIL) {
    jam();
    goto retry;
  }

  Uint32 president = conf->masterNodeId;
  if (president == cpresident) {
    jam();
    c_readnodes_nodes.clear(nodeId);
    return;
  }

  char buf[255];
  BaseString::snprintf(buf, sizeof(buf),
                       "check StartPartialTimeout, "
                       "node %d thinks %d is president, "
                       "I think president is: %d",
                       nodeId, president, cpresident);

  g_eventLogger->info("%s", buf);
  CRASH_INSERTION(933);

  if (getNodeState().startLevel == NodeState::SL_STARTED) {
    jam();
    NdbNodeBitmask part = conf->clusterNodes;
    FailRep *rep = (FailRep *)signal->getDataPtrSend();
    rep->failCause = FailRep::ZPARTITIONED_CLUSTER;
    rep->partitioned.president = cpresident;
    memset(rep->partitioned.partition_v1, 0,
           sizeof(rep->partitioned.partition_v1));
    rep->partitioned.partitionFailSourceNodeId = getOwnNodeId();
    Uint32 ref = calcQmgrBlockRef(nodeId);
    Uint32 i = 0;
    /* Send source of event info if a node supports it */
    Uint32 length =
        FailRep::OrigSignalLength + FailRep::PartitionedExtraLength_v1;
    Uint32 packed_bitmask_length = c_clusterNodes.getPackedLengthInWords();

    while ((i = part.find(i + 1)) != NdbNodeBitmask::NotFound) {
      if (i == nodeId) continue;
      rep->failNodeId = i;
      if (ndbd_send_node_bitmask_in_section(
              getNodeInfo(refToNode(ref)).m_version)) {
        jam();
        // Send node bitmask in signal section.
        LinearSectionPtr lsptr[3];
        Uint32 *temp_buffer =
            &signal->theData[FailRep::SignalLength +
                             FailRep::PartitionedExtraLength_v1];
        c_clusterNodes.copyto(packed_bitmask_length, temp_buffer);
        lsptr[0].p = temp_buffer;
        lsptr[0].sz = c_clusterNodes.getPackedLengthInWords();
        sendSignal(ref, GSN_FAIL_REP, signal,
                   length + FailRep::SourceExtraLength, JBA, lsptr, 1);
      } else if (packed_bitmask_length <= 2) {
        jam();
        c_clusterNodes.copyto(NdbNodeBitmask48::Size,
                              rep->partitioned.partition_v1);
        sendSignal(ref, GSN_FAIL_REP, signal,
                   length + FailRep::SourceExtraLength, JBA);
      } else {
        ndbabort();
      }
    }
    rep->failNodeId = nodeId;

    if (ndbd_send_node_bitmask_in_section(
            getNodeInfo(refToNode(ref)).m_version)) {
      jam();
      // Send node bitmask in signal section.
      LinearSectionPtr lsptr[3];
      Uint32 *temp_buffer =
          &signal->theData[FailRep::SignalLength +
                           FailRep::PartitionedExtraLength_v1];
      c_clusterNodes.copyto(packed_bitmask_length, temp_buffer);
      lsptr[0].p = temp_buffer;
      lsptr[0].sz = c_clusterNodes.getPackedLengthInWords();
      // clear the unused bits
      memset(rep->partitioned.partition_v1, 0,
             sizeof(rep->partitioned.partition_v1));
      sendSignal(ref, GSN_FAIL_REP, signal, length + FailRep::SourceExtraLength,
                 JBA, lsptr, 1);
    } else if (packed_bitmask_length <= 2) {
      jam();
      sendSignal(ref, GSN_FAIL_REP, signal, length + FailRep::SourceExtraLength,
                 JBB);
    } else {
      ndbabort();
    }
    return;
  }

  CRASH_INSERTION(932);
  CRASH_INSERTION(938);

  progError(__LINE__, NDBD_EXIT_PARTITIONED_SHUTDOWN, buf);

  ndbabort();
}

void Qmgr::sendCmNodeInfoReq(Signal *signal, Uint32 nodeId,
                             const NodeRec *self) {
  if (ERROR_INSERTED(964)) {
    jam();
    /* As without connections, see regreqMasterTimeLimitLab */
    return;
  }
  CmNodeInfoReq *const req = (CmNodeInfoReq *)signal->getDataPtrSend();
  req->nodeId = getOwnNodeId();
  req->dynamicId = self->ndynamicId;
  req->version = getNodeInfo(getOwnNodeId()).m_version;
  req->mysql_version = getNodeInfo(getOwnNodeId()).m_mysql_version;
  req->lqh_workers = getNodeInfo(getOwnNodeId()).m_lqh_workers;
  req->query_threads = getNodeInfo(getOwnNodeId()).m_query_threads;
  req->log_parts = getNodeInfo(getOwnNodeId()).m_log_parts;
  const Uint32 ref = calcQmgrBlockRef(nodeId);
  sendSignal(ref, GSN_CM_NODEINFOREQ, signal, CmNodeInfoReq::SignalLength, JBB);
  DEBUG_START(GSN_CM_NODEINFOREQ, nodeId, "");
}

/*
4.4.11 CM_REGREF */
/**--------------------------------------------------------------------------
 * Only a president or a president candidate can refuse a node to get added to
 * the cluster.
 * Refuse reasons:
 * ZBUSY         We know that the sender is the president and we have to
 *               make a new CM_REGREQ.
 * ZNOT_IN_CFG   This node number is not specified in the configfile,
 *               SYSTEM ERROR
 * ZELECTION     Sender is a president candidate, his timelimit
 *               hasn't expired so maybe someone else will show up.
 *               Update the CPRESIDENT_CANDIDATE, then wait for our
 *               timelimit to expire.
 *---------------------------------------------------------------------------*/
/*******************************/
/* CM_REGREF                  */
/*******************************/
static const char *get_start_type_string(Uint32 st) {
  static char buf[256];

  if (st == 0) {
    return "<ANY>";
  } else {
    buf[0] = 0;
    for (Uint32 i = 0; i < NodeState::ST_ILLEGAL_TYPE; i++) {
      if (st & (1 << i)) {
        if (buf[0]) strcat(buf, "/");
        switch (i) {
          case NodeState::ST_INITIAL_START:
            strcat(buf, "inital start");
            break;
          case NodeState::ST_SYSTEM_RESTART:
            strcat(buf, "system restart");
            break;
          case NodeState::ST_NODE_RESTART:
            strcat(buf, "node restart");
            break;
          case NodeState::ST_INITIAL_NODE_RESTART:
            strcat(buf, "initial node restart");
            break;
        }
      }
    }
    return buf;
  }
}

void Qmgr::execCM_REGREF(Signal *signal) {
  jamEntry();

  CmRegRef *ref = (CmRegRef *)signal->getDataPtr();
  UintR TaddNodeno = ref->nodeId;
  ndbrequire(TaddNodeno < MAX_NDB_NODES);

  UintR TrefuseReason = ref->errorCode;
  Uint32 candidate = ref->presidentCandidate;
  Uint32 node_gci = 1;
  Uint32 candidate_gci = 1;
  Uint32 start_type = ~0;
  NdbNodeBitmask skip_nodes;
  DEBUG_START3(signal, TrefuseReason);

  ndbrequire(signal->getLength() >= CmRegRef::SignalLength);
  node_gci = ref->latest_gci;
  candidate_gci = ref->candidate_latest_gci;
  start_type = ref->start_type;

  // check if node bitmask is in signal section
  if (signal->getNoOfSections() >= 1) {
    jam();
    ndbrequire(signal->getLength() >= CmRegRef::SignalLength);
    SectionHandle handle(this, signal);
    SegmentedSectionPtr ptr;
    ndbrequire(handle.getSection(ptr, 0));

    ndbrequire(ptr.sz <= NdbNodeBitmask::Size);
    copy(skip_nodes.rep.data, ptr);
    releaseSections(handle);
  } else {
    skip_nodes.assign(NdbNodeBitmask48::Size, ref->skip_nodes_v1);
  }

  c_start.m_regReqReqRecv++;

  if (TaddNodeno != getOwnNodeId()) {
    /**
     * Remember the refusal for the [NODE-START] waiting report.
     * A node also sends CM_REGREQ to itself and answers itself with
     * ZELECTION as part of the election; that self-refusal carries
     * no diagnostic value, so only refusals from other nodes are
     * recorded.
     */
    c_nsl_last_regref_node = (Uint16)TaddNodeno;
    c_nsl_last_regref_code = TrefuseReason;
  }

  // Ignore block reference in data[0]

  if (candidate != c_start.m_president_candidate) {
    jam();
    c_start.m_regReqReqRecv = ~0;
  }

  c_start.m_starting_nodes.set(TaddNodeno);
  if (node_gci > ZUNDEFINED_GCI_LIMIT) {
    jam();
    c_start.m_starting_nodes_w_log.set(TaddNodeno);
  }
  c_start.m_node_gci[TaddNodeno] = node_gci;

  skip_nodes.bitAND(c_definedNodes);
  c_start.m_skip_nodes.bitOR(skip_nodes);

  // set own MT config here or in CONF, and others in CM_NODEINFOREQ/CONF
  setNodeInfo(getOwnNodeId()).m_lqh_workers = globalData.ndbMtLqhWorkers;
  setNodeInfo(getOwnNodeId()).m_query_threads = globalData.ndbMtQueryWorkers;
  setNodeInfo(getOwnNodeId()).m_log_parts = globalData.ndbLogParts;

  char buf[100];
  switch (TrefuseReason) {
    case CmRegRef::ZINCOMPATIBLE_VERSION:
      jam();
      progError(__LINE__, NDBD_EXIT_UNSUPPORTED_VERSION,
                "incompatible version, "
                "connection refused by running ndb node");
    case CmRegRef::ZINCOMPATIBLE_START_TYPE:
      jam();
      BaseString::snprintf(
          buf, sizeof(buf),
          "incompatible start type detected: node %d"
          " reports %s(%d) my start type: %s(%d)",
          TaddNodeno, get_start_type_string(start_type), start_type,
          get_start_type_string(c_start.m_start_type), c_start.m_start_type);
      progError(__LINE__, NDBD_EXIT_SR_RESTARTCONFLICT, buf);
      break;
    case CmRegRef::ZBUSY:
    case CmRegRef::ZBUSY_TO_PRES:
    case CmRegRef::ZBUSY_PRESIDENT:
      jam();
      cpresidentAlive = ZTRUE;
      /* The sender is the president, see start_survives_disconnect */
      c_known_president = candidate;
      c_known_members.set(TaddNodeno);
      signal->theData[3] = 0;
      break;
    case CmRegRef::ZNOT_IN_CFG:
      jam();
      progError(__LINE__, NDBD_EXIT_NODE_NOT_IN_CONFIG);
      break;
    case CmRegRef::ZNOT_DEAD:
      jam();
      progError(__LINE__, NDBD_EXIT_NODE_NOT_DEAD);
      break;
    case CmRegRef::ZSINGLE_USER_MODE:
      jam();
      progError(__LINE__, NDBD_EXIT_SINGLE_USER_MODE);
      break;
    /**
     * For generic refuse error.
     * e.g. in online upgrade, we can use this error code instead
     * of the incompatible error code.
     */
    case CmRegRef::ZGENERIC:
      jam();
      progError(__LINE__, NDBD_EXIT_GENERIC);
      break;
    case CmRegRef::ZELECTION:
      jam();
      if (candidate_gci != ZUNDEFINED_GCI_LIMIT &&
          (candidate_gci > c_start.m_president_candidate_gci ||
           (candidate_gci == c_start.m_president_candidate_gci &&
            candidate < c_start.m_president_candidate))) {
        jam();
        //----------------------------------------
        /* We may already have a candidate      */
        /* choose the lowest nodeno             */
        //----------------------------------------
        signal->theData[3] = 2;
        c_start.m_president_candidate = candidate;
        c_start.m_president_candidate_gci = candidate_gci;
        DEB_STARTUP(
            ("2:President candidate: %u, gci: %u", candidate, candidate_gci));
      } else {
        signal->theData[3] = 4;
      }  // if
      break;
    case CmRegRef::ZNOT_PRESIDENT:
      jam();
      cpresidentAlive = ZTRUE;
      /* The candidate is the president of the sender */
      c_known_president = candidate;
      c_known_members.set(TaddNodeno);
      signal->theData[3] = 3;
      break;
    default:
      jam();
      signal->theData[3] = 5;
      /*empty*/;
      break;
  }  // switch
  /*--------------------------------------------------------------*/
  // Send this as an EVENT REPORT to inform about hearing about
  // other NDB node proclaiming not to be president.
  /*--------------------------------------------------------------*/
  signal->theData[0] = NDB_LE_CM_REGREF;
  signal->theData[1] = getOwnNodeId();
  signal->theData[2] = TaddNodeno;
  //-----------------------------------------
  // signal->theData[3] filled in above
  //-----------------------------------------
  sendSignal(CMVMI_REF, GSN_EVENT_REP, signal, 4, JBB);

  if (cpresidentAlive == ZTRUE) {
    jam();
    QMGR_DEBUG("cpresidentAlive");
    return;
  }

  if (c_start.m_regReqReqSent != c_start.m_regReqReqRecv) {
    jam();
    QMGR_DEBUG(c_start.m_regReqReqSent << " != " << c_start.m_regReqReqRecv);
    return;
  }

  if (c_start.m_president_candidate != getOwnNodeId()) {
    jam();
    QMGR_DEBUG("i'm not the candidate");
    return;
  }

  /**
   * All connected nodes has agreed
   */
  if (check_startup(signal)) {
    jam();
    electionWon(signal);
  }

  return;
}  // Qmgr::execCM_REGREF()

/**
 * This function contains the logic to decide if we won the election.
 * A prerequisite to win an election is that no one is president and
 * that all nodes in the cluster have tried to register (except those
 * nodes in the skip list). We will wait for a time even for the skip
 * nodes. Each node has sent its starting GCI, so we can also ensure
 * that any node elected as President can also act as Master in NDBCNTR.
 */
Uint32 Qmgr::check_startup(Signal *signal) {
  const NDB_TICKS now = NdbTick_getCurrentTicks();
  const Uint64 elapsed = NdbTick_Elapsed(c_start_election_time, now).milliSec();
  const Uint64 partitionedTimeout =
      c_restartPartitionedTimeout == Uint32(~0)
          ? Uint32(~0)
          : (c_restartPartialTimeout + c_restartPartitionedTimeout);

  const bool no_nodegroup_active =
      (c_restartNoNodegroupTimeout != ~Uint32(0)) &&
      (!c_start.m_no_nodegroup_nodes.isclear());

  /**
   * First see if we should wait more...
   */
  NdbNodeBitmask tmp;
  tmp.bitOR(c_start.m_skip_nodes);
  tmp.bitOR(c_start.m_starting_nodes);

  NdbNodeBitmask wait;
  wait.assign(c_definedNodes);
  wait.bitANDC(tmp);

  Uint32 retVal = 0;
  Uint32 incompleteng = ABS_MAX_NDB_NODES;  // Illegal value
  NdbNodeBitmask report_mask;

  if ((c_start.m_latest_gci == 0) ||
      (c_start.m_start_type == (1 << NodeState::ST_INITIAL_START))) {
    if (tmp.equal(c_definedNodes)) {
      jam();
      signal->theData[1] = 0x8000;
      report_mask.assign(c_definedNodes);
      report_mask.bitANDC(c_start.m_starting_nodes);
      retVal = 1;
      goto start_report;
    } else if (no_nodegroup_active) {
      jam();
      if (elapsed < c_restartNoNodegroupTimeout) {
        jam();
        signal->theData[1] = 6;
        signal->theData[2] =
            Uint32((c_restartNoNodegroupTimeout - elapsed + 500) / 1000);
        report_mask.assign(wait);
        retVal = 0;
        goto start_report;
      }
      tmp.bitOR(c_start.m_no_nodegroup_nodes);
      if (tmp.equal(c_definedNodes)) {
        jam();
        signal->theData[1] = 0x8000;
        report_mask.assign(c_definedNodes);
        report_mask.bitANDC(c_start.m_starting_nodes);
        retVal = 1;
        goto start_report;
      } else {
        jam();
        signal->theData[1] = 1;
        signal->theData[2] = ~0;
        report_mask.assign(wait);
        retVal = 0;
        goto start_report;
      }
    } else {
      jam();
      signal->theData[1] = 1;
      signal->theData[2] = ~0;
      report_mask.assign(wait);
      retVal = 0;
      goto start_report;
    }
  }

  if (c_restartNoNodegroupTimeout != Uint32(~0) &&
      elapsed >= c_restartNoNodegroupTimeout) {
    jam();
    tmp.bitOR(c_start.m_no_nodegroup_nodes);
  }

  {
    jam();
    const bool all = c_start.m_starting_nodes.equal(c_definedNodes);
    CheckNodeGroups *sd = (CheckNodeGroups *)&signal->theData[0];

    {
      /**
       * Check for missing node group directly
       */
      NdbNodeBitmask check;
      check.assign(c_definedNodes);
      check.bitANDC(c_start.m_starting_nodes);      // Keep not connected nodes
      check.bitOR(c_start.m_starting_nodes_w_log);  // Add nodes with log

      sd->blockRef = reference();
      sd->requestType = CheckNodeGroups::Direct | CheckNodeGroups::ArbitCheck;
      sd->mask = check;
      EXECUTE_DIRECT(DBDIH, GSN_CHECKNODEGROUPSREQ, signal,
                     CheckNodeGroups::SignalLengthArbitCheckShort);

      if (sd->output == CheckNodeGroups::Lose) {
        jam();
        goto missing_nodegroup;
      }
    }

    jam();
    sd->blockRef = reference();
    sd->requestType = CheckNodeGroups::Direct | CheckNodeGroups::ArbitCheck;
    sd->mask = c_start.m_starting_nodes;
    EXECUTE_DIRECT(DBDIH, GSN_CHECKNODEGROUPSREQ, signal,
                   CheckNodeGroups::SignalLengthArbitCheckShort);

    const Uint32 result = sd->output;

    sd->blockRef = reference();
    sd->requestType = CheckNodeGroups::Direct | CheckNodeGroups::ArbitCheck;
    sd->mask = c_start.m_starting_nodes_w_log;
    EXECUTE_DIRECT(DBDIH, GSN_CHECKNODEGROUPSREQ, signal,
                   CheckNodeGroups::SignalLengthArbitCheckShort);

    const Uint32 result_w_log = sd->output;

    if (tmp.equal(c_definedNodes)) {
      /**
       * All nodes (wrt no-wait nodes) has connected...
       *   this means that we will now start or die
       */
      jam();
      switch (result_w_log) {
        case CheckNodeGroups::Lose: {
          jam();
          goto missing_nodegroup;
        }
        case CheckNodeGroups::Win: {
          jam();
          signal->theData[1] = all ? 0x8001 : 0x8002;
          report_mask.assign(c_definedNodes);
          report_mask.bitANDC(c_start.m_starting_nodes);
          retVal = 1;
          goto check_log;
        }
        case CheckNodeGroups::Partitioning: {
          jam();
          ndbrequire(result != CheckNodeGroups::Lose);
          signal->theData[1] =
              all ? 0x8001 : (result == CheckNodeGroups::Win ? 0x8002 : 0x8003);
          report_mask.assign(c_definedNodes);
          report_mask.bitANDC(c_start.m_starting_nodes);
          retVal = 1;
          goto check_log;
        }
        default: {
          ndbabort();
        }
      }
    }
    if (c_restartPartialTimeout == Uint32(~0) ||
        elapsed < c_restartPartialTimeout) {
      jam();

      signal->theData[1] = c_restartPartialTimeout == (Uint32)~0 ? 2 : 3;
      signal->theData[2] =
          c_restartPartialTimeout == Uint32(~0)
              ? Uint32(~0)
              : Uint32((c_restartPartialTimeout - elapsed + 500) / 1000);
      report_mask.assign(wait);
      retVal = 0;

      if (no_nodegroup_active && elapsed < c_restartNoNodegroupTimeout) {
        jam();
        signal->theData[1] = 7;
        signal->theData[2] =
            Uint32((c_restartNoNodegroupTimeout - elapsed + 500) / 1000);
      } else if (no_nodegroup_active &&
                 elapsed >= c_restartNoNodegroupTimeout) {
        jam();
        report_mask.bitANDC(c_start.m_no_nodegroup_nodes);
      }
      goto start_report;
    }

    /**
     * Start partial has passed...check for partitioning...
     */
    switch (result_w_log) {
      case CheckNodeGroups::Lose: {
        jam();
        goto missing_nodegroup;
      }
      case CheckNodeGroups::Partitioning: {
        jam();
        if (elapsed != Uint32(~0) && elapsed < partitionedTimeout &&
            result != CheckNodeGroups::Win) {
          jam();
          goto missinglog;
        }
      }
        [[fallthrough]];
      case CheckNodeGroups::Win: {
        jam();
        signal->theData[1] =
            all ? 0x8001 : (result == CheckNodeGroups::Win ? 0x8002 : 0x8003);
        report_mask.assign(c_definedNodes);
        report_mask.bitANDC(c_start.m_starting_nodes);
        retVal = 2;
        goto check_log;
      }
      default: {
        ndbabort();
      }
    }
  }

check_log:
  jam();
  {
    Uint32 save[1 + 1 * NdbNodeBitmask::Size];
    memcpy(save, signal->theData, sizeof(save));

    DihRestartReq *req = CAST_PTR(DihRestartReq, signal->getDataPtrSend());
    req->senderRef = 0;
    c_start.m_starting_nodes.copyto(NdbNodeBitmask::Size, req->nodemask);
    memcpy(req->node_gcis, c_start.m_node_gci, 4 * MAX_NDB_NODES);
    EXECUTE_DIRECT(DBDIH, GSN_DIH_RESTARTREQ, signal,
                   DihRestartReq::CheckLength);

    incompleteng = signal->theData[0];
    memcpy(signal->theData, save, sizeof(save));

    if (incompleteng != ABS_MAX_NDB_NODES) {
      jam();
      if (retVal == 1) {
        jam();
        goto incomplete_log;
      } else if (retVal == 2) {
        if (elapsed != Uint32(~0) && elapsed <= partitionedTimeout) {
          jam();
          goto missinglog;
        } else {
          goto incomplete_log;
        }
      }
      ndbabort();
    }
  }
  goto start_report;

missinglog:
  signal->theData[1] = c_restartPartitionedTimeout == Uint32(~0) ? 4 : 5;
  signal->theData[2] =
      partitionedTimeout == Uint32(~0)
          ? Uint32(~0)
          : Uint32((partitionedTimeout - elapsed + 500) / 1000);
  infoEvent("partitionedTimeout = %llu, elapsed = %llu", partitionedTimeout,
            elapsed);
  report_mask.assign(c_definedNodes);
  report_mask.bitANDC(c_start.m_starting_nodes);
  retVal = 0;
  goto start_report;

start_report:
  jam();
  {
    Uint32 sz = NdbNodeBitmask::Size;
    signal->theData[0] = NDB_LE_StartReport;
    signal->theData[3] = sz;
    Uint32 *ptr = signal->theData + 4;
    c_definedNodes.copyto(sz, ptr);
    ptr += sz;
    c_start.m_starting_nodes.copyto(sz, ptr);
    ptr += sz;
    c_start.m_skip_nodes.copyto(sz, ptr);
    ptr += sz;
    report_mask.copyto(sz, ptr);
    ptr += sz;
    c_start.m_no_nodegroup_nodes.copyto(sz, ptr);
    ptr += sz;
    LinearSectionPtr lsptr[3];
    lsptr[0].p = signal->theData;
    lsptr[0].sz = 4 + 5 * NdbNodeBitmask::Size;
    sendSignal(CMVMI_REF, GSN_EVENT_REP, signal, 1, JBB, lsptr, 1);
  }
  return retVal;

missing_nodegroup:
  jam();
  {
    const Uint32 extra = 100;
    char buf[2 * (NdbNodeBitmask::TextLength + 1) + extra];
    char mask1[NdbNodeBitmask::TextLength + 1];
    char mask2[NdbNodeBitmask::TextLength + 1];
    c_start.m_starting_nodes.getText(mask1);
    tmp.assign(c_start.m_starting_nodes);
    tmp.bitANDC(c_start.m_starting_nodes_w_log);
    tmp.getText(mask2);
    BaseString::snprintf(buf, sizeof(buf),
                         "Unable to start missing node group! "
                         " starting: %s (missing working fs for: %s)",
                         mask1, mask2);
    CRASH_INSERTION(944);
    progError(__LINE__, NDBD_EXIT_INSUFFICENT_NODES, buf);
    return 0;  // Deadcode
  }

incomplete_log:
  jam();
  {
    DihRestartReq *req = (DihRestartReq *)&signal->theData[0];
    for (Uint32 i = 0; i <= incompleteng; i++) {
      g_eventLogger->info("Node group GCI = %u for NG %u", req->node_gcis[i],
                          i);
    }
    for (Uint32 i = 1; i < MAX_NDB_NODES; i++) {
      if (c_start.m_node_gci[i] != 0) {
        g_eventLogger->info("Node GCI = %u for node %u", c_start.m_node_gci[i],
                            i);
      }
    }
    const Uint32 extra = 100;
    char buf[NdbNodeBitmask::TextLength + 1 + extra];
    char mask1[NdbNodeBitmask::TextLength + 1];
    c_start.m_starting_nodes.getText(mask1);
    BaseString::snprintf(buf, sizeof(buf),
                         "Incomplete log for node group: %d! "
                         " starting nodes: %s",
                         incompleteng, mask1);
    CRASH_INSERTION(944);
    progError(__LINE__, NDBD_EXIT_INSUFFICENT_NODES, buf);
    return 0;  // Deadcode
  }
}

void Qmgr::electionWon(Signal *signal) {
  NodeRecPtr myNodePtr;
  cpresident = getOwnNodeId(); /* This node becomes president. */
  myNodePtr.i = getOwnNodeId();
  ptrCheckGuard(myNodePtr, MAX_NDB_NODES, nodeRec);

  myNodePtr.p->phase = ZRUNNING;
  DEB_STARTUP(("phase(%u) = ZRUNNING", myNodePtr.i));
  DEB_MULTI_TRP(("Node %u in ZRUNNING, electionWon", myNodePtr.i));

  cpdistref = reference();
  cneighbourl = ZNIL;
  cneighbourh = ZNIL;
  myNodePtr.p->ndynamicId = 1 | (myNodePtr.p->hbOrder << 16);
  c_maxDynamicId = 1;
  c_clusterNodes.clear();
  c_clusterNodes.set(getOwnNodeId());

  cpresidentAlive = ZTRUE;
  NdbTick_Invalidate(&c_start_election_time);

  {
    char buf[NodeStartLog::BUF_SIZE];
    NodeStartLog::line(buf, sizeof(buf), NodeStartLog::NSL_JOIN, 2,
                       NodeState::ST_ILLEGAL_TYPE, "completed",
                       (Int64)c_nsl_join_timer.elapsed_sec(),
                       "won election, we are the president");
  }

  c_start.reset();

  signal->theData[0] = NDB_LE_CM_REGCONF;
  signal->theData[1] = getOwnNodeId();
  signal->theData[2] = cpresident;
  signal->theData[3] = myNodePtr.p->ndynamicId;
  sendSignal(CMVMI_REF, GSN_EVENT_REP, signal, 4, JBB);

  c_start.m_starting_nodes.clear(getOwnNodeId());
  if (c_start.m_starting_nodes.isclear()) {
    jam();
    sendSttorryLab(signal, true);
  } else {
    jam();
    /* Step 2 stays open until every co-starting node is included
       (execCM_ACKADD): give the wait a heartbeat. */
    nsl_arm_join_tick(signal);
  }
}

/*
4.4.11 CONTINUEB */
/*--------------------------------------------------------------------------*/
/*                                                                          */
/*--------------------------------------------------------------------------*/
/****************************>---------------------------------------------*/
/* CONTINUEB                 >        SENDER: Own block, Own node          */
/****************************>-------+INPUT : TCONTINUEB_TYPE              */
/*--------------------------------------------------------------*/
void Qmgr::regreqTimeLimitLab(Signal *signal) {
  if (cpresident == ZNIL) {
    if (c_start.m_president_candidate == ZNIL) {
      jam();
      c_start.m_president_candidate = getOwnNodeId();
    }

    if (c_nsl_join_timer.report_due(
            globalData.theNodeStartLogReportFrequency)) {
      jam();
      /**
       * Still no president after another CM_REGREQ round. Report why:
       * which data nodes have a transporter connection to us and the
       * last refusal received, so a hang here is diagnosable from the
       * node log.
       */
      NdbNodeBitmask connected;
      NdbNodeBitmask missing;
      for (Uint32 i = 1; i < MAX_NDB_NODES; i++) {
        if (!c_definedNodes.get(i) || i == getOwnNodeId()) continue;
        if (c_connectedNodes.get(i)) {
          connected.set(i);
        } else {
          missing.set(i);
        }
      }
      char connected_buf[256];
      char missing_buf[256];
      nsl_append_node_list(connected_buf, sizeof(connected_buf), connected);
      nsl_append_node_list(missing_buf, sizeof(missing_buf), missing);
      char detail[384];
      char state_buf[80];
      if (c_inclusion_aborted_by != 0) {
        BaseString::snprintf(state_buf, sizeof(state_buf),
                             "president node %u aborted our inclusion,"
                             " retrying",
                             c_inclusion_aborted_by);
      } else if (c_known_president != ZNIL) {
        BaseString::snprintf(state_buf, sizeof(state_buf),
                             "president node %u has not included us yet,"
                             " retrying",
                             c_known_president);
      } else {
        BaseString::snprintf(state_buf, sizeof(state_buf),
                             "no president elected");
      }
      const int pos = BaseString::snprintf(
          detail, sizeof(detail),
          "%s, connected data nodes [%s],"
          " not connected [%s]",
          state_buf, connected_buf, missing_buf);
      if (c_nsl_last_regref_node != 0 && pos > 0 &&
          (size_t)pos < sizeof(detail)) {
        BaseString::snprintf(detail + pos, sizeof(detail) - pos,
                             ", last refusal: node %u (%s)",
                             c_nsl_last_regref_node,
                             get_regref_cause_string(c_nsl_last_regref_code));
      }
      char buf[NodeStartLog::BUF_SIZE];
      NodeStartLog::line(buf, sizeof(buf), NodeStartLog::NSL_JOIN, 2,
                         NodeState::ST_ILLEGAL_TYPE, "waiting",
                         (Int64)c_nsl_join_timer.elapsed_sec(), "%s", detail);
      if (c_nsl_join_timer.escalate_due()) {
        jam();
        infoEvent("%s", buf);
      }
    }

    cmInfoconf010Lab(signal);
  }
}  // Qmgr::regreqTimelimitLab()

/**
 * Time supervision of the inclusion of a starting node, on the president.
 * execCM_REGREQ starts it when it accepts the node, it ends when every
 * node has prepared the inclusion (execCM_ACKADD takes a new start key)
 * or when the inclusion ends.
 *
 * A cluster node prepares the inclusion when it has received the
 * CM_NODEINFOREQ of the starting node, which the starting node sends over
 * its transporter connections. Without a connection to one cluster node
 * the starting node is thus never included, and while the president
 * waits for it every other starting node is refused with ZBUSY_PRESIDENT.
 * So after ZINCLUSION_TIME_LIMIT the president aborts the inclusion. It
 * does so also when the cluster start cannot complete without the node:
 * a node that cannot connect to every member cannot take part in the
 * start, and waiting for it would keep out the starting nodes that can.
 * NDBCNTR does not start a system restart that cannot restore all data.
 *
 * The president does not fail the starting node: a node that has not
 * started fails when another data node fails, so all starting nodes
 * would fail with it, also those that have joined. CM_ADD(Abort) instead
 * makes every node forget the starting node. In a node restart it then
 * exits, in a cluster start it asks to be included again, see
 * execCM_REGREQ for when it is, and exits at a second abort, see
 * cm_add_abort_starting_node.
 */
void Qmgr::regreqMasterTimeLimitLab(Signal *signal) {
  if (cpresident != getOwnNodeId() || c_start.m_gsn != GSN_CM_ADD) {
    jam();
    return;
  }

  const NDB_TICKS now = NdbTick_getCurrentTicks();
  if (NdbTick_Elapsed(c_start.m_startNodeTime, now).milliSec() <
      ZINCLUSION_TIME_LIMIT) {
    jam();
    signal->theData[0] = ZREGREQ_MASTER_TIMELIMIT;
    signal->theData[1] = c_start.m_startKey;
    signal->theData[2] = c_start.m_startNode;
    sendSignalWithDelay(QMGR_REF, GSN_CONTINUEB, signal, 1000, 3);
    return;
  }

  NodeRecPtr addNodePtr;
  addNodePtr.i = c_start.m_startNode;
  ptrCheckGuard(addNodePtr, MAX_NDB_NODES, nodeRec);

  /**
   * A cluster node that has not prepared the inclusion has not received
   * CM_NODEINFOREQ from the starting node. The starting node prepares it
   * when every cluster node has answered its CM_NODEINFOREQ.
   */
  NdbNodeBitmask unreached = c_start.m_nodes.getNodeBitmask();
  unreached.clear(addNodePtr.i);
  char what[300];
  if (unreached.isclear()) {
    BaseString::snprintf(what, sizeof(what),
                         "Node %u was not included in the cluster within"
                         " %u ms, it has not prepared its inclusion",
                         addNodePtr.i, ZINCLUSION_TIME_LIMIT);
  } else {
    BaseString::snprintf(what, sizeof(what),
                         "Node %u was not included in the cluster within"
                         " %u ms, its CM_NODEINFOREQ has not reached"
                         " node(s) %s, most likely it has no connection to"
                         " them",
                         addNodePtr.i, ZINCLUSION_TIME_LIMIT,
                         BaseString::getPrettyText(unreached).c_str());
  }

  if (!all_support_cm_add_abort(addNodePtr.i)) {
    jam();
    /* Keep waiting, report again after another ZINCLUSION_TIME_LIMIT */
    warningEvent("%s. Waiting for it, not all nodes can abort an inclusion",
                 what);
    c_start.m_startNodeTime = now;
    signal->theData[0] = ZREGREQ_MASTER_TIMELIMIT;
    signal->theData[1] = c_start.m_startKey;
    signal->theData[2] = c_start.m_startNode;
    sendSignalWithDelay(QMGR_REF, GSN_CONTINUEB, signal, 1000, 3);
    return;
  }

  char outcome[400];
  char reason[300];
  if (getNodeState().startLevel >= NodeState::SL_STARTED) {
    jam();
    BaseString::snprintf(outcome, sizeof(outcome),
                         "the cluster has started, its node restart fails");
  } else if (is_initial_start()) {
    jam();
    BaseString::snprintf(outcome, sizeof(outcome),
                         start_waits_for_node(addNodePtr.i)
                             ? "the initial start waits for it, it is not"
                               " in --nowait-nodes"
                             : "the initial start goes on without it, it is"
                               " in --nowait-nodes");
  } else if (check_start_without_node(signal, addNodePtr.i, reason,
                                      sizeof(reason))) {
    jam();
    BaseString::snprintf(outcome, sizeof(outcome),
                         "the cluster start goes on without it");
  } else {
    jam();
    BaseString::snprintf(outcome, sizeof(outcome),
                         "the cluster start cannot complete without it, %s",
                         reason);
  }
  if (getNodeState().startLevel < NodeState::SL_STARTED) {
    jam();
    const size_t len = strlen(outcome);
    BaseString::snprintf(outcome + len, sizeof(outcome) - len,
                         ", it can join again in %u ms",
                         ZINCLUSION_RETRY_DELAY);
  }
  warningEvent("%s. Aborting its inclusion, %s", what, outcome);
  abort_starting_node(signal, addNodePtr);
}

/**
 * Do the starting node and every cluster node support CM_ADD(Abort)?
 */
bool Qmgr::all_support_cm_add_abort(Uint32 startingNodeId) const {
  if (!ndbd_support_cm_add_abort(getNodeInfo(startingNodeId).m_version)) {
    return false;
  }
  for (Uint32 i = 1; i < MAX_NDB_NODES; i++) {
    if (c_clusterNodes.get(i) &&
        !ndbd_support_cm_add_abort(getNodeInfo(i).m_version)) {
      return false;
    }
  }
  return true;
}

/**
 * An initial start needs every data node that is not in --nowait-nodes,
 * as in the election (check_startup). The president aborts the inclusion
 * of such a node all the same, but the start keeps waiting for it.
 */
bool Qmgr::start_waits_for_node(Uint32 nodeId) const {
  return getNodeState().startLevel < NodeState::SL_STARTED &&
         is_initial_start() && !c_start.m_skip_nodes.get(nodeId);
}

bool Qmgr::is_initial_start() const {
  return c_start.m_latest_gci == 0 ||
         c_start.m_start_type == (1 << NodeState::ST_INITIAL_START);
}

/**
 * Can the other nodes of a system restart restore all data without the
 * starting node nodeId? As checked in the election (check_startup): no
 * node group without a node with a log, and the same GCI restorable in
 * every node group. Only for the log of an aborted inclusion, the
 * inclusion is aborted either way: NDBCNTR does not start a system
 * restart with a node group missing.
 */
bool Qmgr::check_start_without_node(Signal *signal, Uint32 nodeId,
                                    char *reason, size_t reason_len) {
  NdbNodeBitmask nodes = c_clusterNodes;
  nodes.bitOR(c_start.m_starting_nodes);
  nodes.clear(nodeId);
  nodes.bitAND(c_start.m_starting_nodes_w_log);

  CheckNodeGroups *sd = (CheckNodeGroups *)&signal->theData[0];
  sd->blockRef = reference();
  sd->requestType = CheckNodeGroups::Direct | CheckNodeGroups::ArbitCheck;
  sd->mask = nodes;
  EXECUTE_DIRECT(DBDIH, GSN_CHECKNODEGROUPSREQ, signal,
                 CheckNodeGroups::SignalLengthArbitCheckShort);
  if (sd->output == CheckNodeGroups::Lose) {
    jam();
    BaseString::snprintf(reason, reason_len,
                         "the other nodes with a log, %s, lack a node group",
                         BaseString::getPrettyText(nodes).c_str());
    return false;
  }

  DihRestartReq *req = CAST_PTR(DihRestartReq, signal->getDataPtrSend());
  req->senderRef = 0;
  nodes.copyto(NdbNodeBitmask::Size, req->nodemask);
  memcpy(req->node_gcis, c_start.m_node_gci, 4 * MAX_NDB_NODES);
  EXECUTE_DIRECT(DBDIH, GSN_DIH_RESTARTREQ, signal,
                 DihRestartReq::CheckLength);
  const Uint32 incompleteng = signal->theData[0];
  if (incompleteng != ABS_MAX_NDB_NODES) {
    jam();
    BaseString::snprintf(reason, reason_len,
                         "without it the nodes of node group %u cannot"
                         " restore the GCI of the other node groups",
                         incompleteng);
    return false;
  }
  return true;
}

/**
 * Abort the inclusion of the starting node, see regreqMasterTimeLimitLab.
 * Every node that got CM_ADD(Prepare) gets CM_ADD(Abort) and forgets the
 * node again, the starting node asks to be included again.
 */
void Qmgr::abort_starting_node(Signal *signal, NodeRecPtr addNodePtr) {
  const Uint32 nodeId = addNodePtr.i;
  NdbNodeBitmask receivers = c_clusterNodes;
  receivers.clear(getOwnNodeId());
  receivers.set(nodeId);

  CmAdd *const cmAdd = (CmAdd *)signal->getDataPtrSend();
  cmAdd->requestType = CmAdd::Abort;
  cmAdd->startingNodeId = nodeId;
  cmAdd->startingVersion = getNodeInfo(nodeId).m_version;
  cmAdd->startingMysqlVersion = getNodeInfo(nodeId).m_mysql_version;
  cmAdd->startingDynamicId = addNodePtr.p->ndynamicId;
  /* A node restart fails at once, see cm_add_abort_starting_node */
  cmAdd->startingNodeExits =
      (getNodeState().startLevel >= NodeState::SL_STARTED) ? 1 : 0;
  NodeReceiverGroup rg(QMGR, receivers);
  sendSignal(rg, GSN_CM_ADD, signal, CmAdd::AbortSignalLength, JBA);
  DEBUG_START2(GSN_CM_ADD, rg, "Abort");

  const bool start_waits = start_waits_for_node(nodeId);
  forget_aborted_inclusion(addNodePtr, cmAdd->startingDynamicId);
  c_start.reset();

  /**
   * The cluster start no longer waits for the node to be included
   * (execCM_ACKADD), unless it is an initial start that needs it.
   */
  if (c_start.m_starting_nodes.get(nodeId) && !start_waits) {
    jam();
    c_start.m_starting_nodes.clear(nodeId);
    if (c_start.m_starting_nodes.isclear()) {
      jam();
      sendSttorryLab(signal, true);
    }
  }
}

/**
 * The inclusion of the node was aborted: back to the state of a connected
 * node that is not being included, see execCONNECT_REP. The next attempt
 * sets the version again in CM_REGREQ and CM_NODEINFOREQ.
 */
void Qmgr::forget_aborted_inclusion(NodeRecPtr nodePtr, Uint32 dynamicId) {
  c_aborted_inclusions.set(nodePtr.i);
  c_aborted_inclusion_dynamic_id[nodePtr.i] = dynamicId;
  c_aborted_inclusion_time[nodePtr.i] = NdbTick_getCurrentTicks();
  if (nodePtr.p->phase == ZSTARTING || nodePtr.p->phase == ZINIT) {
    jam();
    nodePtr.p->phase = ZINIT;
    setNodeInfo(nodePtr.i).m_version = 0;
    setNodeInfo(nodePtr.i).m_mysql_version = 0;
    recompute_version_info(NodeInfo::DB);
  }
  /* In ZFAIL_CLOSING the failure handling of the node goes on */
}

/**---------------------------------------------------------------------------
 * The new node will take care of giving information about own node and ask
 * all other nodes for nodeinfo. The new node will use CM_NODEINFOREQ for
 * that purpose. When the setup of connections to all running, the president
 * will send a commit to all running nodes + the new node
 * INPUT: NODE_PTR1, must be set as ZNIL if we don't enter CONNECT_NODES)
 *                   from signal CM_NODEINFOCONF.
 *---------------------------------------------------------------------------*/
/*******************************/
/* CM_NODEINFOCONF            */
/*******************************/
void Qmgr::execCM_NODEINFOCONF(Signal *signal) {
  DEBUG_START3(signal, "");

  jamEntry();

  CmNodeInfoConf *const conf = (CmNodeInfoConf *)signal->getDataPtr();

  const Uint32 nodeId = conf->nodeId;
  const Uint32 dynamicId = conf->dynamicId;
  const Uint32 version = conf->version;
  Uint32 mysql_version = conf->mysql_version;
  Uint32 lqh_workers = conf->lqh_workers;
  Uint32 query_threads = conf->query_threads;
  Uint32 log_parts = conf->log_parts;
  if (signal->length() == CmNodeInfoConf::OldSignalLength) {
    query_threads = 0;
    log_parts = lqh_workers;
  }

  NodeRecPtr nodePtr;
  nodePtr.i = getOwnNodeId();
  ptrAss(nodePtr, nodeRec);
  if (c_inclusion_aborted_by != 0 &&
      (nodePtr.p->phase != ZSTARTING ||
       c_start.m_gsn != GSN_CM_NODEINFOREQ || nodeId >= MAX_NDB_NODES ||
       !c_start.m_nodes.isWaitingFor(nodeId))) {
    jam();
    /**
     * The answer to a CM_NODEINFOREQ of an inclusion attempt that the
     * president aborted, see cm_add_abort_starting_node.
     */
    g_eventLogger->info(
        "Ignoring CM_NODEINFOCONF from node %u of an aborted inclusion",
        nodeId);
    return;
  }
  ndbrequire(nodePtr.p->phase == ZSTARTING);
  ndbrequire(c_start.m_gsn == GSN_CM_NODEINFOREQ);
  c_start.m_nodes.clearWaitingFor(nodeId);

  /**
   * Update node info
   */
  NodeRecPtr replyNodePtr;
  replyNodePtr.i = nodeId;
  ptrCheckGuard(replyNodePtr, MAX_NDB_NODES, nodeRec);
  replyNodePtr.p->ndynamicId = dynamicId;
  replyNodePtr.p->blockRef = signal->getSendersBlockRef();
  setNodeInfo(replyNodePtr.i).m_version = version;
  setNodeInfo(replyNodePtr.i).m_mysql_version = mysql_version;
  setNodeInfo(replyNodePtr.i).m_lqh_workers = lqh_workers;
  setNodeInfo(replyNodePtr.i).m_query_threads = query_threads;
  setNodeInfo(replyNodePtr.i).m_log_parts = log_parts;

  recompute_version_info(NodeInfo::DB, version);

  if (!c_start.m_nodes.done()) {
    jam();
    return;
  }

  /**********************************************<*/
  /* Send an ack. back to the president.          */
  /* CM_ACKADD                                    */
  /* The new node has been registered by all      */
  /* running nodes and has stored nodeinfo about  */
  /* all running nodes. The new node has to wait  */
  /* for CM_ADD (commit) from president to become */
  /* a running node in the cluster.               */
  /**********************************************<*/
  sendCmAckAdd(signal, getOwnNodeId(), CmAdd::Prepare);
  return;
}  // Qmgr::execCM_NODEINFOCONF()

/**---------------------------------------------------------------------------
 * A new node sends nodeinfo about himself. The new node asks for
 * corresponding nodeinfo back in the  CM_NODEINFOCONF.
 *---------------------------------------------------------------------------*/
/*******************************/
/* CM_NODEINFOREQ             */
/*******************************/
void Qmgr::execCM_NODEINFOREQ(Signal *signal) {
  jamEntry();

  const Uint32 Tblockref = signal->getSendersBlockRef();
  const Uint32 sig_len = signal->length();

  NodeRecPtr nodePtr;
  nodePtr.i = getOwnNodeId();
  ptrAss(nodePtr, nodeRec);
  if (nodePtr.p->phase != ZRUNNING) {
    jam();
    signal->theData[0] = reference();
    signal->theData[1] = getOwnNodeId();
    signal->theData[2] = ZNOT_RUNNING;
    sendSignal(Tblockref, GSN_CM_NODEINFOREF, signal, 3, JBB);
    return;
  }

  NodeRecPtr addNodePtr;
  CmNodeInfoReq *const req = (CmNodeInfoReq *)signal->getDataPtr();
  addNodePtr.i = req->nodeId;
  ptrCheckGuard(addNodePtr, MAX_NDB_NODES, nodeRec);
  if (c_aborted_inclusions.get(addNodePtr.i) &&
      req->dynamicId == c_aborted_inclusion_dynamic_id[addNodePtr.i]) {
    jam();
    /**
     * Sent before the node learnt that the president aborted this
     * inclusion attempt (CM_ADD(Abort)), the next attempt has another
     * dynamic id. Taking it would prepare the next attempt too early.
     */
    g_eventLogger->info(
        "Ignoring CM_NODEINFOREQ from node %u of an aborted inclusion",
        addNodePtr.i);
    return;
  }
  addNodePtr.p->ndynamicId = req->dynamicId;
  addNodePtr.p->blockRef = signal->getSendersBlockRef();
  setNodeInfo(addNodePtr.i).m_version = req->version;

  Uint32 mysql_version = req->mysql_version;
  setNodeInfo(addNodePtr.i).m_mysql_version = mysql_version;

  Uint32 lqh_workers = req->lqh_workers;
  setNodeInfo(addNodePtr.i).m_lqh_workers = lqh_workers;

  Uint32 query_threads = req->query_threads;
  Uint32 log_parts = req->log_parts;
  if (sig_len == CmNodeInfoReq::OldSignalLength) {
    query_threads = 0;
    log_parts = lqh_workers;
  }
  setNodeInfo(addNodePtr.i).m_query_threads = query_threads;
  setNodeInfo(addNodePtr.i).m_log_parts = log_parts;

  c_maxDynamicId = req->dynamicId & 0xFFFF;

  cmAddPrepare(signal, addNodePtr, nodePtr.p);
}  // Qmgr::execCM_NODEINFOREQ()

void Qmgr::cmAddPrepare(Signal *signal, NodeRecPtr nodePtr,
                        const NodeRec *self) {
  jam();

  switch (nodePtr.p->phase) {
    case ZINIT:
      jam();
      nodePtr.p->phase = ZSTARTING;
      DEB_STARTUP(("2:phase(%u) = ZSTARTING", nodePtr.i));
      return;
    case ZFAIL_CLOSING:
      jam();

#if 1
      warningEvent(
          "Received request to incorporate node %u, "
          "while error handling has not yet completed",
          nodePtr.i);

      ndbrequire(getOwnNodeId() != cpresident);
      ndbrequire(signal->header.theVerId_signalNumber == GSN_CM_ADD);
      c_start.m_nodes.clearWaitingFor();
      c_start.m_nodes.setWaitingFor(nodePtr.i);
      c_start.m_gsn = GSN_CM_NODEINFOCONF;
#else
      warningEvent("Enabling communication to CM_ADD node %u state=%d",
                   nodePtr.i, nodePtr.p->phase);
      nodePtr.p->phase = ZSTARTING;
      nodePtr.p->failState = NORMAL;
      signal->theData[0] = 0;
      signal->theData[1] = nodePtr.i;
      sendSignal(TRPMAN_REF, GSN_OPEN_COMORD, signal, 2, JBB);
#endif
      return;
    case ZSTARTING:
      if (c_lost_starting_nodes.get(nodePtr.i)) {
        jam();
        /* It has disconnected, see lost_starting_node */
        return;
      }
      break;
    case ZRUNNING:
      ndbabort();
    case ZPREPARE_FAIL:
      ndbabort();
    case ZAPI_ACTIVATION_ONGOING:
      ndbabort();
    case ZAPI_ACTIVE:
      ndbabort();
    case ZAPI_INACTIVE:
      ndbabort();
  }

  sendCmAckAdd(signal, nodePtr.i, CmAdd::Prepare);
  sendApiVersionRep(signal, nodePtr);

  /* President have prepared us */
  CmNodeInfoConf *conf = (CmNodeInfoConf *)signal->getDataPtrSend();
  conf->nodeId = getOwnNodeId();
  conf->dynamicId = self->ndynamicId;
  conf->version = getNodeInfo(getOwnNodeId()).m_version;
  conf->mysql_version = getNodeInfo(getOwnNodeId()).m_mysql_version;
  conf->lqh_workers = getNodeInfo(getOwnNodeId()).m_lqh_workers;
  conf->query_threads = getNodeInfo(getOwnNodeId()).m_query_threads;
  conf->log_parts = getNodeInfo(getOwnNodeId()).m_log_parts;
  sendSignal(nodePtr.p->blockRef, GSN_CM_NODEINFOCONF, signal,
             CmNodeInfoConf::SignalLength, JBB);
  DEBUG_START(GSN_CM_NODEINFOCONF, refToNode(nodePtr.p->blockRef), "");
}

void Qmgr::sendApiVersionRep(Signal *signal, NodeRecPtr nodePtr) {
  {
    jam();
    Uint32 ref = calcQmgrBlockRef(nodePtr.i);
    for (Uint32 i = 1; i < MAX_NODES; i++) {
      jam();
      Uint32 version = getNodeInfo(i).m_version;
      Uint32 type = getNodeInfo(i).m_type;
      if (type != NodeInfo::DB && version) {
        jam();
        signal->theData[0] = i;
        signal->theData[1] = version;
        sendSignal(ref, GSN_NODE_VERSION_REP, signal, 2, JBB);
      }
    }
  }
}

void Qmgr::sendCmAckAdd(Signal *signal, Uint32 nodeId,
                        CmAdd::RequestType type) {
  NodeRecPtr startingNodePtr;
  startingNodePtr.i = nodeId;
  ptrCheckGuard(startingNodePtr, MAX_NDB_NODES, nodeRec);

  CmAckAdd *cmAckAdd = (CmAckAdd *)signal->getDataPtrSend();
  cmAckAdd->requestType = type;
  cmAckAdd->startingNodeId = nodeId;
  cmAckAdd->senderNodeId = getOwnNodeId();
  /**
   * The dynamic id of this inclusion attempt: the starting node has it
   * from CM_REGCONF, the other nodes from its CM_NODEINFOREQ, which
   * comes before any acknowledgement of the attempt.
   */
  cmAckAdd->startingDynamicId = startingNodePtr.p->ndynamicId;
  sendSignal(cpdistref, GSN_CM_ACKADD, signal, CmAckAdd::SignalLength, JBA);
  DEBUG_START(GSN_CM_ACKADD, cpresident, "");

  switch (type) {
    case CmAdd::Prepare:
      return;
    case CmAdd::AddCommit:
    case CmAdd::CommitNew:
      break;
    case CmAdd::Abort:
      ndbabort();
  }

  signal->theData[0] = nodeId;
  EXECUTE_DIRECT(NDBCNTR, GSN_CM_ADD_REP, signal, 1);
  jamEntry();
}

/*
4.4.11 CM_ADD */
/**--------------------------------------------------------------------------
 * Prepare a running node to add a new node to the cluster. The running node
 * will change phase of the new node from ZINIT to ZWAITING. The running node
 * will also mark that we have received a prepare. When the new node has sent
 * us nodeinfo we can send an acknowledgement back to the president. When all
 * running nodes has acknowledged the new node, the president will send a
 * commit and we can change phase of the new node to ZRUNNING. The president
 * will also send CM_ADD to himself.
 *---------------------------------------------------------------------------*/
/*******************************/
/* CM_ADD                     */
/*******************************/
void Qmgr::execCM_ADD(Signal *signal) {
  NodeRecPtr addNodePtr;
  jamEntry();

  NodeRecPtr nodePtr;
  nodePtr.i = getOwnNodeId();
  ptrCheckGuard(nodePtr, MAX_NDB_NODES, nodeRec);

  CRASH_INSERTION(940);

  CmAdd *const cmAdd = (CmAdd *)signal->getDataPtr();
  const CmAdd::RequestType type = (CmAdd::RequestType)cmAdd->requestType;
  addNodePtr.i = cmAdd->startingNodeId;
  // const Uint32 startingVersion = cmAdd->startingVersion;
  ptrCheckGuard(addNodePtr, MAX_NDB_NODES, nodeRec);

  DEBUG_START3(signal, type);

  if (type == CmAdd::Abort &&
      (refToNode(signal->getSendersBlockRef()) != cpresident ||
       signal->getLength() < CmAdd::OldAbortSignalLength)) {
    jam();
    g_eventLogger->warning(
        "Ignoring CM_ADD(Abort) of node %u from node %u, length %u, the"
        " president is node %u",
        addNodePtr.i, refToNode(signal->getSendersBlockRef()),
        signal->getLength(), cpresident);
    return;
  }

  if (nodePtr.p->phase == ZSTARTING) {
    jam();
    /**
     * We are joining...
     */
    ndbrequire(addNodePtr.i == nodePtr.i);
    switch (type) {
      case CmAdd::Prepare:
        ndbrequire(c_start.m_gsn == GSN_CM_NODEINFOREQ);
        /**
         * Wait for CM_NODEINFO_CONF
         */
        return;
      case CmAdd::CommitNew:
        /**
         * Tata. we're in the cluster
         */
        joinedCluster(signal, addNodePtr);
        return;
      case CmAdd::Abort:
        jam();
        cm_add_abort_starting_node(signal);
        return;
      case CmAdd::AddCommit:
        ndbabort();
    }
  }

  switch (type) {
    case CmAdd::Prepare:
      cmAddPrepare(signal, addNodePtr, nodePtr.p);
      break;
    case CmAdd::Abort: {
      jam();
      /**
       * The president gave up including the node before it was committed,
       * see regreqMasterTimeLimitLab. Forget it again, cmAddPrepare may
       * also wait for the node to connect (GSN_CM_NODEINFOCONF).
       */
      if (addNodePtr.p->phase == ZRUNNING) {
        jam();
        g_eventLogger->warning(
            "Ignoring CM_ADD(Abort) of node %u from president node %u,"
            " the node is already a member",
            addNodePtr.i, cpresident);
        break;
      }
      if (c_start.m_gsn == GSN_CM_NODEINFOCONF &&
          c_start.m_nodes.isWaitingFor(addNodePtr.i)) {
        jam();
        c_start.m_gsn = RNIL;
        c_start.m_nodes.clearWaitingFor();
      }
      forget_aborted_inclusion(addNodePtr, cmAdd->startingDynamicId);
      g_eventLogger->info(
          "President node %u aborted the inclusion of node %u in the"
          " cluster",
          cpresident, addNodePtr.i);
      if (c_lost_starting_nodes.get(addNodePtr.i)) {
        jam();
        /* Now in ZINIT, see lost_starting_node */
        c_lost_starting_nodes.clear(addNodePtr.i);
        node_failed(signal, addNodePtr.i);
      }
      break;
    }
    case CmAdd::AddCommit: {
      jam();
      CRASH_INSERTION(962);
      ndbrequire(addNodePtr.p->phase == ZSTARTING);
      addNodePtr.p->phase = ZRUNNING;
      DEB_STARTUP(("2:phase(%u) = ZRUNNING", addNodePtr.i));
      DEB_MULTI_TRP(("Node %u in ZRUNNING, AddCommit", addNodePtr.i));
      m_connectivity_check.reportNodeConnect(addNodePtr.i);
      set_hb_count(addNodePtr.i) = 0;
      c_clusterNodes.set(addNodePtr.i);
      findNeighbours(signal, __LINE__);
      g_eventLogger->info("Node %u joined cluster.  Members : %s", addNodePtr.i,
                          BaseString::getPrettyText(c_clusterNodes).c_str());
      /**
       * SEND A HEARTBEAT IMMEDIATELY TO DECREASE THE RISK THAT WE MISS EARLY
       * HEARTBEATS.
       */
      sendHeartbeat(signal);
      hb_send_timer.reset(NdbTick_getCurrentTicks());

      /**
       *  ENABLE COMMUNICATION WITH ALL BLOCKS WITH THE NEWLY ADDED NODE
       */
      EnableComReq *enableComReq = (EnableComReq *)signal->getDataPtrSend();
      enableComReq->m_senderRef = reference();
      enableComReq->m_senderData = ENABLE_COM_CM_ADD_COMMIT;
      enableComReq->m_enableNodeId = addNodePtr.i;
      enableComReq->m_dbHbSender = cneighbourl;
      enableComReq->m_heartbeatInterval = hb_check_timer.getDelay();
      sendSignal(TRPMAN_REF, GSN_ENABLE_COMREQ, signal,
                 EnableComReq::SignalLength, JBB);
      break;
    }
    case CmAdd::CommitNew:
      jam();
      ndbabort();
  }

}  // Qmgr::execCM_ADD()

/**
 * The president aborted our inclusion, see regreqMasterTimeLimitLab: some
 * cluster nodes have not got our CM_NODEINFOREQ, most likely since we
 * have no connection to them. Forget the cluster nodes of CM_REGCONF and
 * ask to be included again as before CM_REGCONF. The president refuses
 * for ZINCLUSION_RETRY_DELAY, see execCM_REGREQ. A cluster start may go
 * on without us meanwhile, we then join in a node restart.
 *
 * In a cluster start we exit when the president aborts our inclusion a
 * second time, our angel starts us again. Retrying once copes with
 * connections that were not up yet, and exiting at once would have the
 * nodes of the cluster start restart. Retrying for ever in this process
 * would not help a node that still cannot reach a member, the restart
 * starts its connections from scratch. When the cluster has started, the
 * president tells us to exit at once: our node restart fails, the
 * cluster runs without us. The members survive our exit since we have
 * not joined, see start_survives_disconnect.
 *
 * Answers to our CM_NODEINFOREQ can still arrive, execCM_NODEINFOCONF
 * ignores them.
 */
void Qmgr::cm_add_abort_starting_node(Signal *signal) {
  if (c_start.m_gsn != GSN_CM_NODEINFOREQ) {
    jam();
    g_eventLogger->warning(
        "Ignoring CM_ADD(Abort) from president node %u, our inclusion is"
        " not being prepared",
        cpresident);
    return;
  }
  const CmAdd *const cmAdd = (const CmAdd *)signal->getDataPtr();
  const bool node_restart = signal->getLength() >= CmAdd::AbortSignalLength &&
                            cmAdd->startingNodeExits != 0;

  const NdbNodeBitmask unanswered = c_start.m_nodes.getNodeBitmask();
  NdbNodeBitmask unconnected;
  for (Uint32 i = 1; i < MAX_NDB_NODES; i++) {
    if (unanswered.get(i) && !c_connectedNodes.get(i)) {
      unconnected.set(i);
    }
  }
  char buf[300];
  BaseString::snprintf(
      buf, sizeof(buf),
      "President node %u aborted our inclusion in the cluster, nodes %s"
      " have not answered our CM_NODEINFOREQ, we have no connection to"
      " node(s) %s",
      cpresident, BaseString::getPrettyText(unanswered).c_str(),
      unconnected.isclear() ? "-"
                            : BaseString::getPrettyText(unconnected).c_str());
  if (node_restart || c_inclusion_aborted_by != 0) {
    jam();
    /* See the comment above */
    char exit_buf[400];
    BaseString::snprintf(exit_buf, sizeof(exit_buf), "%s. %s, this node exits",
                         buf,
                         node_restart
                             ? "The cluster has started, our node restart"
                               " fails"
                             : "It did so also before");
    g_eventLogger->warning("%s", exit_buf);
    progError(__LINE__, NDBD_EXIT_CONNECTION_SETUP_FAILED, exit_buf);
  }
  warningEvent("%s. We ask to be included once more", buf);

  NodeRecPtr nodePtr;
  for (nodePtr.i = 1; nodePtr.i < MAX_NDB_NODES; nodePtr.i++) {
    if (!c_clusterNodes.get(nodePtr.i)) continue;
    ptrAss(nodePtr, nodeRec);
    if (nodePtr.p->phase == ZRUNNING) {
      jamLine(nodePtr.i);
      nodePtr.p->phase = ZINIT;
    }
  }
  c_clusterNodes.clear();
  c_inclusion_aborted_by = cpresident;
  c_known_president = cpresident;
  cpresident = ZNIL;
  /* A president exists, take no part in an election */
  cpresidentAlive = ZTRUE;
  cmInfoconf010Lab(signal);
}

void Qmgr::handleEnableComAddCommit(Signal *signal, Uint32 node) {
  sendCmAckAdd(signal, node, CmAdd::AddCommit);
  if (getOwnNodeId() != cpresident) {
    jam();
    c_start.reset();
  }
  if (c_lost_starting_nodes.get(node)) {
    jam();
    /**
     * It disconnected before the president committed its inclusion, see
     * lost_starting_node. It has joined, so it fails as a member.
     */
    c_lost_starting_nodes.clear(node);
    node_failed(signal, node);
  }
}

void Qmgr::execENABLE_COMCONF(Signal *signal) {
  const EnableComConf *enableComConf =
      (const EnableComConf *)signal->getDataPtr();
  Uint32 state = enableComConf->m_senderData;
  Uint32 node = enableComConf->m_enableNodeId;

  jamEntry();

  switch (state) {
    case ENABLE_COM_CM_ADD_COMMIT:
      jam();
      /* Only exactly one node possible here. */
      handleEnableComAddCommit(signal, node);
      break;

    case ENABLE_COM_CM_COMMIT_NEW:
      jam();
      handleEnableComCommitNew(signal);
      break;

    case ENABLE_COM_API_REGREQ:
      jam();
      /* Only exactly one node possible here. */
      handleEnableComApiRegreq(signal, node);
      break;

    default:
      jam();
      ndbabort();
  }
}

void Qmgr::joinedCluster(Signal *signal, NodeRecPtr nodePtr) {
  /**
   * WE HAVE BEEN INCLUDED IN THE CLUSTER WE CAN START BEING PART OF THE
   * HEARTBEAT PROTOCOL AND WE WILL ALSO ENABLE COMMUNICATION WITH ALL
   * NODES IN THE CLUSTER.
   */
  DEB_MULTI_TRP(("Node %u in ZRUNNING, AddCommit", nodePtr.i));
  nodePtr.p->phase = ZRUNNING;
  DEB_STARTUP(("3:phase(%u) = ZRUNNING", nodePtr.i));
  set_hb_count(nodePtr.i) = 0;
  findNeighbours(signal, __LINE__);
  c_clusterNodes.set(nodePtr.i);
  c_start.reset();
  g_eventLogger->info("Joined cluster.  Members : %s",
                      BaseString::getPrettyText(c_clusterNodes).c_str());

  /**
   * SEND A HEARTBEAT IMMEDIATELY TO DECREASE THE RISK
   * THAT WE MISS EARLY HEARTBEATS.
   */
  sendHeartbeat(signal);
  hb_send_timer.reset(NdbTick_getCurrentTicks());

  /**
   * ENABLE COMMUNICATION WITH ALL BLOCKS IN THE CURRENT CLUSTER AND SET
   * THE NODES IN THE CLUSTER TO BE RUNNING.
   */
  EnableComReq *enableComReq = (EnableComReq *)signal->getDataPtrSend();
  enableComReq->m_senderRef = reference();
  enableComReq->m_senderData = ENABLE_COM_CM_COMMIT_NEW;
  enableComReq->m_enableNodeId = 0;
  enableComReq->m_dbHbSender = cneighbourl;
  /*
   * Same DB heartbeat interval applies to all data nodes in m_nodeIds.
   * TRPMAN only uses it for the current DB heartbeat sender transporter.
   */
  enableComReq->m_heartbeatInterval = hb_check_timer.getDelay();
  enableComReq->m_nodeIds.clear();
  jam();
  for (nodePtr.i = 1; nodePtr.i < MAX_NDB_NODES; nodePtr.i++) {
    ptrAss(nodePtr, nodeRec);
    if ((nodePtr.p->phase == ZRUNNING) && (nodePtr.i != getOwnNodeId())) {
      /*-------------------------------------------------------------------*/
      // Enable full communication to all other nodes. Not really necessary
      // to open communication to ourself.
      /*-------------------------------------------------------------------*/
      jamLine(nodePtr.i);
      ndbrequire(getNodeInfo(nodePtr.i).m_type == NodeInfo::DB);
      enableComReq->m_nodeIds.set(nodePtr.i);
    }  // if
  }    // for

  if (!enableComReq->m_nodeIds.isclear()) {
    jam();
    LinearSectionPtr lsptr[3];
    lsptr[0].p = enableComReq->m_nodeIds.rep.data;
    lsptr[0].sz = enableComReq->m_nodeIds.getPackedLengthInWords();
    sendSignal(TRPMAN_REF, GSN_ENABLE_COMREQ, signal,
               EnableComReq::SignalLength, JBB, lsptr, 1);
  } else {
    handleEnableComCommitNew(signal);
  }
}

void Qmgr::handleEnableComCommitNew(Signal *signal) {
  sendSttorryLab(signal, true);

  sendCmAckAdd(signal, getOwnNodeId(), CmAdd::CommitNew);
}

/*  4.10.7 CM_ACKADD        - PRESIDENT IS RECEIVER -       */
/*---------------------------------------------------------------------------*/
/* Entry point for an ack add signal.
 * The TTYPE defines if it is a prepare or a commit.                         */
/*---------------------------------------------------------------------------*/
void Qmgr::execCM_ACKADD(Signal *signal) {
  NodeRecPtr addNodePtr;
  NodeRecPtr senderNodePtr;
  jamEntry();

  CmAckAdd *const cmAckAdd = (CmAckAdd *)signal->getDataPtr();
  const CmAdd::RequestType type = (CmAdd::RequestType)cmAckAdd->requestType;
  addNodePtr.i = cmAckAdd->startingNodeId;
  senderNodePtr.i = cmAckAdd->senderNodeId;

  DEBUG_START3(signal, type);

  if (cpresident != getOwnNodeId()) {
    jam();
    /*-----------------------------------------------------------------------*/
    /* IF WE ARE NOT PRESIDENT THEN WE SHOULD NOT RECEIVE THIS MESSAGE.      */
    /*------------------------------------------------------------_----------*/
    warningEvent("Received CM_ACKADD from %d president=%d", senderNodePtr.i,
                 cpresident);
    return;
  }  // if

  if (addNodePtr.i != c_start.m_startNode) {
    jam();
    /*----------------------------------------------------------------------*/
    /* THIS IS NOT THE STARTING NODE. WE ARE ACTIVE NOW WITH ANOTHER START. */
    /*----------------------------------------------------------------------*/
    warningEvent("Received CM_ACKADD from %d with startNode=%d != own %d",
                 senderNodePtr.i, addNodePtr.i, c_start.m_startNode);
    return;
  }  // if

  ptrCheckGuard(addNodePtr, MAX_NDB_NODES, nodeRec);
  if (signal->getLength() >= CmAckAdd::SignalLength &&
      cmAckAdd->startingDynamicId != addNodePtr.p->ndynamicId) {
    jam();
    /**
     * An acknowledgement of an earlier attempt to include the same node,
     * one we aborted (regreqMasterTimeLimitLab). No time limit orders it
     * before this attempt, the dynamic id tells them apart. A sender
     * without the dynamic id belongs to a cluster where no inclusion is
     * aborted, see ndbd_support_cm_add_abort.
     */
    g_eventLogger->info(
        "Ignoring CM_ACKADD from node %u for an aborted inclusion of"
        " node %u",
        senderNodePtr.i, addNodePtr.i);
    return;
  }

  ndbrequire(c_start.m_gsn == GSN_CM_ADD);
  c_start.m_nodes.clearWaitingFor(senderNodePtr.i);
  if (!c_start.m_nodes.done()) {
    jam();
    return;
  }

  switch (type) {
    case CmAdd::Prepare: {
      jam();

      /*----------------------------------------------------------------------*/
      /* ALL RUNNING NODES HAVE PREPARED THE INCLUSION OF THIS NEW NODE.      */
      /*----------------------------------------------------------------------*/
      c_start.m_gsn = GSN_CM_ADD;
      c_start.m_nodes = c_clusterNodes;
      /**
       * The commit needs no connections of the new node, it is no longer
       * possible to abort the inclusion: a new start key ends the time
       * supervision (regreqMasterTimeLimitLab).
       */
      c_start.m_startKey++;
      c_start.m_committing = true;

      CmAdd *const cmAdd = (CmAdd *)signal->getDataPtrSend();
      cmAdd->requestType = CmAdd::AddCommit;
      cmAdd->startingNodeId = addNodePtr.i;
      cmAdd->startingVersion = getNodeInfo(addNodePtr.i).m_version;
      cmAdd->startingMysqlVersion = getNodeInfo(addNodePtr.i).m_mysql_version;
      NodeReceiverGroup rg(QMGR, c_clusterNodes);
      sendSignal(rg, GSN_CM_ADD, signal, CmAdd::SignalLength, JBA);
      DEBUG_START2(GSN_CM_ADD, rg, "AddCommit");
      return;
    }
    case CmAdd::AddCommit: {
      jam();

      /****************************************/
      /* Send commit to the new node so he    */
      /* will change PHASE into ZRUNNING      */
      /****************************************/
      c_start.m_gsn = GSN_CM_ADD;
      c_start.m_nodes.clearWaitingFor();
      c_start.m_nodes.setWaitingFor(addNodePtr.i);

      CmAdd *const cmAdd = (CmAdd *)signal->getDataPtrSend();
      cmAdd->requestType = CmAdd::CommitNew;
      cmAdd->startingNodeId = addNodePtr.i;
      cmAdd->startingVersion = getNodeInfo(addNodePtr.i).m_version;
      cmAdd->startingMysqlVersion = getNodeInfo(addNodePtr.i).m_mysql_version;
      sendSignal(calcQmgrBlockRef(addNodePtr.i), GSN_CM_ADD, signal,
                 CmAdd::SignalLength, JBA);
      DEBUG_START(GSN_CM_ADD, addNodePtr.i, "CommitNew");
      /**
       * Report to DBDIH that a node have been added to the nodes included
       * in the heartbeat protocol.
       */
      InclNodeHBProtocolRep *rep =
          (InclNodeHBProtocolRep *)signal->getDataPtrSend();
      rep->nodeId = addNodePtr.i;
      EXECUTE_DIRECT(DBDIH, GSN_INCL_NODE_HB_PROTOCOL_REP, signal,
                     InclNodeHBProtocolRep::SignalLength);
      return;
    }
    case CmAdd::CommitNew:
      jam();
      /**
       * Tell arbitration about new node.
       */
      handleArbitNdbAdd(signal, addNodePtr.i);
      c_start.reset();

      if (c_start.m_starting_nodes.get(addNodePtr.i)) {
        jam();
        c_start.m_starting_nodes.clear(addNodePtr.i);
        if (c_start.m_starting_nodes.isclear()) {
          jam();
          sendSttorryLab(signal, true);
        }
      }
      return;
    case CmAdd::Abort:
      /* An abort is not acknowledged */
      jam();
      break;
  }  // switch
  ndbabort();
}  // Qmgr::execCM_ACKADD()

/**-------------------------------------------------------------------------
 * WE HAVE BEEN INCLUDED INTO THE CLUSTER. IT IS NOW TIME TO CALCULATE WHICH
 * ARE OUR LEFT AND RIGHT NEIGHBOURS FOR THE HEARTBEAT PROTOCOL.
 *--------------------------------------------------------------------------*/
void Qmgr::findNeighbours(Signal *signal, Uint32 from) {
  UintR toldLeftNeighbour;
  UintR tfnLeftFound;
  UintR tfnMaxFound;
  UintR tfnMinFound;
  UintR tfnRightFound;
  NodeRecPtr fnNodePtr;
  NodeRecPtr fnOwnNodePtr;

  Uint32 toldRightNeighbour = cneighbourh;
  toldLeftNeighbour = cneighbourl;
  tfnLeftFound = 0;
  tfnMaxFound = 0;
  tfnMinFound = (UintR)-1;
  tfnRightFound = (UintR)-1;
  fnOwnNodePtr.i = getOwnNodeId();
  ptrCheckGuard(fnOwnNodePtr, MAX_NDB_NODES, nodeRec);
  jam();
  for (fnNodePtr.i = 1; fnNodePtr.i < MAX_NDB_NODES; fnNodePtr.i++) {
    ptrAss(fnNodePtr, nodeRec);
    if (fnNodePtr.i != fnOwnNodePtr.i) {
      if (fnNodePtr.p->phase == ZRUNNING) {
        jamLine(fnNodePtr.i);
        if (tfnMinFound > fnNodePtr.p->ndynamicId) {
          jam();
          tfnMinFound = fnNodePtr.p->ndynamicId;
        }  // if
        if (tfnMaxFound < fnNodePtr.p->ndynamicId) {
          jam();
          tfnMaxFound = fnNodePtr.p->ndynamicId;
        }  // if
        if (fnOwnNodePtr.p->ndynamicId > fnNodePtr.p->ndynamicId) {
          jam();
          if (fnNodePtr.p->ndynamicId > tfnLeftFound) {
            jam();
            tfnLeftFound = fnNodePtr.p->ndynamicId;
          }  // if
        } else {
          jam();
          if (fnNodePtr.p->ndynamicId < tfnRightFound) {
            jam();
            tfnRightFound = fnNodePtr.p->ndynamicId;
          }  // if
        }    // if
      }      // if
    }        // if
  }          // for
  if (tfnLeftFound == 0) {
    if (tfnMinFound == (UintR)-1) {
      jam();
      cneighbourl = ZNIL;
    } else {
      jam();
      cneighbourl = translateDynamicIdToNodeId(signal, tfnMaxFound);
    }  // if
  } else {
    jam();
    cneighbourl = translateDynamicIdToNodeId(signal, tfnLeftFound);
  }  // if
  if (tfnRightFound == (UintR)-1) {
    if (tfnMaxFound == 0) {
      jam();
      cneighbourh = ZNIL;
    } else {
      jam();
      cneighbourh = translateDynamicIdToNodeId(signal, tfnMinFound);
    }  // if
  } else {
    jam();
    cneighbourh = translateDynamicIdToNodeId(signal, tfnRightFound);
  }  // if
  if (toldLeftNeighbour != cneighbourl) {
    jam();
    if (cneighbourl != ZNIL) {
      jam();
      /**-------------------------------------------------------------------*/
      /* WE ARE SUPERVISING A NEW LEFT NEIGHBOUR. WE START WITH ALARM COUNT
       * EQUAL TO ZERO.
       *---------------------------------------------------------------------*/
      fnNodePtr.i = cneighbourl;
      ptrCheckGuard(fnNodePtr, MAX_NDB_NODES, nodeRec);
      set_hb_count(fnNodePtr.i) = 0;
    }  // if
  }    // if

  signal->theData[0] = NDB_LE_FIND_NEIGHBOURS;
  signal->theData[1] = getOwnNodeId();
  signal->theData[2] = cneighbourl;
  signal->theData[3] = cneighbourh;
  signal->theData[4] = fnOwnNodePtr.p->ndynamicId;
  UintR Tlen = 5;
  sendSignal(CMVMI_REF, GSN_EVENT_REP, signal, Tlen, JBB);
  g_eventLogger->info(
      "findNeighbours from: %u old (left: %u right: %u) new (%u %u)", from,
      toldLeftNeighbour, toldRightNeighbour, cneighbourl, cneighbourh);
}  // Qmgr::findNeighbours()

/*
4.10.7 INIT_DATA        */
/*---------------------------------------------------------------------------*/
/*---------------------------------------------------------------------------*/
void Qmgr::initData(Signal *signal) {
  // catch-all for missing initializations
  arbitRec = ArbitRec();

  /**
   * Timeouts
   */
  const ndb_mgm_configuration_iterator *p =
      m_ctx.m_config.getOwnConfigIterator();
  ndbrequire(p != 0);

  Uint32 hbDBDB = 1500;
  Uint32 arbitTimeout = 1000;
  Uint32 arbitMethod = ARBIT_METHOD_DEFAULT;
  Uint32 arbitRankWait = 60000;
  Uint32 ccInterval = 0;
  c_restartPartialTimeout = 30000;
  c_restartPartitionedTimeout = Uint32(~0);
  c_restartFailureTimeout = Uint32(~0);
  c_restartNoNodegroupTimeout = 15000;
  c_apiFailureTimeoutSecs = 0;  // No limit, see ApiFailureHandlingTimeout
  ndb_mgm_get_int_parameter(p, CFG_DB_HEARTBEAT_INTERVAL, &hbDBDB);
  ndb_mgm_get_int_parameter(p, CFG_DB_ARBIT_TIMEOUT, &arbitTimeout);
  ndb_mgm_get_int_parameter(p, CFG_DB_ARBIT_METHOD, &arbitMethod);
  ndb_mgm_get_int_parameter(p, CFG_DB_ARBIT_RANK_WAIT, &arbitRankWait);
  ndb_mgm_get_int_parameter(p, CFG_DB_START_PARTIAL_TIMEOUT,
                            &c_restartPartialTimeout);
  ndb_mgm_get_int_parameter(p, CFG_DB_START_PARTITION_TIMEOUT,
                            &c_restartPartitionedTimeout);
  ndb_mgm_get_int_parameter(p, CFG_DB_START_NO_NODEGROUP_TIMEOUT,
                            &c_restartNoNodegroupTimeout);
  ndb_mgm_get_int_parameter(p, CFG_DB_START_FAILURE_TIMEOUT,
                            &c_restartFailureTimeout);
  ndb_mgm_get_int_parameter(p, CFG_DB_CONNECT_CHECK_DELAY, &ccInterval);
  ndb_mgm_get_int_parameter(p, CFG_DB_API_FAILURE_HANDLING_TIMEOUT,
                            &c_apiFailureTimeoutSecs);

  if (c_restartPartialTimeout == 0) {
    c_restartPartialTimeout = Uint32(~0);
  }

  if (c_restartPartitionedTimeout == 0) {
    c_restartPartitionedTimeout = Uint32(~0);
  }

  if (c_restartFailureTimeout == 0) {
    c_restartFailureTimeout = Uint32(~0);
  }

  if (c_restartNoNodegroupTimeout == 0) {
    c_restartNoNodegroupTimeout = Uint32(~0);
  }

  setHbDelay(hbDBDB);
  setCCDelay(ccInterval);
  setArbitTimeout(arbitTimeout);

  arbitRec.method = (ArbitRec::Method)arbitMethod;
  arbitRec.state = ARBIT_NULL;  // start state for all nodes
  arbitRec.rankWait = arbitRankWait;
  arbitRec.findStartTime = NdbTick_getCurrentTicks();
  DEB_ARBIT(("Arbit state = ARBIT_INIT init"));
  arbitRec.apiMask[0].clear();  // prepare for ARBIT_CFG

  Uint32 sum = 0;
  ArbitSignalData *const sd = (ArbitSignalData *)&signal->theData[0];
  NodeBitmaskPOD arbit_mask;
  for (unsigned rank = 1; rank <= 2; rank++) {
    sd->sender = getOwnNodeId();
    sd->code = rank;
    sd->node = 0;
    sd->ticket.clear();
    arbit_mask.clear();
    ndb_mgm_configuration_iterator *iter =
        m_ctx.m_config.getClusterConfigIterator();
    for (ndb_mgm_first(iter); ndb_mgm_valid(iter); ndb_mgm_next(iter)) {
      Uint32 tmp = 0;
      if (ndb_mgm_get_int_parameter(iter, CFG_NODE_ARBIT_RANK, &tmp) == 0 &&
          tmp == rank) {
        Uint32 nodeId = 0;
        ndbrequire(!ndb_mgm_get_int_parameter(iter, CFG_NODE_ID, &nodeId));
        arbit_mask.set(nodeId);
      }
    }
    sum += arbit_mask.count();
    execARBIT_CFG(signal, arbit_mask);
  }

  if (arbitRec.method == ArbitRec::METHOD_DEFAULT && sum == 0) {
    jam();
    infoEvent("Arbitration disabled, all API nodes have rank 0");
    arbitRec.method = ArbitRec::DISABLED;
  }

  setNodeInfo(getOwnNodeId()).m_version = NDB_VERSION;
  setNodeInfo(getOwnNodeId()).m_mysql_version = NDB_MYSQL_VERSION_D;

  ndb_mgm_configuration_iterator *iter =
      m_ctx.m_config.getClusterConfigIterator();
  for (ndb_mgm_first(iter); ndb_mgm_valid(iter); ndb_mgm_next(iter)) {
    jam();
    Uint32 nodeId = 0;
    if (ndb_mgm_get_int_parameter(iter, CFG_NODE_ID, &nodeId) == 0) {
      jam();
      if (nodeId < MAX_NDB_NODES &&
          getNodeInfo(nodeId).m_type == NodeInfo::DB) {
        Uint32 hbOrder = 0;
        ndb_mgm_get_int_parameter(iter, CFG_DB_HB_ORDER, &hbOrder);

        NodeRecPtr nodePtr;
        nodePtr.i = nodeId;
        ptrCheckGuard(nodePtr, MAX_NDB_NODES, nodeRec);
        nodePtr.p->hbOrder = hbOrder;
      }
    }
  }
  int hb_order_error = check_hb_order_config();
  if (hb_order_error == -1) {
    char msg[] =
        "Illegal HeartbeatOrder config, "
        "all nodes must have non-zero config value";
    progError(__LINE__, NDBD_EXIT_INVALID_CONFIG, msg);
    return;
  }
  if (hb_order_error == -2) {
    char msg[] =
        "Illegal HeartbeatOrder config, "
        "the nodes must have distinct config values";
    progError(__LINE__, NDBD_EXIT_INVALID_CONFIG, msg);
    return;
  }
  ndbrequire(hb_order_error == 0);
}//Qmgr::initData()

void Qmgr::handle_graceful_shutdown(Signal *signal)
{
  const NDB_TICKS now = NdbTick_getCurrentTicks();
  if (!m_graceful_shutdown_started)
  {
    jam();
    m_graceful_shutdown_started = true;
    m_graceful_shutdown_start_time = now;
  }
  else
  {
    /**
     * The deadline is configurable through GracefulShutdownTimeout
     * (0 = wait forever) since a graceful stop can legitimately be
     * delayed by the cluster, e.g. while another node restart is
     * below the restart barrier in start phase 110 (RONDB-1096).
     * The default of 270000 ms gives several nodes that stop at the same
     * time the time to do it one by one. It fits within the 300 seconds
     * that rondb-helm sets as terminationGracePeriodSeconds of the data
     * nodes. The default of Kubernetes itself is only 30 seconds.
     */
    Uint64 elapsed =
        NdbTick_Elapsed(m_graceful_shutdown_start_time, now).milliSec();
    if (m_graceful_shutdown_timeout_ms != 0 &&
        elapsed > Uint64(m_graceful_shutdown_timeout_ms))
    {
      jam();
      g_eventLogger->info("We initiated a graceful shutdown after kill -TERM,"
                          " more than %u milliseconds passed without"
                          " completion, we stop now",
                          m_graceful_shutdown_timeout_ms);
      childReportSignal(15);
      globalData.theRestartFlag = perform_stop;
      return;
    }
    if (NdbTick_Elapsed(m_graceful_shutdown_check_time, now).milliSec() <
        ZGRACEFUL_SHUTDOWN_RETRY_DELAY)
    {
      return;
    }
  }
  m_graceful_shutdown_check_time = now;
  request_graceful_shutdown(signal);
}

/**
 * Request the graceful stop of this node after SIGTERM, unless it is under
 * way. NDBCNTR drops a stop that is not possible, also one it has already
 * begun, e.g. when the other node of the node group fails meanwhile. There
 * is nobody to report that to, whoever sent the signal just waits for this
 * process to exit. So this is called again and again until the node stops.
 */
void Qmgr::request_graceful_shutdown(Signal *signal)
{
  if (getNodeState().startLevel >= NodeState::SL_STARTED)
  {
    jam();
    const Ndbcntr::GracefulStopState last_state = m_graceful_shutdown_state;
    const Ndbcntr::GracefulStopState state =
        c_ndbcntr->get_graceful_stop_state(signal);
    m_graceful_shutdown_state = state;

    const char *reason = nullptr;
    switch (state)
    {
      case Ndbcntr::GSS_POSSIBLE:
        jam();
        if (last_state == Ndbcntr::GSS_IN_PROGRESS)
        {
          jam();
          /**
           * The stop was given up. Its last delayed signals may still be
           * on their way, let them arrive before a new stop begins.
           */
          return;
        }
        break;
      case Ndbcntr::GSS_IN_PROGRESS:
        jam();
        return;
      case Ndbcntr::GSS_NODE_STARTING:
        jam();
        reason = "it is the master and another node is starting";
        break;
      case Ndbcntr::GSS_NODE_GROUP_LOST:
        jam();
        reason = "no other node of its node group is started";
        break;
      case Ndbcntr::GSS_ONLY_REPLICA:
      {
        jam();
        if (last_state == state)
        {
          jam();
          return;  // Already requested, NDBCNTR has not begun with it yet
        }
        /**
         * NoOfReplicas=1, there is no node to wait for and the cluster cannot
         * go on without this node. If this node just went away, the commits
         * since the last global checkpoint would be lost. So stop the whole
         * cluster, as SHUTDOWN in the management client does. That saves a
         * last global checkpoint when no more transactions can commit.
         *
         * Only this node is to be stopped, so the other ones restart. They
         * wait for this node then.
         *
         * No time for the applications to move to another node first, there
         * is none that they could use.
         */
        g_eventLogger->info("Got SIGTERM and there is no other node in the"
                            " node group, stopping the whole cluster");
        infoEvent("Got SIGTERM and there is no other node in the node group,"
                  " stopping the whole cluster");
        const NdbNodeBitmask nodes = c_clusterNodes;
        for (Uint32 nodeId = nodes.find_first();
             nodeId != NdbNodeBitmask::NotFound;
             nodeId = nodes.find_next(nodeId + 1))
        {
          jam();
          Uint32 requestInfo = 0;
          StopReq::setSystemStop(requestInfo, true);
          StopReq::setPerformRestart(requestInfo, nodeId != getOwnNodeId());
          send_stop_req(signal, nodeId, requestInfo, 0);
        }
        return;
      }
    }
    if (reason != nullptr)
    {
      jam();
      if (state != last_state)
      {
        jam();
        g_eventLogger->info("Got SIGTERM but cannot stop gracefully yet, %s."
                            " Stopping as soon as possible"
                            " (GracefulShutdownTimeout: %u ms)",
                            reason, m_graceful_shutdown_timeout_ms);
        infoEvent("Got SIGTERM but cannot stop gracefully yet, %s", reason);
      }
      return;
    }
  }
  /**
   * A node that is not started stops at once. No force flag: if a node has
   * failed since the check above, the stop is given up before it asks for
   * permission.
   */
  send_stop_req(signal, getOwnNodeId(), 0, 5000);
}

void Qmgr::send_stop_req(Signal *signal,
                         NodeId nodeId,
                         Uint32 requestInfo,
                         Int32 apiTimeout)
{
  StopReq* stopReq = (StopReq*)signal->getDataPtrSend();
  stopReq->senderData = 124;
  stopReq->senderRef = RNIL;
  stopReq->requestInfo = requestInfo;
  stopReq->apiTimeout = apiTimeout;
  stopReq->transactionTimeout = 1000;
  stopReq->readOperationTimeout = 1000;
  stopReq->operationTimeout = 1000;
  stopReq->singleuser = 0;
  sendSignal(calcNdbCntrBlockRef(nodeId), GSN_STOP_REQ, signal,
             StopReq::SignalLength, JBB);
}

/**---------------------------------------------------------------------------
 * HERE WE RECEIVE THE JOB TABLE SIGNAL EVERY 10 MILLISECONDS.
 * WE WILL USE THIS TO CHECK IF IT IS TIME TO CHECK THE NEIGHBOUR NODE.
 * WE WILL ALSO SEND A SIGNAL TO BLOCKS THAT NEED A TIME SIGNAL AND
 * DO NOT WANT TO USE JOB TABLE SIGNALS.
 *---------------------------------------------------------------------------*/
void Qmgr::timerHandlingLab(Signal *signal) {
  const NDB_TICKS TcurrentTime = NdbTick_getCurrentTicks();
  NodeRecPtr myNodePtr;
  myNodePtr.i = getOwnNodeId();
  ptrCheckGuard(myNodePtr, MAX_NDB_NODES, nodeRec);

  const Uint32 sentHi = signal->theData[1];
  const Uint32 sentLo = signal->theData[2];
  const NDB_TICKS sent((Uint64(sentHi) << 32) | sentLo);
  bool send_hb_always = false;

  if (NdbTick_Compare(sent, TcurrentTime) > 0) {
    jam();
    const Uint64 backwards = NdbTick_Elapsed(TcurrentTime, sent).milliSec();
    if (backwards > 0)  // Ignore sub millisecond backticks
    {
      g_eventLogger->warning(
          "timerHandlingLab, clock ticked backwards: %llu (ms)", backwards);
      send_hb_always = true;
    }
  } else {
    const Uint64 elapsed = NdbTick_Elapsed(sent, TcurrentTime).milliSec();
    if (elapsed >= 150) {
      struct ndb_rusage curr_rusage;
      jam();
      send_hb_always = true;
      bool rusage_worked = true;
      Uint64 exec_time = 0;
      Uint64 sys_time = 0;
      Ndb_GetRUsage(&curr_rusage, false);
      if ((curr_rusage.ru_utime == 0 && curr_rusage.ru_stime == 0) ||
          (m_timer_handling_rusage.ru_utime == 0 &&
           m_timer_handling_rusage.ru_stime == 0)) {
        jam();
        rusage_worked = false;
      }
      if (rusage_worked) {
        exec_time = curr_rusage.ru_utime - m_timer_handling_rusage.ru_utime;
        sys_time = curr_rusage.ru_stime - m_timer_handling_rusage.ru_stime;
      }

      if (elapsed >= 1000) {
        if (rusage_worked) {
          g_eventLogger->warning(
              "timerHandlingLab, expected 10ms sleep"
              ", not scheduled for: %d (ms), "
              "exec_time %llu us, sys_time %llu us",
              int(elapsed), exec_time, sys_time);
        } else {
          g_eventLogger->warning(
              "timerHandlingLab, expected 10ms sleep"
              ", not scheduled for: %d (ms)",
              int(elapsed));
        }
      } else {
        if (rusage_worked) {
          g_eventLogger->info(
              "timerHandlingLab, expected 10ms sleep"
              ", not scheduled for: %d (ms), "
              "exec_time %llu us, sys_time %llu us",
              int(elapsed), exec_time, sys_time);
        } else {
          g_eventLogger->info(
              "timerHandlingLab, expected 10ms sleep"
              ", not scheduled for: %d (ms)",
              int(elapsed));
        }
      }
    }
  }

  if (myNodePtr.p->phase == ZRUNNING) {
    jam();
    /**---------------------------------------------------------------------
     * WE ARE ONLY PART OF HEARTBEAT CLUSTER IF WE ARE UP AND RUNNING.
     *---------------------------------------------------------------------*/
    if (hb_send_timer.check(TcurrentTime) || send_hb_always) {
      /**
       * We send heartbeats once per heartbeat interval and 4 missed heartbeat
       * intervals will cause a failure. If QMGR is not so responsive we're
       * having some sort of overload issue. In this case we will always take
       * the chance to send heartbeats immediately to avoid risking heartbeat
       * failures (send_hb_always == true).
       *
       * Delaying checks of heartbeat timers is much less of a problem.
       */
      jam();
      sendHeartbeat(signal);
      hb_send_timer.reset(TcurrentTime);
    }
    if (likely(!m_connectivity_check.m_active)) {
      if (hb_check_timer.check(TcurrentTime)) {
        jam();
        checkHeartbeat(signal);
        hb_check_timer.reset(TcurrentTime);
      }
    } else {
      /* Connectivity check */
      if (m_connectivity_check.m_timer.check(TcurrentTime)) {
        jam();
        checkConnectivityTimeSignal(signal);
        m_connectivity_check.m_timer.reset(TcurrentTime);
      }
    }
  }

  if (interface_check_timer.check(TcurrentTime)) {
    jam();
    interface_check_timer.reset(TcurrentTime);
    checkStartInterface(signal, TcurrentTime);
  }

  for (Uint32 nodeId = c_connectedNodes.find(1);
       nodeId != NodeBitmask::NotFound;
       nodeId = c_connectedNodes.find(nodeId + 1)) {
    jam();
    const NodeInfo::NodeType type = getNodeInfo(nodeId).getType();
    if (type == NodeInfo::DB || type == NodeInfo::INVALID) continue;

    apiHbHandlingLab(signal, nodeId, TcurrentTime);
  }

  if (ka_send_timer.getDelay() > 0 && ka_send_timer.check(TcurrentTime)) {
    jam();
    ka_send_timer.reset(TcurrentTime);
    send_trp_keep_alive_start(signal);
  }

  Ndb_GetRUsage(&m_timer_handling_rusage, false);

  if (globalData.theGracefulShutdownFlag)
  {
    jam();
    handle_graceful_shutdown(signal);
  }

  //--------------------------------------------------
  // Resend this signal with 10 milliseconds delay.
  //--------------------------------------------------
  signal->theData[0] = ZTIMER_HANDLING;
  signal->theData[1] = Uint32(TcurrentTime.getUint64() >> 32);
  signal->theData[2] = Uint32(TcurrentTime.getUint64());
  sendSignalWithDelay(QMGR_REF, GSN_CONTINUEB, signal, 10, 3);
  return;
}  // Qmgr::timerHandlingLab()

/*---------------------------------------------------------------------------*/
/*       THIS MODULE HANDLES THE SENDING AND RECEIVING OF HEARTBEATS.        */
/*---------------------------------------------------------------------------*/
void Qmgr::sendHeartbeat(Signal *signal) {
  NodeRecPtr localNodePtr;
  localNodePtr.i = cneighbourh;
  if (localNodePtr.i == ZNIL) {
    jam();
    /**---------------------------------------------------------------------
     * THERE ARE NO NEIGHBOURS. THIS IS POSSIBLE IF WE ARE THE ONLY NODE IN
     * THE CLUSTER.IN THIS CASE WE DO NOT NEED TO SEND ANY HEARTBEAT SIGNALS.
     *-----------------------------------------------------------------------*/
    return;
  }  // if

  if (ERROR_INSERTED(946)) {
    NdbSleep_SecSleep(180);
    return;
  }

  ptrCheckGuard(localNodePtr, MAX_NDB_NODES, nodeRec);
  signal->theData[0] = getOwnNodeId();

  sendSignal(localNodePtr.p->blockRef, GSN_CM_HEARTBEAT, signal, 1, JBA);
#ifdef VM_TRACE
  signal->theData[0] = NDB_LE_SentHeartbeat;
  signal->theData[1] = localNodePtr.i;
  sendSignal(CMVMI_REF, GSN_EVENT_REP, signal, 2, JBB);
#endif
}  // Qmgr::sendHeartbeat()

void Qmgr::checkHeartbeat(Signal *signal) {
  NodeRecPtr nodePtr;

  nodePtr.i = cneighbourl;
  if (nodePtr.i == ZNIL) {
    jam();
    /**---------------------------------------------------------------------
     * THERE ARE NO NEIGHBOURS. THIS IS POSSIBLE IF WE ARE THE ONLY NODE IN
     * THE CLUSTER. IN THIS CASE WE DO NOT NEED TO CHECK ANY HEARTBEATS.
     *-----------------------------------------------------------------------*/
    return;
  }  // if
  ptrCheckGuard(nodePtr, MAX_NDB_NODES, nodeRec);

  set_hb_count(nodePtr.i)++;
  ndbrequire(nodePtr.p->phase == ZRUNNING);
  const auto nodeInfo = getNodeInfo(nodePtr.i);
  ndbrequire(nodeInfo.m_type == NodeInfo::DB);

  const unsigned first_missed_hb_to_log =
    (ndb_heartbeat_send_twice_per_interval(nodeInfo.m_version) ? 1 : 2);
  if (get_hb_count(nodePtr.i) > first_missed_hb_to_log)
  {
    jam();
    signal->theData[0] = NDB_LE_MissedHeartbeat;
    signal->theData[1] = nodePtr.i;
    signal->theData[2] = get_hb_count(nodePtr.i) - 1;
    sendSignal(CMVMI_REF, GSN_EVENT_REP, signal, 3, JBB);
    g_eventLogger->info("Node %u has heartbeat issues, now at %u",
                        nodePtr.i,
                        get_hb_count(nodePtr.i) - 1);
  }

  if (get_hb_count(nodePtr.i) > 4) {
    jam();
    if (m_connectivity_check.getEnabled()) {
      jam();
      /* Start connectivity check, indicating the cause */
      startConnectivityCheck(signal, FailRep::ZHEARTBEAT_FAILURE, nodePtr.i);
      return;
    } else {
      /**----------------------------------------------------------------------
       * OUR LEFT NEIGHBOUR HAVE KEPT QUIET FOR FOUR CONSECUTIVE HEARTBEAT
       * PERIODS. THUS WE DECLARE HIM DOWN.
       *----------------------------------------------------------------------*/
      signal->theData[0] = NDB_LE_DeadDueToHeartbeat;
      signal->theData[1] = nodePtr.i;
      sendSignal(CMVMI_REF, GSN_EVENT_REP, signal, 2, JBB);

      g_eventLogger->info("Kill Node %u due to heartbeat issues, now at %u",
                          nodePtr.i,
                          get_hb_count(nodePtr.i) - 1);
      failReportLab(signal, nodePtr.i, FailRep::ZHEARTBEAT_FAILURE, getOwnNodeId());
      return;
    }
  }  // if
}  // Qmgr::checkHeartbeat()

void Qmgr::apiHbHandlingLab(Signal *signal, Uint32 nodeId, NDB_TICKS now) {
  NodeRecPtr TnodePtr;

  jam();
  TnodePtr.i = nodeId;
  ptrAss(TnodePtr, nodeRec);

  const auto nodeInfo = getNodeInfo(nodeId);
  const NodeInfo::NodeType type = nodeInfo.getType();
  if (type == NodeInfo::DB) return;

  if (type == NodeInfo::INVALID) return;

  ndbrequire(c_connectedNodes.get(nodeId));

  if (hb_api_timer[nodeId].getDelay() == 0 ||
      !hb_api_timer[nodeId].check(now)) {
    jam();
    return;
  }
  hb_api_timer[nodeId].reset(now);

  jamLine(nodeId);
  set_hb_count(TnodePtr.i)++;

  const unsigned first_missed_hb_to_log =
      (ndb_heartbeat_send_twice_per_interval(nodeInfo.m_version) ? 1 : 2);
  if (get_hb_count(TnodePtr.i) > first_missed_hb_to_log) {
    signal->theData[0] = NDB_LE_MissedHeartbeat;
    signal->theData[1] = nodeId;
    signal->theData[2] = get_hb_count(TnodePtr.i) - 1;
    sendSignal(CMVMI_REF, GSN_EVENT_REP, signal, 3, JBB);
  }

  if (get_hb_count(TnodePtr.i) > 4) {
    jam();
    /*------------------------------------------------------------------*/
    /* THE API NODE HAS NOT SENT ANY HEARTBEAT FOR FOUR HEARTBEATS.
     * WE WILL DISCONNECT FROM IT NOW.
     *------------------------------------------------------------------*/
    /*------------------------------------------------------------------*/
    /* We call node_failed to release all connections for this api node */
    /*------------------------------------------------------------------*/
    signal->theData[0] = NDB_LE_DeadDueToHeartbeat;
    signal->theData[1] = nodeId;
    sendSignal(CMVMI_REF, GSN_EVENT_REP, signal, 2, JBB);

    api_failed(signal, nodeId, AFC_Heartbeat, 0);
  }  // if
  return;
}  // Qmgr::apiHbHandlingLab()

void Qmgr::execSET_DOMAIN_ID_REQ(Signal *signal)
{
  jamEntry();
  const SetDomainIdReq* const req =
    (const SetDomainIdReq *)signal->getDataPtr();
  Uint32 senderId = req->senderId;
  BlockReference senderRef = req->senderRef;
  NodeId changeNodeId = req->changeNodeId;
  Uint32 locationDomainId = req->locationDomainId;

  ndbrequire(signal->getNoOfSections() == 0);
  DEB_ACTIVATE(("SET_DOMAIN_ID_REQ from %x node: %u, new loc domain id: %u",
                senderRef,
                changeNodeId,
                locationDomainId));

  if (changeNodeId >= MAX_NODES ||
      changeNodeId == 0 ||
      m_activate_state != ActivateState::IDLE)
  {
    g_eventLogger->info("SET_DOMAIN_ID_REQ failed, state: %u on node: %u",
                        m_activate_state,
                        changeNodeId);
    sendSET_DOMAIN_ID_REF(signal,
                          senderId,
                          senderRef,
                          changeNodeId,
                          locationDomainId,
                          ZSET_DOMAIN_ID_BUSY_ERROR);
    return;
  }
  g_eventLogger->info("SET LocationDomainId of Node %u to %u",
                      changeNodeId,
                      locationDomainId);

  m_activate_node_id = changeNodeId;
  m_activate_ref = senderRef;
  m_activate_state = ActivateState::HANDLE_SET_DOMAIN_ID;
  m_activate_success = true;
  m_activate_error_code = 0;
  m_activate_outstanding = 0;
  m_activate_sender_id = senderId;
  m_activate_location_domain_id = locationDomainId;

  /* First contact DBTC, next DBSPJ and finally API nodes */
  sendSET_DOMAIN_ID_REQ(signal,
                        senderId,
                        DBTC_REF,
                        changeNodeId,
                        locationDomainId);
}

void Qmgr::execSET_DOMAIN_ID_CONF(Signal *signal)
{
  jamEntry();
  const SetDomainIdConf* const conf =
    (const SetDomainIdConf *)signal->getDataPtr();
  Uint32 senderId = conf->senderId;
  Uint32 senderRef = conf->senderRef;
  NodeId changeNodeId = conf->changeNodeId;
  Uint32 locationDomainId = conf->locationDomainId;
  ndbrequire(m_activate_state == ActivateState::HANDLE_SET_DOMAIN_ID);
  Uint32 block = refToMain(senderRef);
  if (block == DBTC) {
    DEB_ACTIVATE(("SET_DOMAIN_ID_CONF from DBTC, node: %u",
                  changeNodeId));
    sendSET_DOMAIN_ID_REQ(signal,
                          senderId,
                          DBSPJ_REF,
                          changeNodeId,
                          locationDomainId);
    return;
  } else if (block == DBSPJ) {
    DEB_ACTIVATE(("SET_DOMAIN_ID_CONF from DBSPJ, node: %u",
                  changeNodeId));
    ndbrequire(m_activate_outstanding == 0);
    for (NodeId nodeId = 1; nodeId < MAX_NODES; nodeId++)
    {
      NodeRecPtr nodePtr;
      nodePtr.i = Uint32(nodeId);
      ptrAss(nodePtr, nodeRec);
      if (send_location_domain_id_node(nodePtr))
      {
        jam();
        jamLine(nodePtr.i);
        Uint32 ref = numberToRef(API_CLUSTERMGR, nodePtr.i);
        sendSET_DOMAIN_ID_REQ(signal,
                              m_activate_sender_id,
                              ref,
                              changeNodeId,
                              locationDomainId);
        m_activate_outstanding++;
        nodePtr.p->m_activate_ongoing = true;
      }
    }
    DEB_ACTIVATE(("Sent SET_DOMAIN_ID_REQ to %u nodes",
                  m_activate_outstanding));
    check_set_location_domain_id_finished(signal);
    return;
  }
  DEB_ACTIVATE(("SET_DOMAIN_ID_CONF from %u node: %u",
                senderId,
                changeNodeId));
  handle_activate_receive(senderId, changeNodeId);
  check_set_location_domain_id_finished(signal);
}

void Qmgr::execSET_DOMAIN_ID_REF(Signal *signal)
{
  jamEntry();
  NodeRecPtr nodePtr;
  const SetDomainIdRef* const ref =
    (const SetDomainIdRef *)signal->getDataPtr();
  Uint32 senderId = ref->senderId;
  NodeId changeNodeId = ref->changeNodeId;
  Uint32 error_code = ref->errorCode;
  g_eventLogger->info("SET_DOMAIN_ID_REF from %u node: %u, error: %u",
                      senderId,
                      changeNodeId,
                      error_code);
  ndbrequire(m_activate_state == ActivateState::HANDLE_SET_HOSTNAME);
  handle_activate_receive(senderId, changeNodeId);
  m_activate_success = false;
  m_activate_error_code = error_code;
  check_set_location_domain_id_finished(signal);
}

void Qmgr::check_set_location_domain_id_finished(Signal *signal)
{
  if (m_activate_outstanding == 0)
  {
    jam();
    if (m_activate_success)
    {
      jam();
      sendSET_DOMAIN_ID_CONF(signal,
                             m_activate_sender_id,
                             m_activate_ref,
                             m_activate_node_id,
                             m_activate_location_domain_id);
    }
    else
    {
      jam();
      sendSET_DOMAIN_ID_REF(signal,
                            m_activate_sender_id,
                            m_activate_ref,
                            m_activate_node_id,
                            m_activate_location_domain_id,
                            m_activate_error_code);
    }
    m_activate_state = ActivateState::IDLE;
    m_activate_node_id = 0;
    m_activate_ref = 0;
    m_activate_success = false;
    m_activate_error_code = 0;
    m_activate_sender_id = 0;
    m_activate_location_domain_id = 0;
  }
}

void Qmgr::sendSET_DOMAIN_ID_REQ(Signal *signal,
                                 Uint32 senderId,
                                 Uint32 senderRef,
                                 NodeId changeNodeId,
                                 Uint32 locationDomainId)
{
  SetDomainIdReq* const req = (SetDomainIdReq*)signal->getDataPtrSend();
  req->senderId = senderId;
  req->senderRef = reference();
  req->changeNodeId = changeNodeId,
  req->locationDomainId = locationDomainId;
  sendSignal(senderRef,
             GSN_SET_DOMAIN_ID_REQ,
             signal,
             SetDomainIdReq::SignalLength,
             JBB);
}

void Qmgr::sendSET_DOMAIN_ID_CONF(Signal *signal,
                                  Uint32 senderId,
                                  Uint32 senderRef,
                                  NodeId nodeId,
                                  Uint32 locationDomainId)
{
  SetDomainIdConf* const conf = (SetDomainIdConf*)signal->getDataPtrSend();
  conf->senderId = senderId;
  conf->senderRef = reference();
  conf->changeNodeId = Uint32(nodeId);
  conf->locationDomainId = locationDomainId;
  sendSignal(senderRef,
             GSN_SET_DOMAIN_ID_CONF,
             signal,
             SetDomainIdConf::SignalLength,
             JBB);
}

void Qmgr::sendSET_DOMAIN_ID_REF(Signal *signal,
                                 Uint32 senderId,
                                 Uint32 senderRef,
                                 NodeId changeNodeId,
                                 Uint32 locationDomainId,
                                 Uint32 errorCode)
{
  SetDomainIdRef* const ref = (SetDomainIdRef*)signal->getDataPtrSend();
  ref->senderId = senderId;
  ref->senderRef = reference();
  ref->changeNodeId = changeNodeId;
  ref->locationDomainId = locationDomainId;
  ref->errorCode = errorCode;
  sendSignal(senderRef,
             GSN_SET_DOMAIN_ID_REF,
             signal,
             SetDomainIdRef::SignalLength,
             JBB);
}

void Qmgr::execACTIVATE_REQ(Signal *signal)
{
  jamEntry();
  NodeRecPtr nodePtr;
  const ActivateReq* const req = (const ActivateReq *)signal->getDataPtr();
  Uint32 activateNodeId = req->activateNodeId;
  Uint32 senderRef = req->senderRef;
  Uint32 timeOutCount = 0;
  if (signal->length() > ActivateReq::SignalLength) {
    jam();
    timeOutCount = req->timerCount;
  }

  DEB_ACTIVATE(("ACTIVATE_REQ from %x node: %u", senderRef, activateNodeId));
  if (m_activate_state != ActivateState::IDLE ||
      activateNodeId == 0 ||
      activateNodeId > MAX_NODES)
  {
    jam();
    g_eventLogger->info("ACTIVATE_REQ failed, state: %u on node: %u",
                        m_activate_state,
                        activateNodeId);
    sendACTIVATE_REF(signal, senderRef, activateNodeId);
    return;
  }
  nodePtr.i = activateNodeId;
  ptrAss(nodePtr, nodeRec);
  if (g_not_active_nodes.get(activateNodeId)) {
    if (nodePtr.p->phase == ZFAIL_CLOSING ||
        nodePtr.p->phase == ZPREPARE_FAIL) {
      /**
       * QMGR will handle it in checkStartInterfaces as normal restart of
       * API node.
       */
      jam();
      g_eventLogger->info("ZFAIL_CLOSING/ZPREPARE_FAIL state %u of node %u at"
                          " activate request, now waited %u seconds",
                          nodePtr.p->phase,
                          nodePtr.i,
                          timeOutCount);
      if (timeOutCount < 120) {
        jam();
        timeOutCount++;
        /**
         * We are in a temporary state where we won't activate node, to avoid
         * complex error handling we will wait for up to 2 minutes before
         * reporting any error. This should avoid all normal cases where the
         * node is still handling node failures.
         */
        ActivateReq* const send_req = (ActivateReq*)signal->getDataPtrSend();
        send_req->activateNodeId = activateNodeId;
        send_req->senderRef = senderRef;
        send_req->timerCount = timeOutCount;
        sendSignalWithDelay(reference(),
                            GSN_ACTIVATE_REQ,
                            signal,
                            1000,
                            ActivateReq::TimeOutSignalLength);
      } else {
        jam();
        sendACTIVATE_REF(signal, senderRef, activateNodeId);
      }
      return;
    } else if (nodePtr.p->phase == ZINIT || nodePtr.p->phase == ZAPI_INACTIVE) {
      jam();
      NodeRecPtr myNodePtr;
      myNodePtr.i = getOwnNodeId();
      ptrAss(myNodePtr, nodeRec);
      if (myNodePtr.p->phase == ZINIT) {
        g_eventLogger->info("QMGR: activation defers communication to node %u"
                            " while own phase is ZINIT",
                            nodePtr.i);
      } else {
        g_eventLogger->info("Open up communication to node %u after activation",
                            nodePtr.i);
        signal->theData[0] = 0;
        signal->theData[1] = nodePtr.i;
        sendSignal(TRPMAN_REF, GSN_OPEN_COMORD, signal, 2, JBB);
      }
    } else if (nodePtr.p->phase != ZRUNNING &&
               nodePtr.p->phase != ZAPI_ACTIVE) {
      jam();
      g_eventLogger->warning("Activated a node in phase %u",
                             nodePtr.p->phase);
      sendACTIVATE_REF(signal, senderRef, activateNodeId);
      return;
    }
    g_not_active_nodes.clear(activateNodeId);
    globalTransporterRegistry.set_active_node(activateNodeId, 1, true);
  }


  m_activate_node_id = activateNodeId;
  m_activate_ref = senderRef;
  m_activate_state = ActivateState::HANDLE_ACTIVATE;
  m_activate_success = true;

  for (NodeId nodeId = 1; nodeId < MAX_NODES; nodeId++)
  {
    NodeRecPtr nodePtr;
    nodePtr.i = Uint32(nodeId);
    ptrAss(nodePtr, nodeRec);
    if (send_activate_node(nodePtr))
    {
      jam();
      jamLine(nodePtr.i);
      Uint32 ref = numberToRef(API_CLUSTERMGR, nodePtr.i);
      sendACTIVATE_REQ(signal, ref, activateNodeId);
      m_activate_outstanding++;
      nodePtr.p->m_activate_ongoing = true;
    }
  }
  DEB_ACTIVATE(("Sent ACTIVATE_REQ to %u nodes", m_activate_outstanding));
  check_activate_finished(signal);
}

void Qmgr::check_activate_finished(Signal *signal)
{
  if (m_activate_outstanding == 0)
  {
    jam();
    if (m_activate_success)
    {
      jam();
      sendACTIVATE_CONF(signal, m_activate_ref, m_activate_node_id);
    }
    else
    {
      jam();
      sendACTIVATE_REF(signal, m_activate_ref, m_activate_node_id);
    }
    m_activate_state = ActivateState::IDLE;
    m_activate_node_id = 0;
    m_activate_ref = 0;
    m_activate_success = false;
  }
}

void Qmgr::handle_activate_failed_node(Signal *signal, NodeRecPtr nodePtr)
{
  handle_activate_receive(nodePtr.i, m_activate_node_id);
  switch (m_activate_state)
  {
    case ActivateState::IDLE:
    {
      ndbabort();
      break;
    }
    case ActivateState::HANDLE_ACTIVATE:
    {
      check_activate_finished(signal);
      break;
    }
    case ActivateState::HANDLE_DEACTIVATE:
    {
      check_deactivate_finished(signal);
      break;
    }
    case ActivateState::HANDLE_SET_HOSTNAME:
    {
      check_set_hostname_finished(signal);
      break;
    }
    case ActivateState::HANDLE_SET_DOMAIN_ID:
    {
      check_set_location_domain_id_finished(signal);
      break;
    }
    case ActivateState::HANDLE_SET_API_CONFIG_PARAM:
    {
      /* The failed API node counts as not having taken the value */
      check_set_api_config_param_finished(signal);
      break;
    }
    default:
    {
      ndbabort();
      break;
    }
  }
}

bool Qmgr::send_activate_node(NodeRecPtr nodePtr)
{
  bool data_node = (getNodeInfo(nodePtr.i).getType() == NodeInfo::DB);
  bool supported = ndbd_api_support_activate(getNodeInfo(nodePtr.i).m_version);
  bool api_active = (nodePtr.p->phase == ZAPI_ACTIVE);
  bool normal_fail_state = (nodePtr.p->failState == NORMAL);
  if (!data_node && supported && api_active && normal_fail_state)
  {
    return true;
  }
  return false;
}

bool Qmgr::send_location_domain_id_node(NodeRecPtr nodePtr)
{
  bool data_node = (getNodeInfo(nodePtr.i).getType() == NodeInfo::DB);
  bool supported =
    ndbd_support_set_location_domain_id(getNodeInfo(nodePtr.i).m_version);
  bool api_active = (nodePtr.p->phase == ZAPI_ACTIVE);
  bool normal_fail_state = (nodePtr.p->failState == NORMAL);
  if (!data_node && supported && api_active && normal_fail_state)
  {
    return true;
  }
  return false;
}

/**
 * Online SET of an API node parameter (SetConfigParamReq::forApiNodes,
 * e.g. AdaptiveSendThreshold).  mgmd sends SET_CONFIG_PARAM_REQ to CMVMI
 * on every data node, CMVMI hands it to us, and we forward it to
 * API_CLUSTERMGR on each connected API node (or only on targetNodeId),
 * then answer mgmd with the number of API nodes that took the value.  It
 * shares the activate state machine: one such request at a time, the
 * per-node m_activate_ongoing flag, and the node failure handling
 * (handle_activate_failed_node).  An API node failing meanwhile counts as
 * not having taken the value; it reads the saved value at its next start.
 */
bool Qmgr::send_api_config_param_node(NodeRecPtr nodePtr)
{
  /* API nodes only: neither data nodes nor management servers */
  const NodeInfo &info = getNodeInfo(nodePtr.i);
  return info.getType() == NodeInfo::API &&
         ndbd_support_api_set_config_param(info.m_version) &&
         nodePtr.p->phase == ZAPI_ACTIVE &&
         nodePtr.p->failState == NORMAL;
}

void Qmgr::sendSET_CONFIG_PARAM_REF(Signal *signal,
                                    Uint32 ref,
                                    Uint32 key,
                                    Uint32 errorCode)
{
  SetConfigParamRef *const sigRef =
    (SetConfigParamRef *)signal->getDataPtrSend();
  sigRef->senderRef = reference();
  sigRef->configParamKey = key;
  sigRef->errorCode = errorCode;
  sendSignal(ref, GSN_SET_CONFIG_PARAM_REF, signal,
             SetConfigParamRef::SignalLength, JBB);
}

void Qmgr::execSET_CONFIG_PARAM_REQ(Signal *signal)
{
  jamEntry();
  /* Only our own CMVMI hands us these (Cmvmi::execSET_CONFIG_PARAM_REQ) */
  const Uint32 sender = signal->getSendersBlockRef();
  if (refToMain(sender) != CMVMI || refToNode(sender) != getOwnNodeId() ||
      signal->getLength() < SetConfigParamReq::ApiSignalLength)
  {
    jam();
    g_eventLogger->warning("SET_CONFIG_PARAM_REQ from 0x%x (length %u)"
                           " ignored: QMGR takes it only from its own CMVMI",
                           signal->getSendersBlockRef(),
                           signal->getLength());
    return;
  }
  const SetConfigParamReq *const req =
    (const SetConfigParamReq *)signal->getDataPtr();
  const Uint32 senderRef = req->senderRef;
  const Uint32 configKey = req->configParamKey;
  const Uint32 valueHigh = req->configParamValueHigh;
  const Uint32 valueLow = req->configParamValueLow;
  const Uint32 targetNodeId = req->targetNodeId;

  if (!SetConfigParamReq::forApiNodes(configKey) ||
      targetNodeId >= MAX_NODES)
  {
    jam();
    sendSET_CONFIG_PARAM_REF(signal, senderRef, configKey, 4);
    return;
  }
  if (m_activate_state != ActivateState::IDLE)
  {
    jam();
    g_eventLogger->info("SET_CONFIG_PARAM_REQ for API nodes (key %u) refused:"
                        " another activate / hostname / parameter request"
                        " is in progress (state %u)",
                        configKey, Uint32(m_activate_state));
    sendSET_CONFIG_PARAM_REF(signal, senderRef, configKey, 5);
    return;
  }

  m_activate_state = ActivateState::HANDLE_SET_API_CONFIG_PARAM;
  m_activate_ref = senderRef;
  m_activate_node_id = targetNodeId;
  m_activate_success = true;
  m_activate_error_code = 0;
  m_set_api_param_key = configKey;
  m_set_api_param_applied = 0;

  for (NodeId nodeId = 1; nodeId < MAX_NODES; nodeId++)
  {
    if (targetNodeId != 0 && nodeId != targetNodeId)
    {
      continue;
    }
    NodeRecPtr nodePtr;
    nodePtr.i = Uint32(nodeId);
    ptrAss(nodePtr, nodeRec);
    if (send_api_config_param_node(nodePtr))
    {
      jam();
      jamLine(nodePtr.i);
      /* The signal buffer still holds the request: rewrite it whole */
      SetConfigParamReq *const fwd =
        (SetConfigParamReq *)signal->getDataPtrSend();
      fwd->senderRef = reference();
      fwd->configParamKey = configKey;
      fwd->configParamValueHigh = valueHigh;
      fwd->configParamValueLow = valueLow;
      fwd->targetNodeId = targetNodeId;
      sendSignal(numberToRef(API_CLUSTERMGR, nodePtr.i),
                 GSN_SET_CONFIG_PARAM_REQ,
                 signal,
                 SetConfigParamReq::ApiSignalLength,
                 JBB);
      m_activate_outstanding++;
      nodePtr.p->m_activate_ongoing = true;
    }
  }
  g_eventLogger->info("SET_CONFIG_PARAM_REQ: config key %u = %llu sent to %u"
                      " API node(s)%s",
                      configKey,
                      (unsigned long long)((Uint64(valueHigh) << 32) |
                                           Uint64(valueLow)),
                      m_activate_outstanding,
                      targetNodeId == 0 ? "" : " (one target)");
  check_set_api_config_param_finished(signal);
}

/**
 * A reply is taken only from an API node this request is waiting for;
 * anything else (no request in progress, a node we did not ask, a reply
 * for another parameter) is logged and ignored, never asserted on, since
 * an API node sends it.
 */
bool Qmgr::accept_api_config_param_reply(Signal *signal, Uint32 senderNodeId)
{
  const SetConfigParamConf *const conf =
    (const SetConfigParamConf *)signal->getDataPtr();
  if (m_activate_state == ActivateState::HANDLE_SET_API_CONFIG_PARAM &&
      senderNodeId > 0 && senderNodeId < MAX_NODES &&
      signal->getLength() >= SetConfigParamConf::SignalLength &&
      conf->configParamKey == m_set_api_param_key)
  {
    NodeRecPtr nodePtr;
    nodePtr.i = senderNodeId;
    ptrAss(nodePtr, nodeRec);
    if (nodePtr.p->m_activate_ongoing)
    {
      return true;
    }
  }
  g_eventLogger->warning("Unexpected SET_CONFIG_PARAM reply (gsn %u) from"
                         " node %u ignored (state %u)",
                         signal->header.theVerId_signalNumber,
                         senderNodeId,
                         Uint32(m_activate_state));
  return false;
}

void Qmgr::execSET_CONFIG_PARAM_CONF(Signal *signal)
{
  jamEntry();
  const Uint32 senderNodeId = refToNode(signal->getSendersBlockRef());
  if (!accept_api_config_param_reply(signal, senderNodeId))
  {
    jam();
    return;
  }
  handle_activate_receive(senderNodeId, m_activate_node_id);
  m_set_api_param_applied++;
  check_set_api_config_param_finished(signal);
}

void Qmgr::execSET_CONFIG_PARAM_REF(Signal *signal)
{
  jamEntry();
  const Uint32 senderNodeId = refToNode(signal->getSendersBlockRef());
  if (!accept_api_config_param_reply(signal, senderNodeId))
  {
    jam();
    return;
  }
  const SetConfigParamRef *const ref =
    (const SetConfigParamRef *)signal->getDataPtr();
  const Uint32 errorCode =
    signal->getLength() >= SetConfigParamRef::SignalLength ? ref->errorCode
                                                           : 0;
  g_eventLogger->info("SET_CONFIG_PARAM_REF from API node %u: config key %u,"
                      " error %u",
                      senderNodeId, m_set_api_param_key, errorCode);
  handle_activate_receive(senderNodeId, m_activate_node_id);
  m_activate_success = false;
  m_activate_error_code = errorCode;
  check_set_api_config_param_finished(signal);
}

void Qmgr::check_set_api_config_param_finished(Signal *signal)
{
  if (m_activate_outstanding != 0)
  {
    jam();
    return;
  }
  if (m_activate_success)
  {
    jam();
    SetConfigParamConf *const conf =
      (SetConfigParamConf *)signal->getDataPtrSend();
    conf->senderRef = reference();
    conf->configParamKey = m_set_api_param_key;
    conf->apiNodesApplied = m_set_api_param_applied;
    sendSignal(m_activate_ref, GSN_SET_CONFIG_PARAM_CONF, signal,
               SetConfigParamConf::ApiSignalLength, JBB);
  }
  else
  {
    jam();
    sendSET_CONFIG_PARAM_REF(signal, m_activate_ref, m_set_api_param_key,
                             m_activate_error_code);
  }
  m_activate_state = ActivateState::IDLE;
  m_activate_node_id = 0;
  m_activate_ref = 0;
  m_activate_success = false;
  m_activate_error_code = 0;
  m_set_api_param_key = 0;
  m_set_api_param_applied = 0;
}

void Qmgr::handle_activate_receive(Uint32 nodeId, Uint32 handleNodeId)
{
  NodeRecPtr nodePtr;
  ndbrequire(m_activate_node_id == handleNodeId);
  nodePtr.i = nodeId;
  ptrCheckGuard(nodePtr, MAX_NODES, nodeRec);
  ndbrequire(nodePtr.p->m_activate_ongoing);
  ndbrequire(m_activate_outstanding > 0);
  nodePtr.p->m_activate_ongoing = false;
  m_activate_outstanding--;
}

void Qmgr::execACTIVATE_CONF(Signal *signal)
{
  jamEntry();
  const ActivateConf* const conf =
    (const ActivateConf *)signal->getDataPtr();
  Uint32 senderNodeId = conf->senderNodeId;
  Uint32 activateNodeId = conf->activateNodeId;
  DEB_ACTIVATE(("ACTIVATE_CONF from %u node: %u",
                senderNodeId,
                activateNodeId));
  handle_activate_receive(senderNodeId, activateNodeId);
  ndbrequire(m_activate_state == ActivateState::HANDLE_ACTIVATE);
  check_activate_finished(signal);
}

void Qmgr::execACTIVATE_REF(Signal *signal)
{
  jamEntry();
  const ActivateRef* const ref =
    (const ActivateRef *)signal->getDataPtr();
  Uint32 senderNodeId = ref->senderNodeId;
  Uint32 activateNodeId = ref->activateNodeId;
  g_eventLogger->info("ACTIVATE_REF from %u node: %u",
                      senderNodeId,
                      activateNodeId);
  handle_activate_receive(senderNodeId, activateNodeId);
  ndbrequire(m_activate_state == ActivateState::HANDLE_ACTIVATE);
  m_activate_success = false;
  check_activate_finished(signal);
}

void Qmgr::execDEACTIVATE_REQ(Signal *signal)
{
  jamEntry();
  const DeactivateReq* const req = (const DeactivateReq *)signal->getDataPtr();
  BlockReference senderRef = req->senderRef;
  Uint32 deactivateNodeId = req->deactivateNodeId;

  DEB_ACTIVATE(("DEACTIVATE_REQ from %x node: %u",
                senderRef,
                deactivateNodeId));
  if (m_activate_state != ActivateState::IDLE ||
      deactivateNodeId == 0 ||
      deactivateNodeId > MAX_NODES)
  {
    jam();
    g_eventLogger->info("DEACTIVATE_REQ failed, state: %u on node: %u",
                        m_activate_state,
                        deactivateNodeId);
    sendDEACTIVATE_REF(signal, senderRef, deactivateNodeId);
    return;
  }
  if (getNodeInfo(deactivateNodeId).getType() != NodeInfo::INVALID) {
    jam();
    g_not_active_nodes.set(deactivateNodeId);
    globalTransporterRegistry.set_active_node(deactivateNodeId, 0, true);
  } else {
    g_eventLogger->info("Deactivate a node not in our config, we play along");
  }

  m_activate_node_id = deactivateNodeId;
  m_activate_ref = senderRef;
  m_activate_state = ActivateState::HANDLE_DEACTIVATE;
  m_activate_success = true;

  for (NodeId nodeId = 1; nodeId < MAX_NODES; nodeId++)
  {
    NodeRecPtr nodePtr;
    nodePtr.i = Uint32(nodeId);
    ptrAss(nodePtr, nodeRec);
    if (send_activate_node(nodePtr))
    {
      jam();
      jamLine(nodePtr.i);
      Uint32 ref = numberToRef(API_CLUSTERMGR, nodePtr.i);
      sendDEACTIVATE_REQ(signal, ref, deactivateNodeId);
      m_activate_outstanding++;
      nodePtr.p->m_activate_ongoing = true;
    }
  }
  DEB_ACTIVATE(("Sent DEACTIVATE_REQ to %u nodes", m_activate_outstanding));
  check_deactivate_finished(signal);
}

void Qmgr::check_deactivate_finished(Signal *signal)
{
  if (m_activate_outstanding == 0)
  {
    jam();
    if (m_activate_success)
    {
      jam();
      sendDEACTIVATE_CONF(signal, m_activate_ref, m_activate_node_id);
    }
    else
    {
      jam();
      sendDEACTIVATE_REF(signal, m_activate_ref, m_activate_node_id);
    }
    m_activate_state = ActivateState::IDLE;
    m_activate_node_id = 0;
    m_activate_ref = 0;
    m_activate_success = false;
  }
}

void Qmgr::execDEACTIVATE_CONF(Signal *signal)
{
  jamEntry();
  const DeactivateConf* const conf =
    (const DeactivateConf *)signal->getDataPtr();
  Uint32 senderNodeId = conf->senderNodeId;
  Uint32 deactivateNodeId = conf->deactivateNodeId;
  DEB_ACTIVATE(("DEACTIVATE_CONF from %u node: %u",
                senderNodeId,
                deactivateNodeId));
  handle_activate_receive(senderNodeId, deactivateNodeId);
  ndbrequire(m_activate_state == ActivateState::HANDLE_DEACTIVATE);
  check_deactivate_finished(signal);
}

void Qmgr::execDEACTIVATE_REF(Signal *signal)
{
  jamEntry();
  const DeactivateRef* const ref =
    (const DeactivateRef *)signal->getDataPtr();
  Uint32 senderNodeId = ref->senderNodeId;
  Uint32 deactivateNodeId = ref->deactivateNodeId;
  g_eventLogger->info("DEACTIVATE_REF from %u node: %u",
                      senderNodeId,
                      deactivateNodeId);
  handle_activate_receive(senderNodeId, deactivateNodeId);
  ndbrequire(m_activate_state == ActivateState::HANDLE_DEACTIVATE);
  m_activate_success = false;
  check_deactivate_finished(signal);
}

void Qmgr::execSET_HOSTNAME_REQ(Signal *signal)
{
  jamEntry();
  const SetHostnameReq* const req =
    (const SetHostnameReq *)signal->getDataPtr();
  BlockReference senderRef = req->senderRef;
  Uint32 changeNodeId = req->changeNodeId;

  ndbrequire(signal->getNoOfSections() == 1);
  SectionHandle handle(this, signal);
  SegmentedSectionPtr ptr;
  ndbrequire(handle.getSection(ptr, 0));

  DEB_ACTIVATE(("SET_HOSTNAME_REQ from %x node: %u",
                senderRef,
                changeNodeId));

  if (changeNodeId > MAX_NODES ||
      changeNodeId == 0 ||
      m_activate_state != ActivateState::IDLE)
  {
    g_eventLogger->info("SET_HOSTNAME_REQ failed, state: %u on node: %u",
                        m_activate_state,
                        changeNodeId);
    releaseSections(handle);
    sendSET_HOSTNAME_REF(signal, senderRef, changeNodeId);
    return;
  }
  if (!g_not_active_nodes.get(changeNodeId))
  {
    g_eventLogger->info("SET_HOSTNAME_REQ failed, node active, on node: %u",
                        changeNodeId);
    releaseSections(handle);
    sendSET_HOSTNAME_REF(signal, senderRef, changeNodeId);
    return;
  }
  union
  {
    char hostname_buf[256];
    Uint32 hostname_buf32[64];
  };
  memset(&hostname_buf[0], 0, 256);
  copy(&hostname_buf32[0], ptr);
  globalTransporterRegistry.set_hostname(changeNodeId, &hostname_buf[0]);
  g_eventLogger->info("SET HOSTNAME of Node %u to %s",
                      changeNodeId,
                      &hostname_buf[0]);

  m_activate_node_id = changeNodeId;
  m_activate_ref = senderRef;
  m_activate_state = ActivateState::HANDLE_SET_HOSTNAME;
  m_activate_success = true;

  for (NodeId nodeId = 1; nodeId < MAX_NODES; nodeId++)
  {
    NodeRecPtr nodePtr;
    nodePtr.i = Uint32(nodeId);
    ptrAss(nodePtr, nodeRec);
    if (send_activate_node(nodePtr))
    {
      jam();
      jamLine(nodePtr.i);
      Uint32 ref = numberToRef(API_CLUSTERMGR, nodePtr.i);
      sendSET_HOSTNAME_REQ(signal, ref, changeNodeId, &handle);
      m_activate_outstanding++;
      nodePtr.p->m_activate_ongoing = true;
    }
  }
  DEB_ACTIVATE(("Sent SET_HOSTNAME_REQ to %u nodes", m_activate_outstanding));
  releaseSections(handle);
  check_set_hostname_finished(signal);
}

void Qmgr::execSET_HOSTNAME_CONF(Signal *signal)
{
  jamEntry();
  const SetHostnameConf* const conf =
    (const SetHostnameConf *)signal->getDataPtr();
  Uint32 senderNodeId = conf->senderNodeId;
  Uint32 changeNodeId = conf->changeNodeId;
  ndbrequire(m_activate_state == ActivateState::HANDLE_SET_HOSTNAME);
  DEB_ACTIVATE(("SET_HOSTNAME_CONF from %u node: %u",
                senderNodeId,
                changeNodeId));
  handle_activate_receive(senderNodeId, changeNodeId);
  check_set_hostname_finished(signal);
}

void Qmgr::execSET_HOSTNAME_REF(Signal *signal)
{
  jamEntry();
  NodeRecPtr nodePtr;
  const SetHostnameRef* const ref =
    (const SetHostnameRef *)signal->getDataPtr();
  Uint32 senderNodeId = ref->senderNodeId;
  Uint32 changeNodeId = ref->changeNodeId;
  g_eventLogger->info("SET_HOSTNAME_REF from %u node: %u",
                      senderNodeId,
                      changeNodeId);
  ndbrequire(m_activate_state == ActivateState::HANDLE_SET_HOSTNAME);
  handle_activate_receive(senderNodeId, changeNodeId);
  m_activate_success = false;
  check_set_hostname_finished(signal);
}

void Qmgr::check_set_hostname_finished(Signal *signal)
{
  if (m_activate_outstanding == 0)
  {
    jam();
    if (m_activate_success)
    {
      jam();
      sendSET_HOSTNAME_CONF(signal, m_activate_ref, m_activate_node_id);
    }
    else
    {
      jam();
      sendSET_HOSTNAME_REF(signal, m_activate_ref, m_activate_node_id);
    }
    m_activate_state = ActivateState::IDLE;
    m_activate_node_id = 0;
    m_activate_ref = 0;
    m_activate_success = false;
  }
}

void Qmgr::sendACTIVATE_REQ(Signal *signal,
                            Uint32 senderRef,
                            NodeId nodeId)
{
  ActivateReq* const req = (ActivateReq*)signal->getDataPtrSend();
  req->activateNodeId = Uint32(nodeId);
  req->senderRef = reference();
  sendSignal(senderRef,
             GSN_ACTIVATE_REQ,
             signal,
             ActivateReq::SignalLength,
             JBB);
}

void Qmgr::sendACTIVATE_CONF(Signal *signal,
                             Uint32 senderRef,
                             NodeId nodeId)
{
  ActivateConf* const conf = (ActivateConf*)signal->getDataPtrSend();
  conf->activateNodeId = Uint32(nodeId);
  conf->senderNodeId = getOwnNodeId();
  conf->senderRef = reference();
  sendSignal(senderRef,
             GSN_ACTIVATE_CONF,
             signal,
             ActivateConf::SignalLength,
             JBB);
}

void Qmgr::sendACTIVATE_REF(Signal *signal,
                            Uint32 senderRef,
                            NodeId nodeId)
{
  ActivateRef* const ref = (ActivateRef*)signal->getDataPtrSend();
  ref->activateNodeId = Uint32(nodeId);
  ref->senderNodeId = getOwnNodeId();
  ref->senderRef = reference();
  sendSignal(senderRef,
             GSN_ACTIVATE_REF,
             signal,
             ActivateRef::SignalLength,
             JBB);
}

void Qmgr::sendDEACTIVATE_REQ(Signal *signal,
                              Uint32 senderRef,
                              NodeId nodeId)
{
  DeactivateReq* const req = (DeactivateReq*)signal->getDataPtrSend();
  req->deactivateNodeId = Uint32(nodeId);
  req->senderRef = reference();
  sendSignal(senderRef,
             GSN_DEACTIVATE_REQ,
             signal,
             DeactivateReq::SignalLength,
             JBB);
}

void Qmgr::sendDEACTIVATE_CONF(Signal *signal,
                               Uint32 senderRef,
                               NodeId nodeId)
{
  DeactivateConf* const conf = (DeactivateConf*)signal->getDataPtrSend();
  conf->deactivateNodeId = Uint32(nodeId);
  conf->senderNodeId = getOwnNodeId();
  conf->senderRef = reference();
  sendSignal(senderRef,
             GSN_DEACTIVATE_CONF,
             signal,
             DeactivateConf::SignalLength,
             JBB);
}

void Qmgr::sendDEACTIVATE_REF(Signal *signal,
                              Uint32 senderRef,
                              NodeId nodeId)
{
  DeactivateRef* const ref = (DeactivateRef*)signal->getDataPtrSend();
  ref->deactivateNodeId = Uint32(nodeId);
  ref->senderNodeId = getOwnNodeId();
  ref->senderRef = reference();
  sendSignal(senderRef,
             GSN_DEACTIVATE_REF,
             signal,
             DeactivateRef::SignalLength,
             JBB);
}

void Qmgr::sendSET_HOSTNAME_REQ(Signal *signal,
                                Uint32 senderRef,
                                NodeId nodeId,
                                SectionHandle *handle)
{
  SetHostnameReq* const req = (SetHostnameReq*)signal->getDataPtrSend();
  req->changeNodeId = Uint32(nodeId);
  req->senderRef = reference();
  sendSignalNoRelease(senderRef,
                      GSN_SET_HOSTNAME_REQ,
                      signal,
                      SetHostnameReq::SignalLength,
                      JBB,
                      handle);
}

void Qmgr::sendSET_HOSTNAME_CONF(Signal *signal,
                                 Uint32 senderRef,
                                 NodeId nodeId)
{
  SetHostnameConf* const conf = (SetHostnameConf*)signal->getDataPtrSend();
  conf->changeNodeId = Uint32(nodeId);
  conf->senderNodeId = getOwnNodeId();
  conf->senderRef = reference();
  sendSignal(senderRef,
             GSN_SET_HOSTNAME_CONF,
             signal,
             SetHostnameConf::SignalLength,
             JBB);
}

void Qmgr::sendSET_HOSTNAME_REF(Signal *signal,
                                Uint32 senderRef,
                                NodeId nodeId)
{
  SetHostnameRef* const ref = (SetHostnameRef*)signal->getDataPtrSend();
  ref->changeNodeId = Uint32(nodeId);
  ref->senderNodeId = getOwnNodeId();
  ref->senderRef = reference();
  sendSignal(senderRef,
             GSN_SET_HOSTNAME_REF,
             signal,
             SetHostnameRef::SignalLength,
             JBB);
}

void Qmgr::checkStartInterface(Signal* signal, NDB_TICKS now)
{
  NodeRecPtr nodePtr;
  /*------------------------------------------------------------------------*/
  // This method is called once per second. After a disconnect we wait at
  // least three seconds before allowing new connects. We will also ensure
  // that handling of the failure is completed before we allow new connections.
  /*------------------------------------------------------------------------*/
  jam();
  for (nodePtr.i = 1; nodePtr.i < MAX_NODES; nodePtr.i++) {
    ptrAss(nodePtr, nodeRec);
    Uint32 type = getNodeInfo(nodePtr.i).m_type;
    if (nodePtr.p->phase == ZFAIL_CLOSING) {
      jamLine(nodePtr.i);
      set_hb_count(nodePtr.i)++;
      if (c_connectedNodes.get(nodePtr.i)) {
        jam();
        /*-------------------------------------------------------------------*/
        // We need to ensure that the connection is not restored until it has
        // been disconnected for at least three seconds.
        /*-------------------------------------------------------------------*/
        set_hb_count(nodePtr.i) = 0;
      }  // if
      if ((get_hb_count(nodePtr.i) > 3) && (nodePtr.p->failState == NORMAL)) {
        /**------------------------------------------------------------------
         * WE HAVE DISCONNECTED THREE SECONDS AGO. WE ARE NOW READY TO
         * CONNECT AGAIN AND ACCEPT NEW REGISTRATIONS FROM THIS NODE.
         * WE WILL NOT ALLOW CONNECTIONS OF API NODES UNTIL API FAIL HANDLING
         * IS COMPLETE.
         *-------------------------------------------------------------------*/
        nodePtr.p->failState = NORMAL;
        nodePtr.p->m_secret = 0;
        switch (type) {
          case NodeInfo::DB:
            jam();
            nodePtr.p->phase = ZINIT;
            DEB_STARTUP(("2:phase(%u) = ZINIT", nodePtr.i));
            break;
          case NodeInfo::MGM:
            jam();
            nodePtr.p->phase = ZAPI_INACTIVE;
            break;
          case NodeInfo::API:
            jam();
            if (c_allow_api_connect) {
              jam();
              nodePtr.p->phase = ZAPI_INACTIVE;
              break;
            } else {
              /**
               * Dont allow API node to connect before c_allow_api_connect
               */
              jam();
              set_hb_count(nodePtr.i) = 3;
              continue;
            }
        }

        set_hb_count(nodePtr.i) = 0;
        if (!g_not_active_nodes.get(nodePtr.i)) {
          jam();
          NodeRecPtr myNodePtr;
          myNodePtr.i = getOwnNodeId();
          ptrAss(myNodePtr, nodeRec);
          /**
           * Before start phase 1 (own phase ZINIT) we only talk to the
           * management servers. Communication to data nodes is opened at
           * CM_INFOCONF, so a data node waits until then: opening it here
           * would be a second OPEN_COMORD for it, and execCONNECT_REP
           * accepts only management servers in ZINIT.
           *
           * A management server must be opened again here also in ZINIT.
           * Nothing in start phase 1 opens it, and a node that waits for
           * its start order gets that order from a management server. If
           * the management server restarts meanwhile and we do not open
           * communication to it again, this node can never be started.
           */
          if (myNodePtr.p->phase != ZINIT || type == NodeInfo::MGM) {
            jam();
            g_eventLogger->info("Open communication to node %u after"
                                " disconnect", nodePtr.i);
            signal->theData[0] = 0;
            signal->theData[1] = nodePtr.i;
            sendSignal(TRPMAN_REF, GSN_OPEN_COMORD, signal, 2, JBB);
          } else {
            jam();
            g_eventLogger->info("Open communication to active node %u when"
                                " we reach start phase 1", nodePtr.i);
          }
        }
      } else {
        jam();
        const Uint32 secondsElapsed = get_hb_count(nodePtr.i);
        bool generateDelayLog =
            (secondsElapsed && ((secondsElapsed % 30) == 0));

        if (getNodeInfo(nodePtr.i).m_type == NodeInfo::DB) {
          if (generateDelayLog) {
            jam();
            char buf[256];
            BaseString::snprintf(buf, sizeof(buf),
                                 "Failure handling of node %d has not completed"
                                 " in %d seconds - state = %d",
                                 nodePtr.i, secondsElapsed,
                                 nodePtr.p->failState);
            warningEvent("%s", buf);

            /**
             * Also dump DIH nf-state
             */
            signal->theData[0] = DumpStateOrd::LogNodeFailProgress;
            signal->theData[1] = nodePtr.i;
            sendSignal(DBDIH_REF, GSN_DUMP_STATE_ORD, signal, 2, JBB);

            /* Dump DICT state */
            sendSignal(DBDICT_REF, GSN_DUMP_STATE_ORD, signal, 2, JBB);
          }
        } else {
          /* API/MGMD */

          /* Check which timeout value to use, 0 means no limit at all */
          Uint32 maxSeconds = c_apiFailureTimeoutSecs;
          if (maxSeconds > 0 &&
              nodePtr.p->failState == WAITING_FOR_API_FAILCONF) {
            /* Check if we are waiting for DICT */
            for (Uint32 i = 0; i < NDB_ARRAY_SIZE(nodePtr.p->m_failconf_blocks);
                 i++) {
              if (nodePtr.p->m_failconf_blocks[i] == DBDICT) {
                /* DICT failure handling time can include
                 * Schema Transaction rollback/forward
                 */
                maxSeconds = (7 * 24 * 60 * 60);
                break;
              }
            }
          }
          const Uint32 remainSecs =
              ((maxSeconds > 0) ? (secondsElapsed >= maxSeconds
                                       ? 0
                                       : maxSeconds - secondsElapsed)
                                : UINT32_MAX);

          const bool escalate = (remainSecs == 0);
          generateDelayLog |= (remainSecs == 5 || escalate);

          if (generateDelayLog) {
            jam();
            char buf[256];
            BaseString::snprintf(buf, sizeof(buf),
                                 "Failure handling of api %u has not completed"
                                 " in %d seconds.  Limit %u - state = %d",
                                 nodePtr.i, secondsElapsed, maxSeconds,
                                 nodePtr.p->failState);
            warningEvent("%s", buf);
            if (nodePtr.p->failState == WAITING_FOR_API_FAILCONF) {
              jam();
              static_assert(NDB_ARRAY_SIZE(nodePtr.p->m_failconf_blocks) == 5);
              BaseString::snprintf(buf, sizeof(buf),
                                   "  Waiting for blocks: %u %u %u %u %u",
                                   nodePtr.p->m_failconf_blocks[0],
                                   nodePtr.p->m_failconf_blocks[1],
                                   nodePtr.p->m_failconf_blocks[2],
                                   nodePtr.p->m_failconf_blocks[3],
                                   nodePtr.p->m_failconf_blocks[4]);
              warningEvent("%s", buf);

              /* Ask delayed block(s) to explain themselves */
              for (Uint32 i = 0;
                   i < NDB_ARRAY_SIZE(nodePtr.p->m_failconf_blocks); i++) {
                if (nodePtr.p->m_failconf_blocks[i] != 0) {
                  signal->theData[0] = DumpStateOrd::LogNodeFailProgress;
                  signal->theData[1] = nodePtr.i;
                  const Uint32 dstRef =
                      numberToRef(nodePtr.p->m_failconf_blocks[i], 0);
                  sendSignal(dstRef, GSN_DUMP_STATE_ORD, signal, 2, JBB);
                }
              }
            }
          }

          if (escalate) {
            g_eventLogger->error(
                "Failure handling of api %u has not completed "
                "in %d seconds.  Limit %d - state = %d blocks "
                "%u %u %u %u %u",
                nodePtr.i, secondsElapsed, maxSeconds, nodePtr.p->failState,
                nodePtr.p->m_failconf_blocks[0],
                nodePtr.p->m_failconf_blocks[1],
                nodePtr.p->m_failconf_blocks[2],
                nodePtr.p->m_failconf_blocks[3],
                nodePtr.p->m_failconf_blocks[4]);

            CRASH_INSERTION(961);  // Safe exit for testing
            char buf[100];
            BaseString::snprintf(
                buf, sizeof(buf),
                "Exceeded limit of %u seconds handling failure of Api node %u.",
                maxSeconds, nodePtr.i);
            progError(__LINE__, NDBD_EXIT_API_FAIL_HANDLING_TIMEOUT, buf);
          }
        }
      }
    } else if (((type == NodeInfo::DB && nodePtr.p->phase == ZINIT) ||
                ((type == NodeInfo::API || type == NodeInfo::MGM) &&
                 nodePtr.p->phase == ZAPI_INACTIVE)) &&
               nodePtr.p->m_secret != 0 &&
               NdbTick_Compare(now, nodePtr.p->m_alloc_timeout) > 0) {
      jam();
      nodePtr.p->m_secret = 0;
      warningEvent("Releasing node id allocation for node %u", nodePtr.i);
    }
  }  // for
  return;
}  // Qmgr::checkStartInterface()

/**-------------------------------------------------------------------------
 * This method is called when a DISCONNECT_REP signal arrived which means that
 * the API node is gone and we want to release resources in TC/DICT blocks.
 *---------------------------------------------------------------------------*/
void Qmgr::sendApiFailReq(Signal *signal, Uint16 failedNodeNo, bool sumaOnly) {
  jamEntry();
  signal->theData[0] = failedNodeNo;
  signal->theData[1] = QMGR_REF;

  /* We route the ApiFailReq signals via CMVMI
   * This is done to ensure that they are received after
   * any pending signals from the failed Api node when
   * running ndbmtd, as these signals would be enqueued from
   * the thread running CMVMI
   */
  Uint32 routedSignalSectionI = RNIL;
  ndbrequire(appendToSection(routedSignalSectionI, &signal->theData[0], 2));
  SectionHandle handle(this, routedSignalSectionI);

  /* RouteOrd data */
  RouteOrd *routeOrd = (RouteOrd *)&signal->theData[0];
  routeOrd->srcRef = reference();
  routeOrd->gsn = GSN_API_FAILREQ;
  routeOrd->from = failedNodeNo;

  NodeRecPtr failedNodePtr;
  failedNodePtr.i = failedNodeNo;
  ptrCheckGuard(failedNodePtr, MAX_NODES, nodeRec);
  failedNodePtr.p->failState = WAITING_FOR_API_FAILCONF;

  /* Send ROUTE_ORD signals to CMVMI via JBA
   * CMVMI will then immediately send the API_FAILREQ
   * signals to the destination block(s) using JBB
   * These API_FAILREQ signals will be sent *after*
   * any JBB signals enqueued from the failed API
   * by the CMVMI thread.
   */
  if (!sumaOnly) {
    jam();
    add_failconf_block(failedNodePtr, DBTC);
    routeOrd->dstRef = DBTC_REF;
    sendSignalNoRelease(TRPMAN_REF, GSN_ROUTE_ORD, signal,
                        RouteOrd::SignalLength, JBA, &handle);

    add_failconf_block(failedNodePtr, DBDICT);
    routeOrd->dstRef = DBDICT_REF;
    sendSignalNoRelease(TRPMAN_REF, GSN_ROUTE_ORD, signal,
                        RouteOrd::SignalLength, JBA, &handle);

    add_failconf_block(failedNodePtr, DBSPJ);
    routeOrd->dstRef = DBSPJ_REF;
    sendSignalNoRelease(TRPMAN_REF, GSN_ROUTE_ORD, signal,
                        RouteOrd::SignalLength, JBA, &handle);
  }

  /* Suma always notified */
  add_failconf_block(failedNodePtr, SUMA);
  routeOrd->dstRef = SUMA_REF;
  sendSignal(TRPMAN_REF, GSN_ROUTE_ORD, signal, RouteOrd::SignalLength, JBA,
             &handle);
}  // Qmgr::sendApiFailReq()

void Qmgr::execAPI_FAILREQ(Signal *signal) {
  jamEntry();
  NodeRecPtr failedNodePtr;
  failedNodePtr.i = signal->theData[0];
  // signal->theData[1] == QMGR_REF
  ptrCheckGuard(failedNodePtr, MAX_NODES, nodeRec);

  Uint32 type = getNodeInfo(failedNodePtr.i).getType();
  ndbrequire(type != NodeInfo::DB);

  if (type == NodeInfo::API || type == NodeInfo::MGM) {
    jam();
    api_failed(signal, signal->theData[0], AFC_Notification,
               signal->getSendersBlockRef());
  } else {
    /**
     * If we have changed the config and removed API node ids from the
     * configuration, another node might see an API node failing, since
     * we don't even have it in our configuration we need not do anything.
     * Should be a very rare event when a config is changed during some
     * upgrade.
     */
    g_eventLogger->info("Failure of an API node which isn't in our config");
  }
}

void Qmgr::execAPI_FAILCONF(Signal *signal) {
  NodeRecPtr failedNodePtr;

  jamEntry();
  failedNodePtr.i = signal->theData[0];
  ptrCheckGuard(failedNodePtr, MAX_NODES, nodeRec);

  Uint32 block = refToMain(signal->theData[1]);
  if (failedNodePtr.p->failState != WAITING_FOR_API_FAILCONF ||
      !remove_failconf_block(failedNodePtr, block)) {
    jam();
    char logbuf[512] = "";
    for (Uint32 i = 0; i < NDB_ARRAY_SIZE(failedNodePtr.p->m_failconf_blocks);
         i++) {
      BaseString::snappend(logbuf, 512, "%u ",
                           failedNodePtr.p->m_failconf_blocks[i]);
    }
    g_eventLogger->info(
        "execAPI_FAILCONF from %u failedNodePtr.p->failState = %d blocks: %s",
        block, (Uint32)(failedNodePtr.p->failState), logbuf);
    systemErrorLab(signal, __LINE__);
  }  // if

  if (is_empty_failconf_block(failedNodePtr)) {
    jam();
    /**
     * When we set this state, connection will later be opened
     *   in checkStartInterface
     */
    failedNodePtr.p->failState = NORMAL;

    /**
     * Reset m_version only after all blocks has responded with API_FAILCONF
     *   so that no block risks reading 0 as node-version
     */
    setNodeInfo(failedNodePtr.i).m_version = 0;
    setNodeInfo(failedNodePtr.i).m_mysql_version = 0;
    recompute_version_info(getNodeInfo(failedNodePtr.i).m_type);
  }
  return;
}  // Qmgr::execAPI_FAILCONF()

void Qmgr::add_failconf_block(NodeRecPtr nodePtr, Uint32 block) {
  // Check that it does not already exists!!
  Uint32 pos = 0;
  for (; pos < NDB_ARRAY_SIZE(nodePtr.p->m_failconf_blocks); pos++) {
    jam();
    if (nodePtr.p->m_failconf_blocks[pos] == 0) {
      jam();
      break;
    } else if (nodePtr.p->m_failconf_blocks[pos] == block) {
      jam();
      break;
    }
  }

  ndbrequire(pos != NDB_ARRAY_SIZE(nodePtr.p->m_failconf_blocks));
  ndbassert(nodePtr.p->m_failconf_blocks[pos] != block);
  if (nodePtr.p->m_failconf_blocks[pos] == block) {
    jam();
    /**
     * Already in list!!
     */
#ifdef ERROR_INSERT
    ndbabort();
#endif
    return;
  }
  ndbrequire(nodePtr.p->m_failconf_blocks[pos] == 0);
  nodePtr.p->m_failconf_blocks[pos] = block;
}

bool Qmgr::remove_failconf_block(NodeRecPtr nodePtr, Uint32 block) {
  // Check that it does exists!!
  Uint32 pos = 0;
  for (; pos < NDB_ARRAY_SIZE(nodePtr.p->m_failconf_blocks); pos++) {
    jam();
    if (nodePtr.p->m_failconf_blocks[pos] == 0) {
      jam();
      break;
    } else if (nodePtr.p->m_failconf_blocks[pos] == block) {
      jam();
      break;
    }
  }

  if (pos == NDB_ARRAY_SIZE(nodePtr.p->m_failconf_blocks) ||
      nodePtr.p->m_failconf_blocks[pos] != block) {
    jam();
    /**
     * Not found!!
     */
    return false;
  }

  nodePtr.p->m_failconf_blocks[pos] = 0;
  for (pos++; pos < NDB_ARRAY_SIZE(nodePtr.p->m_failconf_blocks); pos++) {
    jam();
    nodePtr.p->m_failconf_blocks[pos - 1] = nodePtr.p->m_failconf_blocks[pos];
  }

  return true;
}

bool Qmgr::is_empty_failconf_block(NodeRecPtr nodePtr) const {
  return nodePtr.p->m_failconf_blocks[0] == 0;
}

void Qmgr::execNDB_FAILCONF(Signal *signal) {
  NodeRecPtr failedNodePtr;
  NodeRecPtr nodePtr;

  jamEntry();
  failedNodePtr.i = signal->theData[0];

  if (ERROR_INSERTED(930)) {
    CLEAR_ERROR_INSERT_VALUE;
    infoEvent("Discarding NDB_FAILCONF for %u", failedNodePtr.i);
    return;
  }

  ptrCheckGuard(failedNodePtr, MAX_NDB_NODES, nodeRec);
  if (failedNodePtr.p->failState == WAITING_FOR_NDB_FAILCONF) {
    g_eventLogger->info("Node %u has completed node fail handling",
                        failedNodePtr.i);
    failedNodePtr.p->failState = NORMAL;
  } else {
    jam();

    char buf[100];
    BaseString::snprintf(
        buf, 100, "Received NDB_FAILCONF for node %u with state: %d %d",
        failedNodePtr.i, failedNodePtr.p->phase, failedNodePtr.p->failState);
    progError(__LINE__, 0, buf);
    systemErrorLab(signal, __LINE__);
  }  // if

  if (cpresident == getOwnNodeId()) {
    jam();

    CRASH_INSERTION(936);
  }

  /**
   * Reset node version only after all blocks has handled the failure
   *   so that no block risks reading 0 as node version
   */
  setNodeInfo(failedNodePtr.i).m_version = 0;
  setNodeInfo(failedNodePtr.i).m_mysql_version = 0;
  recompute_version_info(NodeInfo::DB);

  /**
   * Prepare a NFCompleteRep and send to all connected API's
   * They can then abort all transaction waiting for response from
   * the failed node
   *
   * NOTE: This is sent from all nodes, as otherwise we would need
   *       take-over if cpresident dies before sending this
   */
  NFCompleteRep *const nfComp = (NFCompleteRep *)&signal->theData[0];
  nfComp->blockNo = QMGR_REF;
  nfComp->nodeId = getOwnNodeId();
  nfComp->failedNodeId = failedNodePtr.i;

  jam();
  for (nodePtr.i = 1; nodePtr.i < MAX_NODES; nodePtr.i++) {
    ptrAss(nodePtr, nodeRec);
    if (nodePtr.p->phase == ZAPI_ACTIVE) {
      jamLine(nodePtr.i);
      sendSignal(nodePtr.p->blockRef, GSN_NF_COMPLETEREP, signal,
                 NFCompleteRep::SignalLength, JBB);
    }  // if
  }    // for
  return;
}  // Qmgr::execNDB_FAILCONF()

void Qmgr::execNF_COMPLETEREP(Signal *signal) {
  jamEntry();
  NFCompleteRep rep = *(NFCompleteRep *)signal->getDataPtr();
  if (rep.blockNo != DBTC) {
    jam();
    ndbassert(false);
    return;
  }

  /**
   * This is a simple way of having ndbapi to get
   * earlier information that transactions can be aborted
   */
  signal->theData[0] = rep.failedNodeId;
  // The below entries are not used by NdbAPI.
  signal->theData[1] = reference();
  signal->theData[2] = 0;  // Unknown failure number
  NodeRecPtr nodePtr;
  for (nodePtr.i = 1; nodePtr.i < MAX_NODES; nodePtr.i++) {
    ptrAss(nodePtr, nodeRec);
    if (nodePtr.p->phase == ZAPI_ACTIVE) {
      jamLine(nodePtr.i);
      sendSignal(nodePtr.p->blockRef, GSN_TAKE_OVERTCCONF, signal,
                 TakeOverTcConf::SignalLength, JBB);
    }  // if
  }    // for
  return;
}

/*******************************/
/* DISCONNECT_REP             */
/*******************************/
const char *lookupConnectionError(Uint32 err);

void Qmgr::execDISCONNECT_REP(Signal *signal) {
  jamEntry();
  const DisconnectRep *const rep = (DisconnectRep *)&signal->theData[0];
  if (ERROR_INSERT_VALUE >= 951 && ERROR_INSERT_VALUE <= 960) {
    CRASH_INSERTION3();
  }
  const Uint32 nodeId = rep->nodeId;
  const Uint32 err = rep->err;
  const NodeInfo nodeInfo = getNodeInfo(nodeId);
  c_connectedNodes.clear(nodeId);
  DEB_STARTUP(("connectedNodes(%u) cleared", nodeId));

  if (nodeInfo.getType() == NodeInfo::DB) {
    c_readnodes_nodes.clear(nodeId);
    c_known_members.clear(nodeId);
    c_waits_for_leaving_nodes.clear(nodeId);

    if (ERROR_INSERTED(942)) {
      g_eventLogger->info(
          "DISCONNECT_REP received from data node %u - crash insertion",
          nodeId);
      CRASH_INSERTION(942);
    }
  }

  {
    NodeRecPtr disc_nodePtr;
    disc_nodePtr.i = nodeId;
    ptrCheckGuard(disc_nodePtr, MAX_NODES, nodeRec);

    disc_nodePtr.p->m_is_activate_trp_ready_for_me = false;
    disc_nodePtr.p->m_is_activate_trp_ready_for_other = false;
    disc_nodePtr.p->m_is_multi_trp_setup = false;
    disc_nodePtr.p->m_is_freeze_thread_completed = false;
    disc_nodePtr.p->m_is_ready_to_switch_trp = false;
    disc_nodePtr.p->m_is_preparing_switch_trp = false;
    disc_nodePtr.p->m_is_using_multi_trp = false;
    disc_nodePtr.p->m_set_up_multi_trp_started = false;
    disc_nodePtr.p->m_used_num_multi_trps = 0;
    disc_nodePtr.p->m_multi_trp_blockref = 0;
    disc_nodePtr.p->m_check_multi_trp_connect_loop_count = 0;
    disc_nodePtr.p->m_num_activated_trps = 0;
    if (disc_nodePtr.p->m_is_in_same_nodegroup) {
      jam();
      DEB_MULTI_TRP(
          ("Change neighbour node setup for node %u", disc_nodePtr.i));
      check_no_multi_trp(signal, disc_nodePtr.i);
      startChangeNeighbourNode();
      setNeighbourNode(disc_nodePtr.i);
      endChangeNeighbourNode();
    }
  }

  NodeRecPtr nodePtr;
  nodePtr.i = getOwnNodeId();
  ptrCheckGuard(nodePtr, MAX_NODES, nodeRec);

  char buf[500];
  /**
   * A node that has not joined the cluster may fail without failing our
   * start, see start_survives_disconnect.
   */
  const bool survives = nodeInfo.getType() == NodeInfo::DB &&
                        getNodeState().startLevel < NodeState::SL_STARTED &&
                        !getNodeState().getNodeRecovered() &&
                        start_survives_disconnect(nodeId);
  if (survives) {
    jam();
    g_eventLogger->info(
        "Node %u disconnected before it joined the cluster, this node goes"
        " on starting",
        nodeId);
    if (c_known_president == nodeId) {
      jam();
      /* The other members tell us the next one when we ask again */
      c_known_president = ZNIL;
    }
  }
  /**
   * A node that has reached the restart barrier in start phase 110 is
   * fully recovered although it has not yet reported started; it
   * survives the disconnect and participates in the normal node
   * failure handling instead of dying here (RONDB-1096).
   */
  if (nodeInfo.getType() == NodeInfo::DB &&
      getNodeState().startLevel < NodeState::SL_STARTED &&
      !getNodeState().getNodeRecovered() && !survives) {
    jam();
    CRASH_INSERTION(932);
    CRASH_INSERTION(938);
    CRASH_INSERTION(944);
    CRASH_INSERTION(946);
    BaseString::snprintf(buf, 500, "Node %u disconnected in phase: %u. Since "
                         "node %u is a data node and this node hasn't finished "
                         "starting up, this node will now exit. You will see a "
                         "stack trace, but this is expected, not a bug.",
                         nodeId,
                         nodePtr.p->phase,
                         nodeId);
    progError(__LINE__, NDBD_EXIT_SR_OTHERNODEFAILED, buf);
    ndbabort();
  }

  if (getNodeInfo(nodeId).getType() != NodeInfo::DB) {
    jam();
    api_failed(signal, nodeId, AFC_Disconnect, 0);
    return;
  }

  if (survives && nodePtr.p->phase == ZSTARTING) {
    jam();
    /* Neither of us has joined, see start_survives_disconnect */
    node_failed(signal, nodeId);
    return;
  }

  switch(nodePtr.p->phase) {
  case ZRUNNING:
    jam();
    break;
  case ZINIT:
    ndbabort();
  case ZSTARTING:
    BaseString::snprintf(buf, 500, "Node %u disconnected while this node was "
                         "in phase ZSTARTING. This node will now exit. You will "
                         "see a stack trace, but this is expected, not a bug. "
                         "Disconnect error from %u: %s.",
                         nodeId, nodeId, lookupConnectionError(err));
    progError(__LINE__, NDBD_EXIT_CONNECTION_SETUP_FAILED, buf);
  case ZPREPARE_FAIL:
    ndbabort();
  case ZFAIL_CLOSING:
    BaseString::snprintf(buf, 500, "Node %u disconnected while this node was "
                         "in phase ZFAIL_CLOSING. This node will now exit. You "
                         "will see a stack trace, but this is expected, not a "
                         "bug.",
                         nodeId);
    progError(__LINE__, NDBD_EXIT_SR_OTHERNODEFAILED, buf);
    ndbabort();
  case ZAPI_ACTIVATION_ONGOING:
    BaseString::snprintf(buf, 500, "Node %u disconnected while this node was "
                         "in phase ZAPI_ACTIVATION_ONGOING. This node will now "
                         "exit. You will see a stack trace, but this is "
                         "expected, not a bug.",
                         nodeId);
    progError(__LINE__, NDBD_EXIT_SR_OTHERNODEFAILED, buf);
    ndbabort();
  case ZAPI_ACTIVE:
    BaseString::snprintf(buf, 500, "Node %u disconnected while this node was "
                         "in phase ZAPI_ACTIVE. This node will now exit. You "
                         "will see a stack trace, but this is expected, not a "
                         "bug.",
                         nodeId);
    progError(__LINE__, NDBD_EXIT_SR_OTHERNODEFAILED, buf);
    ndbabort();
  case ZAPI_INACTIVE:
  {
    BaseString::snprintf(buf, 500, "Node %u disconnected while this node was "
                         "in phase ZAPI_INACTIVE. This node will now exit. You "
                         "will see a stack trace, but this is expected, not a "
                         "bug.",
                         nodeId);
    progError(__LINE__, NDBD_EXIT_SR_OTHERNODEFAILED, buf);
  }
  }

  if (ERROR_INSERTED(939) && ERROR_INSERT_EXTRA == nodeId) {
    g_eventLogger->info(
        "Ignoring DISCONNECT_REP for node %u that was force disconnected",
        nodeId);
    CLEAR_ERROR_INSERT_VALUE;
    return;
  }

  node_failed(signal, nodeId);
}  // DISCONNECT_REP

/**
 * Does a node that has not started survive that the data node nodeId
 * disconnects? Not when nodeId is a member, the start then fails as
 * before. A node that has not joined the cluster is allowed to fail, see
 * the protocol description at CM_INFOCONF. A member survives it, and so
 * does a node that has not joined either but is connected to the
 * president: it depends on the members only. A node that knows no
 * president is in the election, which counts the nodes it hears from.
 *
 * A node that waits to be included also survives that the president
 * itself disconnects, as long as it is connected to another member: that
 * cluster gets a new president, which includes it. This is what happens
 * when the president stops while the node waits for that, see
 * get_leaving_nodes. Once the president has accepted it with CM_REGCONF
 * the node goes down with the president, as the members also fail it then
 * (fail_starting_nodes).
 */
bool Qmgr::start_survives_disconnect(Uint32 nodeId) const {
  if (c_clusterNodes.get(nodeId)) {
    return false;
  }
  NodeRecPtr myNodePtr;
  myNodePtr.i = getOwnNodeId();
  ptrAss(myNodePtr, nodeRec);
  if (myNodePtr.p->phase == ZRUNNING) {
    return true;
  }
  if (myNodePtr.p->phase != ZSTARTING) {
    return false;
  }
  const Uint32 president =
      (cpresident != ZNIL) ? Uint32(cpresident) : Uint32(c_known_president);
  if (president != ZNIL && president != nodeId &&
      c_connectedNodes.get(president)) {
    return true;
  }
  if (cpresident != ZNIL) {
    return false;
  }
  NdbNodeBitmask members = c_known_members;
  members.clear(nodeId);
  return !members.isclear();
}

/**
 * President: the members that are about to leave the cluster. No starting
 * node is included until they are gone: it would exit when they
 * disconnect. These are the nodes that DBDIH has permitted to stop
 * gracefully, this node can be one of them, and the failed nodes whose
 * failure is not committed yet. The latter are still in c_clusterNodes,
 * CM_REGCONF would present them to the starting node as members although
 * it may have seen them disconnect already.
 *
 * A graceful stop that a failed master had permitted is not known in DBDIH
 * here, the new master does not take over that knowledge. If it is this node
 * that stops, its own node state tells. NDBCNTR would refuse the start of a
 * node that was included now (CntrStartRef::StopInProgress), and that node
 * would exit.
 */
NdbNodeBitmask Qmgr::get_leaving_nodes() const {
  NdbNodeBitmask nodes = c_dbdih->get_stopping_nodes();
  const NodeState &state = getNodeState();
  if (state.startLevel >= NodeState::SL_STOPPING_1 &&
      !state.stopping.systemShutdown) {
    nodes.set(getOwnNodeId());
  }
  NodeRecPtr nodePtr;
  for (nodePtr.i = 1; nodePtr.i < MAX_NDB_NODES; nodePtr.i++) {
    if (!c_clusterNodes.get(nodePtr.i)) continue;
    ptrAss(nodePtr, nodeRec);
    if (nodePtr.p->phase != ZRUNNING) {
      nodes.set(nodePtr.i);
    }
  }
  return nodes;
}

bool Qmgr::is_including_node() const {
  return cpresident == getOwnNodeId() && c_start.m_startNode != 0 &&
         c_start.m_gsn == GSN_CM_ADD;
}

/**
 * The starting node disconnected before it joined the cluster. Returns
 * false when it fails as a member (bug#42422): when the president has
 * started to commit its inclusion, or when not every node can abort an
 * inclusion.
 *
 * The president aborts the inclusion. A member leaves the decision to the
 * president and keeps the node starting, without a connection, until
 * CM_ADD(Abort), CM_ADD(AddCommit) or PREP_FAILREQ says what happened to
 * it: on its own it could decide otherwise than the president, which may
 * have committed the inclusion already.
 */
bool Qmgr::lost_starting_node(Signal *signal, NodeRecPtr nodePtr) {
  const Uint32 nodeId = nodePtr.i;
  if (cpresident == getOwnNodeId()) {
    if (c_start.m_startNode != nodeId || c_start.m_gsn != GSN_CM_ADD ||
        c_start.m_committing || !all_support_cm_add_abort(nodeId)) {
      jam();
      return false;
    }
    jam();
    warningEvent(
        "Node %u disconnected before it was included in the cluster."
        " Aborting its inclusion",
        nodeId);
    abort_starting_node(signal, nodePtr);
    /* Now in ZINIT */
    node_failed(signal, nodeId);
    return true;
  }
  if (cpresident == ZNIL || cprepFailedNodes.get(nodeId) ||
      !ndbd_support_cm_add_abort(getNodeInfo(cpresident).m_version)) {
    jam();
    return false;
  }
  jam();
  c_lost_starting_nodes.set(nodeId);
  g_eventLogger->info(
      "Node %u disconnected before it was included in the cluster,"
      " president node %u decides whether it joined",
      nodeId, cpresident);
  return true;
}

void Qmgr::node_failed(Signal *signal, Uint16 aFailedNode) {
  NodeRecPtr failedNodePtr;
  /**------------------------------------------------------------------------
   *   A COMMUNICATION LINK HAS BEEN DISCONNECTED. WE MUST TAKE SOME ACTION
   *   DUE TO THIS.
   *-----------------------------------------------------------------------*/
  failedNodePtr.i = aFailedNode;
  ptrCheckGuard(failedNodePtr, MAX_NODES, nodeRec);
  failedNodePtr.p->m_secret = 0;  // Not yet Uint64(rand()) << 32 + rand();

  ndbrequire(getNodeInfo(failedNodePtr.i).getType() == NodeInfo::DB);

  /**---------------------------------------------------------------------
   *   THE OTHER NODE IS AN NDB NODE, WE HANDLE IT AS IF A HEARTBEAT
   *   FAILURE WAS DISCOVERED.
   *---------------------------------------------------------------------*/
  switch (failedNodePtr.p->phase) {
    case ZRUNNING:
      jam();
      failReportLab(signal, aFailedNode, FailRep::ZLINK_FAILURE,
                    getOwnNodeId());
      return;
    case ZSTARTING:
      if (lost_starting_node(signal, failedNodePtr)) {
        jam();
        return;
      }
      /**
       * bug#42422
       *   Force "real" failure handling
       */
      jam();
      DEB_MULTI_TRP(("Node %u in ZRUNNING, failedNode", failedNodePtr.i));
      failedNodePtr.p->phase = ZRUNNING;
      DEB_STARTUP(("4:phase(%u) = ZRUNNING", failedNodePtr.i));
      failReportLab(signal, aFailedNode, FailRep::ZLINK_FAILURE,
                    getOwnNodeId());
      return;
    case ZFAIL_CLOSING:  // Close already in progress
      jam();
      return;
    case ZPREPARE_FAIL:  // PREP_FAIL already sent CLOSE_COMREQ
      jam();
      return;
    case ZINIT: {
      jam();
      if (cpresident == getOwnNodeId() &&
          c_start.m_starting_nodes.get(failedNodePtr.i) &&
          !start_waits_for_node(failedNodePtr.i)) {
        jam();
        /**
         * A node of the cluster start that is not included disconnected,
         * the start no longer waits for it, as in abort_starting_node.
         */
        c_start.m_starting_nodes.clear(failedNodePtr.i);
        if (c_start.m_starting_nodes.isclear()) {
          jam();
          sendSttorryLab(signal, true);
        }
      }
      /*---------------------------------------------------------------------*/
      // The other node is still not in the cluster but disconnected.
      // We must restart communication in three seconds.
      /*---------------------------------------------------------------------*/
      failedNodePtr.p->failState = NORMAL;
      failedNodePtr.p->phase = ZFAIL_CLOSING;
      DEB_STARTUP(("phase(%u) = ZFAIL_CLOSING", failedNodePtr.i));
      set_hb_count(failedNodePtr.i) = 0;

      CloseComReqConf *const closeCom = (CloseComReqConf *)&signal->theData[0];

      closeCom->xxxBlockRef = reference();
      closeCom->requestType = CloseComReqConf::RT_NO_REPLY;
      closeCom->failNo = 0;
      closeCom->noOfNodes = 1;
      closeCom->failedNodeId = failedNodePtr.i;
      closeCom->m_dbHbSender = cneighbourl;
      sendSignal(TRPMAN_REF, GSN_CLOSE_COMREQ, signal,
                 CloseComReqConf::SignalLengthDB, JBB);
      return;
    }
    case ZAPI_ACTIVE:  // Unexpected states handled in ::api_failed()
      ndbabort();
    case ZAPI_INACTIVE:
      ndbabort();
    case ZAPI_ACTIVATION_ONGOING:
      ndbabort();
    default:
      ndbabort();  // Unhandled state
  }                // switch

  return;
}

void Qmgr::execUPGRADE_PROTOCOL_ORD(Signal *signal) {
  const UpgradeProtocolOrd *ord = (UpgradeProtocolOrd *)signal->getDataPtr();
  switch (ord->type) {
    case UpgradeProtocolOrd::UPO_ENABLE_MICRO_GCP:
      jam();
      m_micro_gcp_enabled = true;
      return;
  }
}

void Qmgr::execMALICIOUS_SIGNAL_REPORT(Signal *signal) {
  jamEntry();
  const MaliciousSignalReport *rep =
      CAST_CONSTPTR(MaliciousSignalReport, signal->getDataPtr());
  const Uint32 nodeId = rep->offendingNodeId;
  const Uint32 vtype = rep->violationType;

  /* Defensive: ignore an obviously malformed report (buggy sender). */
  if (nodeId == 0 || nodeId >= MAX_NODES || nodeId == getOwnNodeId()) {
    jam();
    return;
  }

  /* Increment the per-violation-type counter; out-of-range → VT_UNKNOWN. */
  const Uint32 countIdx = (vtype < NUM_VIOLATION_TYPES) ? vtype : VT_UNKNOWN;
  m_violationCounts[countIdx]++;

  /* Derive tier locally; data-node senders always escalate to Tier A. */
  Uint32 tier = violation_tier(vtype);
  if (getNodeInfo(nodeId).getType() == NodeInfo::DB) {
    jam();
    tier = TIER_A;
  }

  /* Rate-limit the SECURITY_EVENT cluster-log emission to bound MGM load. A
   * connected, authenticated client can cheaply trigger a high rate of Tier B
   * violations; each accepted report would otherwise emit one EVENT_REP to every
   * MGM subscriber. We cap Tier B emission to MAX_SECURITY_EVENTS_PER_SEC per a
   * single GLOBAL 1-second window and, when the window rolls, emit one summary
   * line stating how many were suppressed. m_violationCounts is ALWAYS
   * incremented above, so ndbinfo.security_violation_counts stays exact — only
   * the log line is throttled, never the forensic count. Tier A is never
   * suppressed: it self-limits (offender disconnected on first strike), so its
   * log line always gets through. See tiered_response_policy.md. */
  bool emit = true;
  if (tier != TIER_A) {
    jam();
    const NDB_TICKS now = NdbTick_getCurrentTicks();
    if (NdbTick_Elapsed(m_securityEventWindowStart, now).milliSec() >= 1000) {
      jam();
      if (m_securityEventsSuppressed > 0) {
        jam();
        infoEvent("SECURITY_EVENT suppressed %u events in last 1s (cap %u/s)",
                  m_securityEventsSuppressed, MAX_SECURITY_EVENTS_PER_SEC);
      }
      m_securityEventWindowStart = now;
      m_securityEventsInWindow = 0;
      m_securityEventsSuppressed = 0;
    }
    if (m_securityEventsInWindow < MAX_SECURITY_EVENTS_PER_SEC) {
      jam();
      m_securityEventsInWindow++;
    } else {
      jam();
      m_securityEventsSuppressed++;
      emit = false;
    }
  }

  /* Emit the SECURITY_EVENT line unless suppressed by the Tier B cap above.
   * Rendered by getTextSecurityEvent in EventLogger.cpp; theData layout must
   * match the formatter and the mgmapi body descriptor (ndb_logevent.cpp). */
  if (emit) {
    jam();
    const Uint32 nodeType = (Uint32)getNodeInfo(nodeId).getType();
    signal->theData[0] = NDB_LE_SecurityEvent;
    signal->theData[1] = tier;
    signal->theData[2] = nodeId;
    signal->theData[3] = nodeType;
    signal->theData[4] = vtype;
    sendSignal(CMVMI_REF, GSN_EVENT_REP, signal, 5, JBB);
  }

  if (tier == TIER_A) {
    jam();
    securityDisconnectNode(signal, nodeId);
  }
  /* Tier B: counted, rate-capped in the cluster log, not disconnected. */
}

void Qmgr::securityDisconnectNode(Signal *signal, Uint32 nodeId) {
  jam();
  /* Reuse the existing malicious-node disconnect mechanics (cf. DUMP 900/939). */
  if (getNodeInfo(nodeId).getType() == NodeInfo::DB) {
    jam();
    /**
     * Data node: force-close communication via TRPMAN; QMGR's normal failure
     * detection then runs node_failed() through the standard DISCONNECT_REP path.
     */
    CloseComReqConf *closeCom =
        CAST_PTR(CloseComReqConf, signal->getDataPtrSend());
    closeCom->xxxBlockRef = reference();
    closeCom->requestType = CloseComReqConf::RT_NO_REPLY;
    closeCom->failNo = 0;
    closeCom->noOfNodes = 1;
    closeCom->failedNodeId = nodeId;
    closeCom->m_dbHbSender = cneighbourl;
    sendSignal(TRPMAN_REF, GSN_CLOSE_COMREQ, signal,
               CloseComReqConf::SignalLengthDB, JBB);
  } else {
    jam();
    /* API node: fail via api_failed (closes comms, notifies peers). */
    api_failed(signal, nodeId, AFC_Notification, reference());
  }
}

void Qmgr::api_failed(Signal *signal, Uint32 nodeId, ApiFailureCause afc,
                      Uint32 senderRef) {
  jam();

  /**
   * MAX_NODES is the highest node id in the configuration this node
   * fetched plus one (see execAPI_VERSION_REQ()), so a node added by a
   * newer configuration can have a node id beyond it. We know nothing
   * about such a node, and getNodeInfo() would fail its ndbrequire.
   */
  if (unlikely(nodeId == 0 || nodeId >= MAX_NODES)) {
    jam();
    jamLine(Uint16(nodeId));
    g_eventLogger->warning(
        "Ignoring failed connection report for Node %u, which is not in our"
        " configuration (highest node id %u)",
        nodeId, MAX_NODES - 1);
    return;
  }

  const NodeInfo::NodeType nodeType = getNodeInfo(nodeId).getType();
  if (nodeType != NodeInfo::API && nodeType != NodeInfo::MGM) {
    g_eventLogger->warning(
        "Ignoring failed connection report for Node %u of invalid type : %u",
        nodeId, nodeType);
    return;
  }

  NodeRecPtr failedNodePtr;
  /**------------------------------------------------------------------------
   *   A COMMUNICATION LINK HAS BEEN DISCONNECTED. WE MUST TAKE SOME ACTION
   *   DUE TO THIS.
   *-----------------------------------------------------------------------*/
  failedNodePtr.i = nodeId;
  ptrCheckGuard(failedNodePtr, MAX_NODES, nodeRec);
  failedNodePtr.p->m_secret = 0;  // Not yet Uint64(rand()) << 32 + rand();
  chbApiDelay[nodeId] = cdefaultHbApiDelay;
  hb_api_timer[nodeId].setDelay(0);
  hb_api_timer[nodeId].reset(NdbTick_getCurrentTicks());

  if (failedNodePtr.p->m_activate_ongoing)
  {
    jam();
    handle_activate_failed_node(signal, failedNodePtr);
  }
  if (failedNodePtr.p->phase == ZFAIL_CLOSING) {
    jam();
    if (unlikely(failedNodePtr.p->failState == NORMAL &&
                 getNodeState().startLevel < NodeState::SL_STARTED &&
                 nodeType == NodeInfo::API)) {
      jam();

      /* Perform node failure handling (apart from disconnect)
       * as during node restart we may receive state for disconnected API
       * nodes from a nodegroup peer, that must be cleaned up
       */
      failedNodePtr.p->failState = WAITING_FOR_CLOSECOMCONF_NOTACTIVE;

      /* No connection to close, proceed to failure handling */
      CloseComReqConf *ccconf = (CloseComReqConf *)signal->theData;
      ccconf->xxxBlockRef = reference();
      ccconf->requestType = CloseComReqConf::RT_API_FAILURE;
      ccconf->failNo = RNIL;
      ccconf->noOfNodes = 1;
      ccconf->failedNodeId = nodeId;

      handleApiCloseComConf(signal);
      return;
    }

    /**
     * Normal ZFAIL_CLOSING path
     * Failure handling already in progress
     */
    return;
  }

  ndbrequire(failedNodePtr.p->failState == NORMAL);

  {
    char msgBuf[30];
    const char *message = "unknown cause";
    switch (afc) {
      case AFC_Heartbeat:
        message = "missed heartbeats";
        break;
      case AFC_Disconnect:
        message = "transporter disconnection";
        break;
      case AFC_Notification:
        if (refToNode(senderRef) == getOwnNodeId()) {
          BaseString::snprintf(msgBuf, sizeof(msgBuf), "request from local %s",
                               getBlockName(refToBlock(senderRef)));
        } else {
          BaseString::snprintf(msgBuf, sizeof(msgBuf), "request from node %u",
                               refToNode(senderRef));
        }
        message = msgBuf;
        break;
      default:
        ndbabort();
    }

    g_eventLogger->info("Cleanup of node %u connection state triggered by %s",
                        nodeId, message);
  }

  /* Send API_FAILREQ to peer QMGR blocks to allow them to disconnect
   * quickly
   * Local application blocks get API_FAILREQ once all pending signals
   * from the failed API have been processed.
   */
  signal->theData[0] = failedNodePtr.i;
  signal->theData[1] = QMGR_REF;
  NodeReceiverGroup rg(QMGR, c_clusterNodes);
  sendSignal(rg, GSN_API_FAILREQ, signal, 2, JBA);

  /* Now ask CMVMI to disconnect the node */
  FailState initialState = (failedNodePtr.p->phase == ZAPI_ACTIVE)
                               ? WAITING_FOR_CLOSECOMCONF_ACTIVE
                               : WAITING_FOR_CLOSECOMCONF_NOTACTIVE;

  failedNodePtr.p->failState = initialState;
  failedNodePtr.p->phase = ZFAIL_CLOSING;
  set_hb_count(failedNodePtr.i) = 0;

  CloseComReqConf *const closeCom = (CloseComReqConf *)&signal->theData[0];
  closeCom->xxxBlockRef = reference();
  closeCom->requestType = CloseComReqConf::RT_API_FAILURE;
  closeCom->failNo = 0;
  closeCom->noOfNodes = 1;
  closeCom->failedNodeId = nodeId;
  closeCom->m_dbHbSender = cneighbourl;
  ProcessInfo *processInfo = getProcessInfo(nodeId);
  if (processInfo) {
    processInfo->invalidate();
  }

  if (ERROR_INSERTED(962)) {
    /* Slow actual disconnect */
    const Uint32 delayMillis = (getHighResTimer().getUint64() % 8000);
    g_eventLogger->info(
        "QMGR : Delaying CLOSE_COMREQ for node %u for %u millis", nodeId,
        delayMillis);
    sendSignalWithDelay(TRPMAN_REF, GSN_CLOSE_COMREQ, signal, delayMillis,
                        CloseComReqConf::SignalLengthDB);
    return;
  }

  sendSignal(TRPMAN_REF, GSN_CLOSE_COMREQ, signal,
             CloseComReqConf::SignalLengthDB, JBB);
}  // api_failed

bool Qmgr::check_all_nodes_support_high_node_ids(Uint32 highest_node_id) {
  /**
   * If a node with a high node id tries to connect, then all nodes
   * in the cluster must run a version supporting it no matter
   * what node type they are.
   *
   * Scan ALL connected nodes and evaluate the required version
   * predicate(s) per node. Note there is intentionally no early exit
   * for nodes with high node ids: a node connected at id 256..2039
   * proves 2k support by being connected, but says nothing about its
   * 8k support. Version predicates are branch-aware, so a minimum
   * version number cannot be used either. Registration is rare, the
   * full scan cost is negligible.
   */
  bool all_support_2k = true;
  bool all_support_8k = true;
  for (Uint32 node = 1; node < MAX_NODES; node++) {
    if (!c_connectedNodes.get(node)) {
      /* Node isn't connected, so no need to check its version */
      continue;
    }
    Uint32 node_version = getNodeInfo(node).m_version;
    if (node_version == 0) {
      continue;
    }
    if (!ndbd_support_2k_api_nodes(node_version)) {
      jam();
      jamData(node);
      all_support_2k = false;
    }
    if (!ndbd_support_8k_api_nodes(node_version)) {
      jamData(node);
      all_support_8k = false;
    }
  }
  if (highest_node_id > OLD_MAX_NODES && !all_support_2k) {
    g_eventLogger->info(
        "Node id %u refused, a connected node lacks support for"
        " node ids above %u",
        highest_node_id, OLD_MAX_NODES);
    return false;
  }
  if (highest_node_id > PREV_MAX_NODES && !all_support_8k) {
    g_eventLogger->info(
        "Node id %u refused, a connected node lacks support for"
        " node ids above %u",
        highest_node_id, PREV_MAX_NODES);
    return false;
  }
  return true;
}

/**--------------------------------------------------------------------------
 * AN API NODE IS REGISTERING. IF FOR THE FIRST TIME WE WILL ENABLE
 * COMMUNICATION WITH ALL NDB BLOCKS.
 *---------------------------------------------------------------------------*/
/*******************************/
/* API_REGREQ                 */
/*******************************/
void Qmgr::execAPI_REGREQ(Signal *signal) {
  jamEntry();

  ApiRegReq *req = (ApiRegReq *)signal->getDataPtr();
  const Uint32 version = req->version;
  const BlockReference ref = req->ref;

  Uint32 mysql_version = req->mysql_version;
  Uint32 apiHeartbeatInterval = RNIL;
  if (signal->getLength() >= ApiRegReq::SignalLength) {
    apiHeartbeatInterval = req->apiHeartbeatInterval;
  }

  NodeRecPtr apiNodePtr;
  apiNodePtr.i = refToNode(ref);
  if (apiNodePtr.i >= MAX_NODES) {
    infoEvent("Connection attempt from not configured node %u",
      apiNodePtr.i);
    g_eventLogger->info("Connection attempt from not configured node: %u",
      apiNodePtr.i);
    sendApiRegRef(signal, ref, ApiRegRef::UnconfiguredNode);
    return;
  }
  ptrAss(apiNodePtr, nodeRec);

#ifdef DEBUG_REGREQ
  g_eventLogger->info("API_REGREQ from node %u", apiNodePtr.i);
#endif
  if (apiNodePtr.p->phase == ZFAIL_CLOSING) {
    jam();
    /**
     * This node is pending CLOSE_COM_CONF
     *   ignore API_REGREQ
     */
    return;
  }

  if (!c_connectedNodes.get(apiNodePtr.i)) {
    jam();
    /**
     * We have not yet heard execCONNECT_REP
     *   so ignore this until we do...
     */
    return;
  }

#if 0
  g_eventLogger->info("Qmgr::execAPI_REGREQ: Recd API_REGREQ (NodeId=%d)", apiNodePtr.i);
#endif

  bool compatability_check;
  const char *extra = 0;
  NodeInfo::NodeType type = getNodeInfo(apiNodePtr.i).getType();
  switch (type) {
    case NodeInfo::API:
      jam();
      compatability_check = ndbCompatible_ndb_api(NDB_VERSION, version);
      break;
    case NodeInfo::MGM:
      compatability_check = ndbCompatible_ndb_mgmt(NDB_VERSION, version);
      break;
    case NodeInfo::DB:
    case NodeInfo::INVALID:
    default:
      sendApiRegRef(signal, ref, ApiRegRef::WrongType);
      infoEvent("Invalid connection attempt with type %d", type);
      return;
  }

  if (!ndbd_upgrade_ok(version)) {
    compatability_check = false;
  }

  if (compatability_check && apiNodePtr.i > OLD_MAX_NODES) {
    if (!check_all_nodes_support_high_node_ids(apiNodePtr.i)) {
      compatability_check = false;
    }
  }
  if (compatability_check && (MAX_NODES > (OLD_MAX_NODES + 1))) {
    /**
     * This node is expecting nodes with high node ids due to the
     * configuration. This means that no API nodes are allowed to
     * get into the cluster unless they have a version that
     * supports high node ids.
     */
    if (!ndbd_support_2k_api_nodes(version)) {
      g_eventLogger->info("Version 0x%x of node %u is not compatible",
        version, apiNodePtr.i);
      compatability_check = false;
    }
  }
  if (compatability_check && (MAX_NODES > (PREV_MAX_NODES + 1))) {
    /**
     * The configuration contains node ids above 2039 (the 8k tier).
     * Every registering API/MGM node must run a version supporting it.
     */
    if (!ndbd_support_8k_api_nodes(version)) {
      g_eventLogger->info("Version 0x%x of node %u lacks 8k node id support",
        version, apiNodePtr.i);
      compatability_check = false;
    }
  }
  if (!compatability_check) {
    jam();
    char buf[NDB_VERSION_STRING_BUF_SZ];
    infoEvent(
        "Connection attempt from %s id=%d with %s "
        "incompatible with %s%s",
        type == NodeInfo::API ? "api or mysqld" : "management server",
        apiNodePtr.i,
        ndbGetVersionString(version, mysql_version, 0, buf, sizeof(buf)),
        NDB_VERSION_STRING, extra ? extra : "");
    apiNodePtr.p->phase = ZAPI_INACTIVE;
    sendApiRegRef(signal, ref, ApiRegRef::UnsupportedVersion);
    return;
  }

  setNodeInfo(apiNodePtr.i).m_version = version;
  setNodeInfo(apiNodePtr.i).m_mysql_version = mysql_version;
  set_hb_count(apiNodePtr.i) = 0;
  Uint32 newApiHeartbeatInterval = chbApiDelay[apiNodePtr.i];
  if (apiHeartbeatInterval != RNIL) {
    newApiHeartbeatInterval =
        (apiHeartbeatInterval < 100) ? 100 : apiHeartbeatInterval;
  }

  /*
   * setHbApiDelay() resets the timer. Only call it when the timer is not yet
   * initialized, so normal API_REGREQ heartbeats do not postpone the heartbeat
   * check handled by apiHbHandlingLab().
   */
  if (hb_api_timer[apiNodePtr.i].getDelay() == 0 ||
      chbApiDelay[apiNodePtr.i] != newApiHeartbeatInterval) {
    jam();
    setHbApiDelay(apiNodePtr.i, newApiHeartbeatInterval);  // per-node HB
#ifdef DEBUG_REGREQ
    g_eventLogger->info(
        "Qmgr::execAPI_REGREQ: Setting HB interval for node %u to %u",
        apiNodePtr.i, newApiHeartbeatInterval);
#endif
  }

  NodeState state = getNodeState();
  if (apiNodePtr.p->phase == ZAPI_INACTIVE) {
    apiNodePtr.p->blockRef = ref;
    if ((state.startLevel == NodeState::SL_STARTED ||
         state.getSingleUserMode() ||
         (state.startLevel == NodeState::SL_STARTING &&
          state.starting.startPhase >= 8))) {
      jam();
      /**----------------------------------------------------------------------
       * THE API NODE IS REGISTERING. WE WILL ACCEPT IT BY CHANGING STATE AND
       * SENDING A CONFIRM. We set state to ZAPI_ACTIVATION_ONGOING to ensure
       * that we don't send unsolicited API_REGCONF or other things before we
       * actually fully enabled the node for communicating with the new API
       * node. It also avoids sending NODE_FAILREP, NF_COMPLETEREP and
       * TAKE_OVERTCCONF even before the API_REGCONF is sent. We will get a
       * fresh state of the nodes in API_REGCONF which is sufficient, no need
       * to update the API before the API got the initial state.
       *----------------------------------------------------------------------*/
      apiNodePtr.p->phase = ZAPI_ACTIVATION_ONGOING;
      EnableComReq *enableComReq = (EnableComReq *)signal->getDataPtrSend();
      enableComReq->m_senderRef = reference();
      enableComReq->m_senderData = ENABLE_COM_API_REGREQ;
      enableComReq->m_enableNodeId = apiNodePtr.i;
      enableComReq->m_dbHbSender = cneighbourl;
      enableComReq->m_heartbeatInterval = chbApiDelay[apiNodePtr.i];
      sendSignal(TRPMAN_REF, GSN_ENABLE_COMREQ, signal,
                 EnableComReq::SignalLength, JBB);
      return;
    }
    /**
     * The node is in some kind of STOPPING state, so we send API_REGCONF even
     * though we've not enabled communication, if the API tries to send
     * anything to us anyways it will simply be ignored since only QMGR will
     * receive signals in this state. The API receives the node states, so it
     * should be able to discover what nodes that it is able to actually use.
     */
  }
  if (apiNodePtr.p->phase == ZAPI_ACTIVATION_ONGOING) {
    jam();
    /* Waiting for TRPMAN to finish enabling communication
     * Must not send conf before then.
     */
    return;
  }

  sendApiRegConf(signal, apiNodePtr.i);
}  // Qmgr::execAPI_REGREQ()

void Qmgr::handleEnableComApiRegreq(Signal *signal, Uint32 node) {
  NodeRecPtr apiNodePtr;
  NodeInfo::NodeType type = getNodeInfo(node).getType();
  Uint32 version = getNodeInfo(node).m_version;
  recompute_version_info(type, version);

  signal->theData[0] = node;
  signal->theData[1] = version;
  NodeReceiverGroup rg(QMGR, c_clusterNodes);
  rg.m_nodes.clear(getOwnNodeId());
  sendSignal(rg, GSN_NODE_VERSION_REP, signal, 2, JBB);

  signal->theData[0] = node;
  EXECUTE_DIRECT(NDBCNTR, GSN_API_START_REP, signal, 1);

  apiNodePtr.i = node;
  ptrCheckGuard(apiNodePtr, MAX_NODES, nodeRec);
  if (apiNodePtr.p->phase == ZAPI_ACTIVATION_ONGOING) {
    /**
     * Now we're about to send API_REGCONF to an API node, this means
     * that this node can immediately start communicating to TC, SUMA
     * and so forth. The state also indicates that the API is ready
     * to receive an unsolicited API_REGCONF when the node goes to
     * state SL_STARTED.
     */
    jam();
    apiNodePtr.p->phase = ZAPI_ACTIVE;
    sendApiRegConf(signal, node);
    /*
     * If the cluster has fallen back to a rank-2 arbitrator (because
     * no rank-1 candidate was active when stateArbitFind() ran out of
     * patience), and the API node that just became ZAPI_ACTIVE is a
     * rank-1 candidate (typically ndb_mgmd), the president demotes the
     * current rank-2 arbitrator and triggers a re-election so the new
     * rank-1 candidate is picked.  This is the counterpart to the
     * mgmd-side startup gate in MgmtSrvr::start(): without it, a slow
     * mgmd would always miss its arbitrator-assignment window and fall
     * back through the timeout path.
     *
     * We will also promote the MGM server even if the current arbitrator
     * is Rank 1 and an API node. So promotion happens when a higher
     * ranking node comes around, If the MGM server is the starting node
     * and it has Rank 1 it will be promoted except when the current
     * arbitrator is also a MGM server.
     *
     * The default in RonDB is to run with a single MGM server.
     */
    if (cpresident == getOwnNodeId() &&
        arbitRec.method == ArbitRec::METHOD_DEFAULT &&
        arbitRec.state == ARBIT_RUN &&
        arbitRec.node != 0 &&
        arbitRec.apiMask[1].get(node)) {
      jam();
      NodeInfo::NodeType current_arbitration_type =
        getNodeInfo(arbitRec.node).getType();
      if ((arbitRec.apiMask[2].get(arbitRec.node) ||
          (current_arbitration_type == NODE_TYPE_API &&
           type == NODE_TYPE_MGM))) {
        jam();
        handleArbitApiPromotion(signal);
      }
    }
  }
  jam();
  /**
   * Node is no longer in state ZAPI_ACTIVATION_ONGOING, the node must
   * have failed, we can ignore sending API_REGCONF to a failed node.
   */
}

void Qmgr::execNODE_STARTED_REP(Signal *signal) {
  NodeRecPtr apiNodePtr;
  for (apiNodePtr.i = 1; apiNodePtr.i < MAX_NODES; apiNodePtr.i++) {
    ptrCheckGuard(apiNodePtr, MAX_NODES, nodeRec);
    NodeInfo::NodeType type = getNodeInfo(apiNodePtr.i).getType();
    if (type != NodeInfo::API) {
      /* Not an API node */
      continue;
    }
    if (!c_connectedNodes.get(apiNodePtr.i)) {
      /* API not connected */
      continue;
    }
    if (apiNodePtr.p->phase != ZAPI_ACTIVE) {
      /**
       * The phase variable can be in three states for the API nodes, it can
       * be ZAPI_INACTIVE for an API node that hasn't connected, it can be
       * ZFAIL_CLOSING for an API node that recently failed and is performing
       * failure handling. It can be in the state ZAPI_ACTIVE which it enters
       * upon us receiving an API_REGREQ from the API. So at this point the
       * API is also able to receive an unsolicited API_REGCONF message.
       */
      continue;
    }
    /**
     * We will send an unsolicited API_REGCONF to the API node, this makes the
     * API node aware of our existence much faster (without it can wait up to
     * the length of a heartbeat DB-API period. For rolling restarts and other
     * similar actions this can easily cause the API to not have any usable
     * DB connections at all. This unsolicited response minimises this window
     * of unavailability to zero for all practical purposes.
     */
    sendApiRegConf(signal, apiNodePtr.i);
  }
}

void Qmgr::sendApiRegConf(Signal *signal, Uint32 node) {
  NodeRecPtr apiNodePtr;
  apiNodePtr.i = node;
  ptrCheckGuard(apiNodePtr, MAX_NODES, nodeRec);
  const BlockReference ref = apiNodePtr.p->blockRef;
  ndbassert(ref != 0);

  /* No Conf to be sent unless :
   * - API node is ACTIVE
   * - MGM node is ACTIVE | INACTIVE
   * - Data node is shutting down
   */
  ndbassert(apiNodePtr.p->phase == ZAPI_ACTIVE ||
            (apiNodePtr.p->phase == ZAPI_INACTIVE &&
             getNodeInfo(apiNodePtr.i).getType() == NodeInfo::MGM) ||
            (apiNodePtr.p->phase == ZAPI_INACTIVE &&
             getNodeState().startLevel >= NodeState::SL_STOPPING_1));

  ApiRegConf *const apiRegConf = (ApiRegConf *)&signal->theData[0];
  apiRegConf->qmgrRef = reference();
  Uint32 nodeId = refToNode(ref);
  apiRegConf->apiHeartbeatInterval = (chbApiDelay[nodeId] / 10);

  apiRegConf->version = NDB_VERSION;
  apiRegConf->mysql_version = NDB_MYSQL_VERSION_D;
  apiRegConf->nodeState = getNodeState();
  {
    NodeRecPtr nodePtr;
    nodePtr.i = getOwnNodeId();
    ptrCheckGuard(nodePtr, MAX_NDB_NODES, nodeRec);
    Uint32 dynamicId = nodePtr.p->ndynamicId;

    if (apiRegConf->nodeState.masterNodeId != getOwnNodeId()) {
      jam();
      apiRegConf->nodeState.dynamicId = dynamicId;
    } else {
      apiRegConf->nodeState.dynamicId = (Uint32)(-(Int32)dynamicId);
    }
  }
  NodeVersionInfo info = getNodeVersionInfo();
  apiRegConf->minDbVersion = info.m_type[NodeInfo::DB].m_min_version;
  apiRegConf->minApiVersion = info.m_type[NodeInfo::API].m_min_version;
  /**
   * Ignore sending connect status of API nodes, the API isn't interested
   * in this information. Send 8 words of connect status for backwards
   * compatability.
   */
  memcpy(&apiRegConf->nodeState.m_connected_nodes,
         c_connectedNodes.rep.data,
         NodeBitmask255::Size * 4);
  sendSignal(ref, GSN_API_REGCONF, signal, ApiRegConf::SignalLength, JBB);
}

void Qmgr::sendVersionedDb(NodeReceiverGroup rg, GlobalSignalNumber gsn,
                           Signal *signal, Uint32 length, JobBufferLevel jbuf,
                           Uint32 minversion) {
  jam();
  NodeVersionInfo info = getNodeVersionInfo();
  if (info.m_type[NodeInfo::DB].m_min_version >= minversion) {
    jam();
    sendSignal(rg, gsn, signal, length, jbuf);
  } else {
    jam();
    Uint32 i = 0, cnt = 0;
    while ((i = rg.m_nodes.find(i + 1)) != NodeBitmask::NotFound) {
      jam();
      if (getNodeInfo(i).m_version >= minversion) {
        jam();
        cnt++;
        sendSignal(numberToRef(rg.m_block, i), gsn, signal, length, jbuf);
      }
    }
    ndbassert((cnt == 0 && rg.m_nodes.count() == 0) ||
              (cnt < rg.m_nodes.count()));
  }
}

void Qmgr::execAPI_VERSION_REQ(Signal *signal) {
  jamEntry();
  ApiVersionReq *const req = (ApiVersionReq *)signal->getDataPtr();

  Uint32 senderRef = req->senderRef;
  Uint32 nodeId = req->nodeId;

  ApiVersionConf *conf = (ApiVersionConf *)req;
  static_assert(sizeof(in6_addr) <= 16,
                "Cannot fit in6_inaddr into ApiVersionConf:m_inet6_addr");
  /**
   * The requested node id comes from the sender's configuration view
   * (typically the management server sweeping every configured node,
   * e.g. for ndb_mgm SHOW), which can legitimately be wider than ours
   * while a configuration change is rolling out: MAX_NODES is dynamic
   * since it became get_max_nodeid() (the highest node id in the
   * config generation THIS node fetched, see set_not_active_nodes()).
   * A data node still running the older, narrower generation would
   * previously crash on the getNodeInfo() ndbrequire (error 2341,
   * SimulatedBlock.hpp getNodeInfo) at the first version probe naming
   * a node id beyond its view -- taking down every data node during a
   * config expansion.  Treat unknown ids as 'not connected' (version
   * 0) instead, mirroring the guard in execNODE_VERSION_REP() below.
   */
  NodeInfo nodeInfo;  /* defaults: not connected, version 0 */
  if (likely(nodeId > 0 && nodeId < MAX_NODES)) {
    jam();
    nodeInfo = getNodeInfo(nodeId);
  } else {
    jam();
    jamLine(Uint16(nodeId));
  }
  conf->m_inet_addr = 0;
  Uint32 siglen = ApiVersionConf::SignalLengthIPv4;
  if (nodeInfo.m_connected) {
    conf->version = nodeInfo.m_version;
    conf->mysql_version = nodeInfo.m_mysql_version;
    ndb_sockaddr in =
        globalTransporterRegistry.get_connect_address_node(nodeId);
    if (in.get_in6_addr((in6_addr *)&conf->m_inet6_addr) == 0)
      siglen = ApiVersionConf::SignalLength;
    (void)in.get_in_addr((in_addr *)&conf->m_inet_addr);
  } else {
    conf->version = 0;
    conf->mysql_version = 0;
    memset(conf->m_inet6_addr, 0, sizeof(conf->m_inet6_addr));
  }
  conf->nodeId = nodeId;
  conf->isSingleUser = (nodeId == getNodeState().getSingleUserApi());
  sendSignal(senderRef,
	     GSN_API_VERSION_CONF,
	     signal,
	     siglen,
             JBB);
}

void Qmgr::execNODE_VERSION_REP(Signal *signal) {
  jamEntry();
  Uint32 nodeId = signal->theData[0];
  Uint32 version = signal->theData[1];

  if (nodeId < MAX_NODES) {
    jam();
    Uint32 type = getNodeInfo(nodeId).m_type;
    setNodeInfo(nodeId).m_version = version;
    recompute_version_info(type, version);
  }
}

void Qmgr::recompute_version_info(Uint32 type, Uint32 version) {
  NodeVersionInfo &info = setNodeVersionInfo();
  switch (type) {
    case NodeInfo::DB:
    case NodeInfo::API:
    case NodeInfo::MGM:
      break;
    default:
      return;
  }

  if (info.m_type[type].m_min_version == 0 ||
      version < info.m_type[type].m_min_version)
    info.m_type[type].m_min_version = version;
  if (version > info.m_type[type].m_max_version)
    info.m_type[type].m_max_version = version;
}

void Qmgr::recompute_version_info(Uint32 type) {
  switch (type) {
    case NodeInfo::DB:
    case NodeInfo::API:
    case NodeInfo::MGM:
      break;
    default:
      return;
  }

  Uint32 min = ~0, max = 0;
  Uint32 cnt = type == NodeInfo::DB ? MAX_NDB_NODES : MAX_NODES;
  for (Uint32 i = 1; i < cnt; i++) {
    if (getNodeInfo(i).m_type == type) {
      Uint32 version = getNodeInfo(i).m_version;

      if (version) {
        if (version < min) min = version;
        if (version > max) max = version;
      }
    }
  }

  NodeVersionInfo &info = setNodeVersionInfo();
  info.m_type[type].m_min_version = min == ~(Uint32)0 ? 0 : min;
  info.m_type[type].m_max_version = max;
}

#if 0
bool
Qmgr::checkAPIVersion(NodeId nodeId, 
		      Uint32 apiVersion, Uint32 ownVersion) const {
  bool ret=true;
  /**
   * First implementation...
   */
  if ((getMajor(apiVersion) < getMajor(ownVersion) ||
       getMinor(apiVersion) < getMinor(ownVersion)) &&
      apiVersion >= API_UPGRADE_VERSION) {
    jam();
    if ( getNodeInfo(nodeId).getType() !=  NodeInfo::MGM ) {
      jam();
      ret = false;
    } else {
      jam();
      /* we have a software upgrade situation, mgmtsrvr should be
       * the highest, let him decide what to do
       */
      ;
    }
  }
  return ret;
}
#endif

void Qmgr::sendApiRegRef(Signal *signal, Uint32 Tref,
                         ApiRegRef::ErrorCode err) {
  ApiRegRef *ref = (ApiRegRef *)signal->getDataPtrSend();
  ref->ref = reference();
  ref->version = NDB_VERSION;
  ref->mysql_version = NDB_MYSQL_VERSION_D;
  ref->errorCode = err;
  sendSignal(Tref, GSN_API_REGREF, signal, ApiRegRef::SignalLength, JBB);
}

/**--------------------------------------------------------------------------
 * A NODE HAS BEEN DECLARED AS DOWN. WE WILL CLOSE THE COMMUNICATION TO THIS
 * NODE IF NOT ALREADY DONE. IF WE ARE PRESIDENT OR BECOMES PRESIDENT BECAUSE
 * OF A FAILED PRESIDENT THEN WE WILL TAKE FURTHER ACTION.
 *---------------------------------------------------------------------------*/
void Qmgr::failReportLab(Signal *signal, Uint16 aFailedNode,
                         FailRep::FailCause aFailCause, Uint16 sourceNode) {
  NodeRecPtr nodePtr;
  NodeRecPtr failedNodePtr;
  NodeRecPtr myNodePtr;

  failedNodePtr.i = aFailedNode;
  ptrCheckGuard(failedNodePtr, MAX_NDB_NODES, nodeRec);
  FailRep *rep = (FailRep *)signal->getDataPtr();

  if (check_multi_node_shutdown(signal)) {
    jam();
    return;
  }

  if (isNodeConnectivitySuspect(sourceNode) &&
      // (! isNodeConnectivitySuspect(aFailedNode)) &&  // TODO : Required?
      ((aFailCause == FailRep::ZCONNECT_CHECK_FAILURE) ||
       (aFailCause == FailRep::ZLINK_FAILURE))) {
    jam();
    /* Connectivity related failure report from a node with suspect
     * connectivity, handle differently
     */
    ndbrequire(sourceNode != getOwnNodeId());

    handleFailFromSuspect(signal, aFailCause, aFailedNode, sourceNode);
    return;
  }

  if (failedNodePtr.i == getOwnNodeId()) {
    jam();

    Uint32 code = NDBD_EXIT_NODE_DECLARED_DEAD;
    const char *msg = FailRep::getFailCauseText(aFailCause);
    // Message buffer for FailRep::ZPARTITIONED_CLUSTER
    static const Uint32 bitmaskTextLen = NdbNodeBitmask::TextLength + 1;
    char extra[2 * bitmaskTextLen + 30];

    /* Special handling for some causes */
    switch (aFailCause) {
      case FailRep::ZPARTITIONED_CLUSTER: {
        code = NDBD_EXIT_PARTITIONED_SHUTDOWN;
        char buf1[bitmaskTextLen], buf2[bitmaskTextLen];
        c_clusterNodes.getText(buf1);
        if (((signal->getLength() ==
              FailRep::OrigSignalLength + FailRep::PartitionedExtraLength_v1) ||
             (signal->getLength() ==
              FailRep::SignalLength + FailRep::PartitionedExtraLength_v1)) &&
            signal->header.theVerId_signalNumber == GSN_FAIL_REP) {
          jam();
          NdbNodeBitmask part;
          Uint32 senderRef = signal->getSendersBlockRef();
          Uint32 senderVersion = getNodeInfo(refToNode(senderRef)).m_version;
          if (signal->getNoOfSections() >= 1) {
            ndbrequire(ndbd_send_node_bitmask_in_section(senderVersion));
            SectionHandle handle(this, signal);
            SegmentedSectionPtr ptr;
            ndbrequire(handle.getSection(ptr, 0));

	    ndbrequire(ptr.sz <= NdbNodeBitmask::Size);
            copy(part.rep.data, ptr);

	    releaseSections(handle);
          } else {
	    part.assign(NdbNodeBitmask48::Size, rep->partitioned.partition_v1);
	  }
	  part.getText(buf2);
	  BaseString::snprintf(extra, sizeof(extra),
			       "Our cluster: %s other cluster: %s",
			       buf1, buf2);
        } else {
          jam();
          BaseString::snprintf(extra, sizeof(extra), "Our cluster: %s", buf1);
        }
        msg = extra;
        break;
      }
      case FailRep::ZFORCED_ISOLATION:
        if (ERROR_INSERTED(942)) {
          g_eventLogger->info(
              "FAIL_REP FORCED_ISOLATION received from data node %u - "
              "ignoring.",
              sourceNode);
          /* Let's wait for remote disconnection */
          return;
        }
        break;
      default:
        break;
    }

    CRASH_INSERTION(932);
    CRASH_INSERTION(938);

    char buf[sizeof(extra) + 100];
    BaseString::snprintf(
        buf, sizeof(buf),
        "We(%u) have been declared dead by %u (via %u) reason: %s(%u)",
        getOwnNodeId(), sourceNode, refToNode(signal->getSendersBlockRef()),
        msg ? msg : "<Unknown>", aFailCause);

    progError(__LINE__, code, buf);
    return;
  }  // if

  myNodePtr.i = getOwnNodeId();
  ptrCheckGuard(myNodePtr, MAX_NDB_NODES, nodeRec);
  if (myNodePtr.p->phase != ZRUNNING) {
    jam();
    /**
     * A node that is joining receives FAIL_REP from the running members
     * as soon as they have committed it as a member (CM_ADD(AddCommit)),
     * which happens before the node regards itself as running
     * (CM_ADD(CommitNew)). Receiving FAIL_REP in that window is normal,
     * so die with the same graceful error as a not-yet-started node
     * instead of a failed ndbrequire.
     */
    if (myNodePtr.p->phase == ZSTARTING || myNodePtr.p->phase == ZINIT) {
      jam();
      char buf[100];
      BaseString::snprintf(buf, sizeof(buf),
                           "Our node failed since Node %d failed before we"
                           " joined the cluster",
                           failedNodePtr.i);
      progError(__LINE__, NDBD_EXIT_SR_OTHERNODEFAILED, buf);
    }
    systemErrorLab(signal, __LINE__);
    return;
  }  // if

  /**
   * A node parked at the restart barrier in start phase 110 is fully
   * recovered and survives failures of other nodes (RONDB-1096).
   */
  if (getNodeState().startLevel < NodeState::SL_STARTED &&
      !getNodeState().getNodeRecovered()) {
    jam();
    CRASH_INSERTION(932);
    CRASH_INSERTION(938);
    CRASH_INSERTION(956);
    char buf[100];
    switch (aFailCause) {
      case FailRep::ZHEARTBEAT_FAILURE:
        BaseString::snprintf(buf, 100 ,"Our node fails since Node %d had"
                             " heartbeat failure",
                             failedNodePtr.i);
        CRASH_INSERTION(947);
        break;
      default:
        BaseString::snprintf(buf, 100 , "Our node failed since Node %d failed",
                             failedNodePtr.i);
    }
    progError(__LINE__, NDBD_EXIT_SR_OTHERNODEFAILED, buf);
  }

  jam();
  const NdbNodeBitmask TfailedNodes(cfailedNodes);
  failReport(signal, failedNodePtr.i, (UintR)ZTRUE, aFailCause, sourceNode);

  /**
   * If any node is starting now (c_start.startNode != 0)
   *   include it in nodes handled by sendPrepFailReq
   */
  if (c_start.m_startNode != 0) {
    jam();
    cfailedNodes.set(c_start.m_startNode);
  }

  if (cpresident == getOwnNodeId()) {
    jam();
    if (ctoStatus == Q_NOT_ACTIVE) {
      jam();
      /**--------------------------------------------------------------------
       * AS PRESIDENT WE ARE REQUIRED TO START THE EXCLUSION PROCESS SUCH THAT
       * THE APPLICATION SEE NODE FAILURES IN A CONSISTENT ORDER.
       * IF WE HAVE BECOME PRESIDENT NOW (CTO_STATUS = ACTIVE) THEN WE HAVE
       * TO COMPLETE THE PREVIOUS COMMIT FAILED NODE PROCESS BEFORE STARTING
       * A NEW.
       * CTO_STATUS = ACTIVE CAN ALSO MEAN THAT WE ARE PRESIDENT AND ARE
       * CURRENTLY COMMITTING A SET OF NODE CRASHES. IN THIS CASE IT IS NOT
       * ALLOWED TO START PREPARING NEW NODE CRASHES.
       *---------------------------------------------------------------------*/
      if (!cfailedNodes.equal(TfailedNodes)) {
        jam();
        cfailureNr = cfailureNr + 1;
        for (nodePtr.i = 1; nodePtr.i < MAX_NDB_NODES; nodePtr.i++) {
          ptrAss(nodePtr, nodeRec);
          if (nodePtr.p->phase == ZRUNNING) {
            jamLine(nodePtr.i);
            sendPrepFailReq(signal, nodePtr.i);
          }  // if
        }    // for
      }      // if
    }        // if
  }
  return;
}  // Qmgr::failReportLab()

/**-------------------------------------------------------------------------
 * WE HAVE RECEIVED A PREPARE TO EXCLUDE A NUMBER OF NODES FROM THE CLUSTER.
 * WE WILL FIRST CHECK THAT WE HAVE NOT ANY MORE NODES THAT
 * WE ALSO HAVE EXCLUDED
 *--------------------------------------------------------------------------*/
/*******************************/
/* PREP_FAILREQ               */
/*******************************/
void Qmgr::execPREP_FAILREQ(Signal *signal) {
  NodeRecPtr myNodePtr;
  PrepFailReqRef *const prepFail = (PrepFailReqRef *)&signal->theData[0];
  BlockReference Tblockref = prepFail->xxxBlockRef;
  Uint16 TfailureNr = prepFail->failNo;
  Uint32 senderRef = signal->getSendersBlockRef();
  Uint32 senderVersion = getNodeInfo(refToNode(senderRef)).m_version;

  jamEntry();

  NdbNodeBitmask nodes;
  if (signal->getNoOfSections() >= 1) {
    jam();
    ndbrequire(ndbd_send_node_bitmask_in_section(senderVersion));
    SectionHandle handle(this, signal);
    SegmentedSectionPtr ptr;
    ndbrequire(handle.getSection(ptr, 0));
    ndbrequire(ptr.sz <= NdbNodeBitmask::Size);
    copy(nodes.rep.data, ptr);
    releaseSections(handle);
  } else {
    jam();
    nodes.assign(NdbNodeBitmask48::Size, prepFail->theNodes);
  }

  // Clear 'c_start.m_startNode' if it failed.
  if (nodes.get(c_start.m_startNode)) {
    jam();
    DEB_STARTUP(("Clear c_start.m_startNode"));
    c_start.reset();
  }
  if (c_start.m_gsn == GSN_CM_NODEINFOCONF) {
    Uint32 nodeId;
    jam();
    /**
     * This is a very unusual event we are looking for, but still required
     * to be handled. The starting node has connected to the president and
     * managed to start the node inclusion protocol. We received an indication
     * of this from the president. The starting node now however fails before
     * it connected to us, so we need to clear the indication of that we
     * received CM_ADD(Prepare) from president since this belonged to an
     * already cancelled node restart.
     */
    for (nodeId = 1; nodeId < MAX_NDB_NODES; nodeId++) {
      if (c_start.m_nodes.isWaitingFor(nodeId) && nodes.get(nodeId)) {
        jamLine(nodeId);
        /* Found such a condition as described above, clear state */
        c_start.m_gsn = RNIL;
        c_start.m_nodes.clearWaitingFor();
        break;
      }
    }
  }

  if (check_multi_node_shutdown(signal)) {
    jam();
    return;
  }

  if (ERROR_INSERTED(941) && getOwnNodeId() == 4 && nodes.get(2)) {
    /* Insert ERROR_INSERT crash */
    CRASH_INSERTION(941);
  }

  cprepFailedNodes.assign(nodes);
  ndbassert(prepFail->noOfNodes == cprepFailedNodes.count());

  /**
   * Block commit until node failures has stabilized
   *
   * @See RT352
   */
  BlockCommitOrd *const block = (BlockCommitOrd *)&signal->theData[0];
  block->failNo = TfailureNr;
  EXECUTE_DIRECT(DBDIH, GSN_BLOCK_COMMIT_ORD, signal,
                 BlockCommitOrd::SignalLength);

  myNodePtr.i = getOwnNodeId();
  ptrCheckGuard(myNodePtr, MAX_NDB_NODES, nodeRec);
  if (myNodePtr.p->phase != ZRUNNING) {
    jam();
    /**
     * Same window as in failReportLab: the president includes a node in
     * the exclusion protocol as soon as the members have committed it
     * (CM_ADD(AddCommit)), so PREP_FAILREQ can reach us before we regard
     * ourselves as running. Die gracefully instead of asserting.
     */
    if (myNodePtr.p->phase == ZSTARTING || myNodePtr.p->phase == ZINIT) {
      jam();
      progError(__LINE__, NDBD_EXIT_SR_OTHERNODEFAILED,
                "Our node failed since other nodes failed before we"
                " joined the cluster");
    }
    systemErrorLab(signal, __LINE__);
    return;
  }  // if

  /**
   * A node parked at the restart barrier in start phase 110 is fully
   * recovered and participates in the failure protocol as a normal
   * cluster citizen (RONDB-1096).
   */
  if (getNodeState().startLevel < NodeState::SL_STARTED &&
      !getNodeState().getNodeRecovered()) {
    jam();
    CRASH_INSERTION(932);
    CRASH_INSERTION(938);
    char buf[100];
    BaseString::snprintf(buf, 100, "Node failure during restart");
    progError(__LINE__, NDBD_EXIT_SR_OTHERNODEFAILED, buf);
  }

  for (unsigned nodeId = 1; nodeId < MAX_NDB_NODES; nodeId++) {
    if (cprepFailedNodes.get(nodeId)) {
      jam();
      if (c_lost_starting_nodes.get(nodeId)) {
        jam();
        /* The president fails it, see lost_starting_node */
        c_lost_starting_nodes.clear(nodeId);
        NodeRecPtr lostNodePtr;
        lostNodePtr.i = nodeId;
        ptrAss(lostNodePtr, nodeRec);
        if (lostNodePtr.p->phase == ZSTARTING) {
          jam();
          lostNodePtr.p->phase = ZRUNNING;
        }
      }
      failReport(signal, nodeId, (UintR)ZFALSE, FailRep::ZIN_PREP_FAIL_REQ,
                 0); /* Source node not required (or known) here */
    }                // if
  }                  // for
  sendCloseComReq(signal, Tblockref, TfailureNr);
  ccommitFailedNodes.clear();
  cprepareFailureNr = TfailureNr;
  return;
}  // Qmgr::execPREP_FAILREQ()

void Qmgr::handleApiCloseComConf(Signal *signal) {
  jam();
  CloseComReqConf *const closeCom = (CloseComReqConf *)&signal->theData[0];

  Uint32 nodeId = closeCom->failedNodeId;
  /* Api failure special case */
  /* Check that *only* 1 *API* node is included in
   * this CLOSE_COM_CONF
   */
  ndbrequire(getNodeInfo(nodeId).getType() != NodeInfo::DB);
  ndbrequire(closeCom->noOfNodes == 1);

  /* Now that we know communication from the failed Api has
   * ceased, we can send the required API_FAILREQ signals
   * and continue API failure handling
   */
  NodeRecPtr failedNodePtr;
  failedNodePtr.i = nodeId;
  ptrCheckGuard(failedNodePtr, MAX_NODES, nodeRec);

  ndbrequire(
      (failedNodePtr.p->failState == WAITING_FOR_CLOSECOMCONF_ACTIVE) ||
      (failedNodePtr.p->failState == WAITING_FOR_CLOSECOMCONF_NOTACTIVE));

  if (failedNodePtr.p->failState == WAITING_FOR_CLOSECOMCONF_ACTIVE) {
    /**
     * Inform application blocks TC, DICT, SUMA etc.
     */
    jam();
    sendApiFailReq(signal, nodeId, false);  // !sumaOnly
    if (arbitRec.node == nodeId) {
      arbitRec.code = ArbitCode::ApiFail;
      handleArbitApiFail(signal, nodeId);
    }
  } else {
    /**
     * Always inform SUMA
     */
    jam();
    sendApiFailReq(signal, nodeId, true);  // sumaOnly
  }

  if (getNodeInfo(failedNodePtr.i).getType() == NodeInfo::MGM) {
    /**
     * Allow MGM do reconnect "directly"
     */
    jam();
    set_hb_count(failedNodePtr.i) = 3;
  }

  /* Handled the single API node failure */
  return;
}

/**---------------------------------------------------------------------------
 * THE CRASHED NODES HAS BEEN EXCLUDED FROM COMMUNICATION.
 * WE WILL CHECK WHETHER ANY MORE NODES HAVE FAILED DURING THE PREPARE PROCESS.
 * IF SO WE WILL REFUSE THE PREPARE PHASE AND EXPECT A NEW PREPARE MESSAGE
 * WITH ALL FAILED NODES INCLUDED.
 *---------------------------------------------------------------------------*/
/*******************************/
/* CLOSE_COMCONF              */
/*******************************/
void Qmgr::execCLOSE_COMCONF(Signal *signal) {
  jamEntry();
  ndbrequire(signal->getLength() >= CloseComReqConf::SignalLengthDB);

  CloseComReqConf *const closeCom = (CloseComReqConf *)&signal->theData[0];

  Uint32 requestType = closeCom->requestType;

  if (requestType == CloseComReqConf::RT_API_FAILURE) {
    jam();
    if (ERROR_INSERTED(945)) {
      if (arbitRec.code != ArbitCode::WinChoose) {
        // Delay API failure handling until arbitration in WinChoose
        sendSignalWithDelay(reference(), GSN_CLOSE_COMCONF, signal, 10,
                            signal->getLength());
        return;
      }
      CLEAR_ERROR_INSERT_VALUE;
    }
    if (ERROR_INSERTED(965) &&
        ERROR_INSERT_EXTRA == closeCom->failedNodeId) {
      /**
       * Handle the failure of the API node given as extra value two
       * seconds late, once.
       *
       * Each data node sees the failure of an API node on its own, so
       * the data nodes do not handle it at the same time. An arbitrator
       * that exits sends ARBIT_STOPREP to the president only, and the
       * president then sends ARBIT_PREPREQ to the other data nodes at
       * once. With this error insert a data node handles the failure of
       * the arbitrator after that ARBIT_PREPREQ, and not before it.
       */
      jam();
      CLEAR_ERROR_INSERT_VALUE;
      sendSignalWithDelay(reference(), GSN_CLOSE_COMCONF, signal, 2000,
                          signal->getLength());
      return;
    }
    handleApiCloseComConf(signal);
    return;
  }

  /* Normal node failure preparation path */
  ndbassert(requestType == CloseComReqConf::RT_NODE_FAILURE);
  BlockReference Tblockref = closeCom->xxxBlockRef;
  Uint16 TfailureNr = closeCom->failNo;

  if (TfailureNr != cprepareFailureNr) {
    /**
     * A new PREP_FAILREQ was already started, so ignore this
     * one, we will soon enough be here again for the new
     * failure and respond to this one instead. If we were to
     * send something, it would be ignored by President anyways.
     */
    jam();
    return;
  }

  UintR tprepFailConf = ZTRUE;

  /* Check whether the set of nodes which have had communications
   * closed is the same as the set of failed nodes.
   * If it is, we can confirm the PREP_FAIL phase for this set
   * of nodes to the President.
   * If it is not, we Refuse the PREP_FAIL phase for this set
   * of nodes, the President will start a new PREP_FAIL phase
   * for the new set.
   */
  if (!cprepFailedNodes.contains(cfailedNodes)) {
    /* Failed node(s) is missing from the set, we will not
     * confirm this Prepare_Fail phase.
     * Store the node id in the array for later.
     */
    jam();
    tprepFailConf = ZFALSE;
    cprepFailedNodes.bitOR(cfailedNodes);
  }  // if
  if (tprepFailConf == ZFALSE) {
    jam();
    /* Inform President that we cannot confirm the PREP_FAIL
     * phase as we are aware of at least one other node
     * failure
     */
    cfailedNodes = cprepFailedNodes;

    sendPrepFailReqRef(signal, Tblockref, GSN_PREP_FAILREF, reference(),
                       TfailureNr, cprepFailedNodes);
  } else {
    /* We have prepared the failure of the requested nodes
     * send confirmation to the president
     */
    jam();
    ccommitFailedNodes = cprepFailedNodes;

    signal->theData[0] = getOwnNodeId();
    signal->theData[1] = TfailureNr;
    sendSignal(Tblockref, GSN_PREP_FAILCONF, signal, 2, JBA);
  }  // if
  return;
}  // Qmgr::execCLOSE_COMCONF()

/*---------------------------------------------------------------------------*/
/* WE HAVE RECEIVED A CONFIRM OF THAT THIS NODE HAVE PREPARED THE FAILURE.   */
/*---------------------------------------------------------------------------*/
/*******************************/
/* PREP_FAILCONF              */
/*******************************/
void Qmgr::execPREP_FAILCONF(Signal *signal) {
  NodeRecPtr nodePtr;
  NodeRecPtr replyNodePtr;
  jamEntry();
  replyNodePtr.i = signal->theData[0];
  Uint16 TfailureNr = signal->theData[1];
  if (TfailureNr != cfailureNr) {
    jam();
    /**----------------------------------------------------------------------
     * WE HAVE ALREADY STARTING A NEW ATTEMPT TO EXCLUDE A NUMBER OF NODES.
     *  IGNORE
     *----------------------------------------------------------------------*/
    return;
  }  // if
  ptrCheckGuard(replyNodePtr, MAX_NDB_NODES, nodeRec);
  replyNodePtr.p->sendPrepFailReqStatus = Q_NOT_ACTIVE;
  for (nodePtr.i = 1; nodePtr.i < MAX_NDB_NODES; nodePtr.i++) {
    ptrAss(nodePtr, nodeRec);
    if (nodePtr.p->phase == ZRUNNING) {
      if (nodePtr.p->sendPrepFailReqStatus == Q_ACTIVE) {
        jamLine(nodePtr.i);
        return;
      }  // if
    }    // if
  }      // for
  /**
   * Check node count and groups and invoke arbitrator if necessary.
   * Continues via sendCommitFailReq() if successful.
   */
  arbitRec.failureNr = cfailureNr;
  const NodeState &s = getNodeState();
  if (s.startLevel == NodeState::SL_STOPPING_3 && s.stopping.systemShutdown) {
    jam();
    /**
     * We're performing a system shutdown,
     * don't let arbitrator shut us down
     */
    return;
  }

  switch (arbitRec.method) {
    case ArbitRec::DISABLED:
      jam();
      // No arbitration -> immediately commit the failed nodes
      sendCommitFailReq(signal);
      break;

    case ArbitRec::METHOD_EXTERNAL:
    case ArbitRec::METHOD_DEFAULT:
      jam();
      handleArbitCheck(signal);
      break;
  }
  return;
}  // Qmgr::execPREP_FAILCONF()

void Qmgr::sendCommitFailReq(Signal *signal) {
  NodeRecPtr nodePtr;
  jam();
  if (arbitRec.failureNr != cfailureNr) {
    jam();
    /**----------------------------------------------------------------------
     * WE HAVE ALREADY STARTING A NEW ATTEMPT TO EXCLUDE A NUMBER OF NODES.
     *  IGNORE
     *----------------------------------------------------------------------*/
    return;
  }  // if
  /**-----------------------------------------------------------------------
   * WE HAVE SUCCESSFULLY PREPARED A SET OF NODE FAILURES. WE WILL NOW COMMIT
   * THESE NODE FAILURES.
   *-------------------------------------------------------------------------*/
  for (nodePtr.i = 1; nodePtr.i < MAX_NDB_NODES; nodePtr.i++) {
    ptrAss(nodePtr, nodeRec);

#ifdef ERROR_INSERT
    if (false && ERROR_INSERTED(935) && nodePtr.i == c_error_insert_extra) {
      g_eventLogger->info("skipping node %d", c_error_insert_extra);
      CLEAR_ERROR_INSERT_VALUE;
      signal->theData[0] = 9999;
      sendSignalWithDelay(CMVMI_REF, GSN_NDB_TAMPER, signal, 1000, 1);
      continue;
    }
#endif

    if (nodePtr.p->phase == ZRUNNING) {
      jamLine(nodePtr.i);
      nodePtr.p->sendCommitFailReqStatus = Q_ACTIVE;
      signal->theData[0] = cpdistref;
      signal->theData[1] = cfailureNr;
      sendSignal(nodePtr.p->blockRef, GSN_COMMIT_FAILREQ, signal, 2, JBA);
    }  // if
  }    // for
  ctoStatus = Q_ACTIVE;
  cfailedNodes.clear();
  return;
}  // sendCommitFailReq()

/*---------------------------------------------------------------------------*/
/* SOME NODE HAVE DISCOVERED A NODE FAILURE THAT WE HAVE NOT YET DISCOVERED. */
/* WE WILL START ANOTHER ROUND OF PREPARING A SET OF NODE FAILURES.          */
/*---------------------------------------------------------------------------*/
/*******************************/
/* PREP_FAILREF               */
/*******************************/
void Qmgr::execPREP_FAILREF(Signal *signal) {
  NodeRecPtr nodePtr;
  jamEntry();

  PrepFailReqRef *const prepFail = (PrepFailReqRef *)&signal->theData[0];

  Uint16 TfailureNr = prepFail->failNo;
  cprepFailedNodes.clear();

  if (signal->getNoOfSections() >= 1) {
    jam();
    Uint32 senderRef = signal->getSendersBlockRef();
    Uint32 senderVersion = getNodeInfo(refToNode(senderRef)).m_version;
    ndbrequire(ndbd_send_node_bitmask_in_section(senderVersion));
    SegmentedSectionPtr ptr;
    SectionHandle handle(this, signal);
    ndbrequire(handle.getSection(ptr, 0));
    ndbrequire(ptr.sz <= NdbNodeBitmask::Size);
    copy(cprepFailedNodes.rep.data, ptr);
    releaseSections(handle);
  } else {
    jam();
    cprepFailedNodes.assign(NdbNodeBitmask48::Size, prepFail->theNodes);
  }
  ndbassert(prepFail->noOfNodes == cprepFailedNodes.count());

  if (TfailureNr != cfailureNr) {
    jam();
    /**---------------------------------------------------------------------
     * WE HAVE ALREADY STARTING A NEW ATTEMPT TO EXCLUDE A NUMBER OF NODES.
     *  IGNORE
     *----------------------------------------------------------------------*/
    return;
  }  // if

  cfailedNodes = cprepFailedNodes;

  cfailureNr = cfailureNr + 1;
  // Failure number may not wrap
  ndbrequire(cfailureNr != 0);
  for (nodePtr.i = 1; nodePtr.i < MAX_NDB_NODES; nodePtr.i++) {
    ptrAss(nodePtr, nodeRec);
    if (nodePtr.p->phase == ZRUNNING) {
      jamLine(nodePtr.i);
      sendPrepFailReq(signal, nodePtr.i);
    }  // if
  }    // for
  return;
}  // Qmgr::execPREP_FAILREF()

/*---------------------------------------------------------------------------*/
/*    THE PRESIDENT IS NOW COMMITTING THE PREVIOUSLY PREPARED NODE FAILURE.  */
/*---------------------------------------------------------------------------*/
/***********************/
/* COMMIT_FAILREQ     */
/***********************/
void Qmgr::execCOMMIT_FAILREQ(Signal *signal) {
  NodeRecPtr nodePtr;
  jamEntry();

  CRASH_INSERTION(935);

  BlockReference Tblockref = signal->theData[0];
  UintR TfailureNr = signal->theData[1];
  if (Tblockref != cpdistref) {
    jam();
    return;
  }  // if

  /**
   * Block commit until node failures has stabilized
   *
   * @See RT352
   */
  UnblockCommitOrd *const unblock = (UnblockCommitOrd *)&signal->theData[0];
  unblock->failNo = TfailureNr;
  EXECUTE_DIRECT(DBDIH, GSN_UNBLOCK_COMMIT_ORD, signal,
                 UnblockCommitOrd::SignalLength);

  if ((ccommitFailureNr != TfailureNr) && (!ccommitFailedNodes.isclear())) {
    jam();
    /**-----------------------------------------------------------------------
     * WE ONLY DO THIS PART OF THE COMMIT HANDLING THE FIRST TIME WE HEAR THIS
     * SIGNAL. WE CAN HEAR IT SEVERAL TIMES IF THE PRESIDENTS KEEP FAILING.
     *-----------------------------------------------------------------------*/
    ccommitFailureNr = TfailureNr;

    Uint32 nodeFailIndex = TfailureNr % MAX_DATA_NODE_FAILURES;
    NodeFailRec *TnodeFailRec = &nodeFailRec[nodeFailIndex];
    ndbrequire(TnodeFailRec->president == 0);
    TnodeFailRec->failureNr = TfailureNr;
    TnodeFailRec->president = cpresident;
    TnodeFailRec->nodes = ccommitFailedNodes;

    SyncThreadViaReqConf *syncReq = (SyncThreadViaReqConf *)&signal->theData[0];
    syncReq->senderRef = reference();
    syncReq->senderData = TfailureNr;
    syncReq->actionType = SyncThreadViaReqConf::FOR_NODE_FAILREP;
    sendSignal(TRPMAN_REF, GSN_SYNC_THREAD_VIA_REQ, signal,
               SyncThreadViaReqConf::SignalLength, JBA);

    /**--------------------------------------------------------------------
     * WE MUST PREPARE TO ACCEPT THE CRASHED NODE INTO THE CLUSTER AGAIN BY
     * SETTING UP CONNECTIONS AGAIN AFTER THREE SECONDS OF DELAY.
     *--------------------------------------------------------------------*/
    for (nodePtr.i = 1; nodePtr.i < MAX_NDB_NODES; nodePtr.i++) {
      if (ccommitFailedNodes.get(nodePtr.i)) {
        jamLine(nodePtr.i);
        ptrCheckGuard(nodePtr, MAX_NDB_NODES, nodeRec);
        nodePtr.p->phase = ZFAIL_CLOSING;
        DEB_STARTUP(("2: phase(%u) = ZFAIL_CLOSING", nodePtr.i));
        nodePtr.p->failState = WAITING_FOR_NDB_FAILCONF;
        set_hb_count(nodePtr.i) = 0;
        c_clusterNodes.clear(nodePtr.i);
      }  // if
    }    // for

    /*----------------------------------------------------------------------*/
    /*       WE INFORM THE API'S WE HAVE CONNECTED ABOUT THE FAILED NODES.  */
    /*----------------------------------------------------------------------*/
    LinearSectionPtr lsptr[3];
    lsptr->p = TnodeFailRec->nodes.rep.data;
    lsptr->sz = TnodeFailRec->nodes.getPackedLengthInWords();

    for (nodePtr.i = 1; nodePtr.i < MAX_NODES; nodePtr.i++) {
      ptrAss(nodePtr, nodeRec);
      if (nodePtr.p->phase == ZAPI_ACTIVE) {
        jamLine(nodePtr.i);

        NodeFailRep *const nodeFail = (NodeFailRep *)&signal->theData[0];

        nodeFail->failNo = ccommitFailureNr;
        nodeFail->noOfNodes = ccommitFailedNodes.count();

        if (ndbd_send_node_bitmask_in_section(
                getNodeInfo(refToNode(nodePtr.p->blockRef)).m_version)) {
          sendSignal(nodePtr.p->blockRef, GSN_NODE_FAILREP, signal,
                     NodeFailRep::SignalLength, JBB, lsptr, 1);
        } else if (lsptr->sz <= NdbNodeBitmask48::Size) {
          TnodeFailRec->nodes.copyto(NdbNodeBitmask48::Size,
                                     nodeFail->theNodes);
          sendSignal(nodePtr.p->blockRef, GSN_NODE_FAILREP, signal,
                     NodeFailRep::SignalLength_v1, JBB);
        } else {
          ndbabort();
        }
      }  // if
    }    // for

    /**
     * Remove committed nodes from failed/prepared
     */
    cfailedNodes.bitANDC(ccommitFailedNodes);
    cprepFailedNodes.bitANDC(ccommitFailedNodes);
    ccommitFailedNodes.clear();
  }  // if
  /**-----------------------------------------------------------------------
   * WE WILL ALWAYS ACKNOWLEDGE THE COMMIT EVEN WHEN RECEIVING IT MULTIPLE
   * TIMES SINCE IT WILL ALWAYS COME FROM A NEW PRESIDENT.
   *------------------------------------------------------------------------*/
  signal->theData[0] = getOwnNodeId();
  sendSignal(Tblockref, GSN_COMMIT_FAILCONF, signal, 1, JBA);
  return;
}  // Qmgr::execCOMMIT_FAILREQ()

void Qmgr::execSYNC_THREAD_VIA_CONF(Signal *signal) {
  const SyncThreadViaReqConf *syncConf =
      (const SyncThreadViaReqConf *)&signal->theData[0];
  if (syncConf->actionType == SyncThreadViaReqConf::FOR_NODE_FAILREP) {
    jam();
    const Uint32 index = syncConf->senderData % MAX_DATA_NODE_FAILURES;
    NodeFailRec *TnodeFailRec = &nodeFailRec[index];
    ndbrequire(TnodeFailRec->president != 0);
    ndbrequire(TnodeFailRec->nodes.count() != 0);
    NodeFailRep *nodeFail = (NodeFailRep *)&signal->theData[0];
    nodeFail->failNo = TnodeFailRec->failureNr;
    nodeFail->masterNodeId = TnodeFailRec->president;
    nodeFail->noOfNodes = TnodeFailRec->nodes.count();

    LinearSectionPtr lsptr[3];
    lsptr->p = TnodeFailRec->nodes.rep.data;
    lsptr->sz = TnodeFailRec->nodes.getPackedLengthInWords();

    TnodeFailRec->president = 0;  // Mark entry as unused.

    if (ERROR_INSERTED(936)) {
      SectionHandle handle(this);
      ndbrequire(import(handle.m_ptr[0], lsptr[0].p, lsptr[0].sz));
      handle.m_cnt = 1;
      sendSignalWithDelay(NDBCNTR_REF, GSN_NODE_FAILREP, signal, 200,
                          NodeFailRep::SignalLength, &handle);
      releaseSections(handle);
    } else {
      sendSignal(NDBCNTR_REF, GSN_NODE_FAILREP, signal,
                 NodeFailRep::SignalLength, JBA, lsptr, 1);
    }
  } else if (syncConf->actionType ==
             SyncThreadViaReqConf::FOR_ACTIVATE_TRP_REQ) {
    jam();
    handle_activate_trp_req(signal, syncConf->senderData);
  } else {
    ndbabort();
  }
}

/*--------------------------------------------------------------------------*/
/* WE HAVE RECEIVED A CONFIRM OF THAT THIS NODE HAVE COMMITTED THE FAILURES.*/
/*--------------------------------------------------------------------------*/
/*******************************/
/* COMMIT_FAILCONF            */
/*******************************/
void Qmgr::execCOMMIT_FAILCONF(Signal *signal) {
  NodeRecPtr nodePtr;
  NodeRecPtr replyNodePtr;
  jamEntry();
  replyNodePtr.i = signal->theData[0];

  ptrCheckGuard(replyNodePtr, MAX_NDB_NODES, nodeRec);
  replyNodePtr.p->sendCommitFailReqStatus = Q_NOT_ACTIVE;
  for (nodePtr.i = 1; nodePtr.i < MAX_NDB_NODES; nodePtr.i++) {
    ptrAss(nodePtr, nodeRec);
    if (nodePtr.p->phase == ZRUNNING) {
      if (nodePtr.p->sendCommitFailReqStatus == Q_ACTIVE) {
        jamLine(nodePtr.i);
        return;
      }  // if
    }    // if
  }      // for
  /*-----------------------------------------------------------------------*/
  /*   WE HAVE SUCCESSFULLY COMMITTED A SET OF NODE FAILURES.              */
  /*-----------------------------------------------------------------------*/
  ctoStatus = Q_NOT_ACTIVE;
  if (!cfailedNodes.isclear()) {
    jam();
    /**----------------------------------------------------------------------
     *	A FAILURE OCCURRED IN THE MIDDLE OF THE COMMIT PROCESS. WE ARE NOW
     *  READY TO START THE FAILED NODE PROCESS FOR THIS NODE.
     *----------------------------------------------------------------------*/
    cfailureNr = cfailureNr + 1;
    for (nodePtr.i = 1; nodePtr.i < MAX_NDB_NODES; nodePtr.i++) {
      ptrAss(nodePtr, nodeRec);
      if (nodePtr.p->phase == ZRUNNING) {
        jamLine(nodePtr.i);
        sendPrepFailReq(signal, nodePtr.i);
      }  // if
    }    // for
  }      // if
  return;
}  // Qmgr::execCOMMIT_FAILCONF()

/**--------------------------------------------------------------------------
 * IF THE PRESIDENT FAILS IN THE MIDDLE OF THE COMMIT OF A FAILED NODE THEN
 * THE NEW PRESIDENT NEEDS TO QUERY THE COMMIT STATUS IN THE RUNNING NODES.
 *---------------------------------------------------------------------------*/
/*******************************/
/* PRES_TOCONF                */
/*******************************/
void Qmgr::execPRES_TOCONF(Signal *signal) {
  NodeRecPtr nodePtr;
  NodeRecPtr replyNodePtr;
  jamEntry();
  replyNodePtr.i = signal->theData[0];
  UintR TfailureNr = signal->theData[1];
  if (ctoFailureNr < TfailureNr) {
    jam();
    ctoFailureNr = TfailureNr;
  }  // if
  ptrCheckGuard(replyNodePtr, MAX_NDB_NODES, nodeRec);
  replyNodePtr.p->sendPresToStatus = Q_NOT_ACTIVE;
  for (nodePtr.i = 1; nodePtr.i < MAX_NDB_NODES; nodePtr.i++) {
    ptrAss(nodePtr, nodeRec);
    if (nodePtr.p->sendPresToStatus == Q_ACTIVE) {
      jamLine(nodePtr.i);
      return;
    }  // if
  }    // for
  /*-------------------------------------------------------------------------*/
  /* WE ARE NOW READY TO DISCOVER WHETHER THE FAILURE WAS COMMITTED OR NOT.  */
  /*-------------------------------------------------------------------------*/
  if (ctoFailureNr > ccommitFailureNr) {
    jam();
    for (nodePtr.i = 1; nodePtr.i < MAX_NDB_NODES; nodePtr.i++) {
      ptrAss(nodePtr, nodeRec);
      if (nodePtr.p->phase == ZRUNNING) {
        jamLine(nodePtr.i);
        nodePtr.p->sendCommitFailReqStatus = Q_ACTIVE;
        signal->theData[0] = cpdistref;
        signal->theData[1] = ctoFailureNr;
        sendSignal(nodePtr.p->blockRef, GSN_COMMIT_FAILREQ, signal, 2, JBA);
      }  // if
    }    // for
    return;
  }  // if
  /*-------------------------------------------------------------------------*/
  /*       WE ARE NOW READY TO START THE NEW NODE FAILURE PROCESS.           */
  /*-------------------------------------------------------------------------*/
  ctoStatus = Q_NOT_ACTIVE;
  cfailureNr = cfailureNr + 1;
  for (nodePtr.i = 1; nodePtr.i < MAX_NDB_NODES; nodePtr.i++) {
    ptrAss(nodePtr, nodeRec);
    if (nodePtr.p->phase == ZRUNNING) {
      jamLine(nodePtr.i);
      sendPrepFailReq(signal, nodePtr.i);
    }  // if
  }    // for
  return;
}  // Qmgr::execPRES_TOCONF()

/*--------------------------------------------------------------------------*/
// Provide information about the configured NDB nodes in the system.
/*--------------------------------------------------------------------------*/
void Qmgr::execREAD_NODESREQ(Signal *signal) {
  jamEntry();

  ReadNodesReq *req = (ReadNodesReq *)&signal->theData[0];
  BlockReference TBref = req->myRef;
  NodeRecPtr nodePtr;
  nodePtr.i = getOwnNodeId();
  ptrCheckGuard(nodePtr, MAX_NDB_NODES, nodeRec);

  NdbNodeBitmask tmp = c_definedNodes;
  tmp.bitANDC(c_clusterNodes);

  Uint32 packed_length1 = c_definedNodes.getPackedLengthInWords();
  Uint32 packed_length2 = c_clusterNodes.getPackedLengthInWords();
  Uint32 packed_length3 = tmp.getPackedLengthInWords();

  /**
   * After the president aborted our inclusion we know the president
   * although cpresident is ZNIL until it includes us again. A cluster node
   * that connects to us meanwhile asks again at once while we answer ZNIL,
   * see check_readnodes_reply.
   */
  const Uint32 president =
      (cpresident == ZNIL && c_inclusion_aborted_by != 0)
          ? c_inclusion_aborted_by
          : cpresident;

  if (signal->length() >= ReadNodesReq::SignalLength) {
    jam();
    ReadNodesConf *const readNodes = (ReadNodesConf *)&signal->theData[0];

    readNodes->noOfNodes = c_definedNodes.count();
    readNodes->masterNodeId = president;
    readNodes->ndynamicId = nodePtr.p->ndynamicId;

    readNodes->definedNodes = c_definedNodes;
    readNodes->clusterNodes = c_clusterNodes;
    readNodes->inactiveNodes = tmp;
    readNodes->startingNodes.clear();
    readNodes->startedNodes.clear();

    LinearSectionPtr lsptr[3];
    lsptr[0].p = readNodes->definedNodes.rep.data;
    lsptr[0].sz = 5 * NdbNodeBitmask::Size;
    sendSignal(TBref, GSN_READ_NODESCONF, signal, ReadNodesConf::SignalLength,
               JBB, lsptr, 1);
  } else if (packed_length1 <= NdbNodeBitmask48::Size &&
             packed_length2 <= NdbNodeBitmask48::Size &&
             packed_length3 <= NdbNodeBitmask48::Size) {
    jam();
    ReadNodesConf_v1 *const readNodes = (ReadNodesConf_v1 *)&signal->theData[0];
    readNodes->noOfNodes = c_definedNodes.count();
    readNodes->masterNodeId = president;
    readNodes->ndynamicId = nodePtr.p->ndynamicId;

    c_definedNodes.copyto(NdbNodeBitmask::Size, readNodes->definedNodes);
    c_clusterNodes.copyto(NdbNodeBitmask::Size, readNodes->clusterNodes);
    tmp.copyto(NdbNodeBitmask::Size, readNodes->inactiveNodes);
    NdbNodeBitmask::clear(readNodes->startingNodes);
    NdbNodeBitmask::clear(readNodes->startedNodes);

    sendSignal(TBref, GSN_READ_NODESCONF, signal,
               ReadNodesConf_v1::SignalLength, JBB);
  } else {
    ndbabort();
  }
}  // Qmgr::execREAD_NODESREQ()

void Qmgr::systemErrorBecauseOtherNodeFailed(Signal *signal, Uint32 line,
                                             NodeId failedNodeId) {
  jam();

  // Broadcast that this node is failing to other nodes
  failReport(signal, getOwnNodeId(), (UintR)ZTRUE, FailRep::ZOWN_FAILURE,
             getOwnNodeId());

  char buf[100];
  BaseString::snprintf(
      buf, 100, "Node was shutdown during startup because node %d failed",
      failedNodeId);

  progError(line, NDBD_EXIT_SR_OTHERNODEFAILED, buf);
}

void Qmgr::systemErrorLab(Signal *signal, Uint32 line, const char *message) {
  jam();
  // Broadcast that this node is failing to other nodes
  failReport(signal, getOwnNodeId(), (UintR)ZTRUE, FailRep::ZOWN_FAILURE,
             getOwnNodeId());

  // If it's known why shutdown occurred
  // an error message has been passed to this function
  progError(line, NDBD_EXIT_NDBREQUIRE, message);
}  // Qmgr::systemErrorLab()

/**---------------------------------------------------------------------------
 * A FAILURE HAVE BEEN DISCOVERED ON A NODE. WE NEED TO CLEAR A
 * NUMBER OF VARIABLES.
 *---------------------------------------------------------------------------*/
void Qmgr::failReport(Signal *signal, Uint16 aFailedNode, UintR aSendFailRep,
                      FailRep::FailCause aFailCause, Uint16 sourceNode) {
  UintR tfrMinDynamicId;
  NodeRecPtr failedNodePtr;
  NodeRecPtr nodePtr;
  NodeRecPtr presidentNodePtr;

  ndbassert((!aSendFailRep) || (sourceNode != 0));

  failedNodePtr.i = aFailedNode;
  ptrCheckGuard(failedNodePtr, MAX_NDB_NODES, nodeRec);
  if (failedNodePtr.p->phase == ZRUNNING) {
    jam();

#ifdef ERROR_INSERT
    if (ERROR_INSERTED(938)) {
      nodeFailCount++;
      g_eventLogger->info(
          "QMGR : execFAIL_REP(Failed : %u Source : %u  Cause : %u) : "
          "%u nodes have failed",
          aFailedNode, sourceNode, aFailCause, nodeFailCount);
      /* Count DB nodes */
      Uint32 nodeCount = 0;
      for (Uint32 i = 1; i < MAX_NDB_NODES; i++) {
        if (getNodeInfo(i).getType() == NODE_TYPE_DB) nodeCount++;
      }

      /* When > 25% of cluster has failed, resume communications */
      if (nodeFailCount > (nodeCount / 4)) {
        g_eventLogger->info(
            "QMGR : execFAIL_REP > 25%% nodes failed, resuming comms");
        Signal25 save;
        std::memcpy(&save, signal, sizeof(save));
        signal->theData[0] = 9991;
        sendSignal(CMVMI_REF, GSN_DUMP_STATE_ORD, signal, 1, JBB);
        std::memcpy(signal, &save, sizeof(save));
        nodeFailCount = 0;
        SET_ERROR_INSERT_VALUE(932);
      }
    }
#endif

    /* WE ALSO NEED TO ADD HERE SOME CODE THAT GETS OUR NEW NEIGHBOURS. */
    if (cpresident == getOwnNodeId()) {
      jam();
      if (failedNodePtr.p->sendCommitFailReqStatus == Q_ACTIVE) {
        jam();
        signal->theData[0] = failedNodePtr.i;
        sendSignal(QMGR_REF, GSN_COMMIT_FAILCONF, signal, 1, JBA);
      }  // if
      if (failedNodePtr.p->sendPresToStatus == Q_ACTIVE) {
        jam();
        signal->theData[0] = failedNodePtr.i;
        signal->theData[1] = ccommitFailureNr;
        sendSignal(QMGR_REF, GSN_PRES_TOCONF, signal, 2, JBA);
      }  // if
    }    // if
    DEB_STARTUP(("phase(%u) = ZPREPARE_FAIL", failedNodePtr.i));
    failedNodePtr.p->phase = ZPREPARE_FAIL;
    failedNodePtr.p->sendPrepFailReqStatus = Q_NOT_ACTIVE;
    failedNodePtr.p->sendCommitFailReqStatus = Q_NOT_ACTIVE;
    failedNodePtr.p->sendPresToStatus = Q_NOT_ACTIVE;
    set_hb_count(failedNodePtr.i) = 0;
    if (aSendFailRep == ZTRUE) {
      jam();
      if (failedNodePtr.i != getOwnNodeId()) {
        jam();
        FailRep *const failRep = (FailRep *)&signal->theData[0];
        failRep->failNodeId = failedNodePtr.i;
        failRep->failCause = aFailCause;
        failRep->failSourceNodeId = sourceNode;
        sendSignal(failedNodePtr.p->blockRef, GSN_FAIL_REP, signal,
                   FailRep::SignalLength, JBA);
      }  // if
      for (nodePtr.i = 1; nodePtr.i < MAX_NDB_NODES; nodePtr.i++) {
        ptrAss(nodePtr, nodeRec);
        if (nodePtr.p->phase == ZRUNNING) {
          jamLine(nodePtr.i);
          FailRep *const failRep = (FailRep *)&signal->theData[0];
          failRep->failNodeId = failedNodePtr.i;
          failRep->failCause = aFailCause;
          failRep->failSourceNodeId = sourceNode;
          sendSignal(nodePtr.p->blockRef, GSN_FAIL_REP, signal,
                     FailRep::SignalLength, JBA);
        }  // if
      }    // for
    }      // if
    if (failedNodePtr.i == getOwnNodeId()) {
      jam();
      return;
    }  // if

    if (unlikely(m_connectivity_check.reportNodeFailure(failedNodePtr.i))) {
      jam();
      connectivityCheckCompleted(signal);
    }

    failedNodePtr.p->ndynamicId = 0;
    findNeighbours(signal, __LINE__);
    const bool president_failed = failedNodePtr.i == cpresident;
    if (failedNodePtr.i == cpresident) {
      jam();
      /**--------------------------------------------------------------------
       * IF PRESIDENT HAVE FAILED WE MUST CALCULATE THE NEW PRESIDENT BY
       * FINDING THE NODE WITH THE MINIMUM DYNAMIC IDENTITY.
       *---------------------------------------------------------------------*/
      tfrMinDynamicId = (UintR)-1;
      for (nodePtr.i = 1; nodePtr.i < MAX_NDB_NODES; nodePtr.i++) {
        ptrAss(nodePtr, nodeRec);
        if (nodePtr.p->phase == ZRUNNING) {
          jamLine(nodePtr.i);
          if ((nodePtr.p->ndynamicId & 0xFFFF) < tfrMinDynamicId) {
            jam();
            tfrMinDynamicId = (nodePtr.p->ndynamicId & 0xFFFF);
            cpresident = nodePtr.i;
          }  // if
        }    // if
      }      // for
      presidentNodePtr.i = cpresident;
      ptrCheckGuard(presidentNodePtr, MAX_NDB_NODES, nodeRec);
      cpdistref = presidentNodePtr.p->blockRef;
      if (cpresident == getOwnNodeId()) {
        CRASH_INSERTION(920);
        cfailureNr = cprepareFailureNr;
        ctoFailureNr = 0;
        ctoStatus = Q_ACTIVE;
        DEB_STARTUP(("2:Clear c_start.m_startNode"));
        c_start.reset();  // Don't take over nodes being started
        if (!ccommitFailedNodes.isclear()) {
          jam();
          /**-----------------------------------------------------------------
           * IN THIS SITUATION WE ARE UNCERTAIN OF WHETHER THE NODE FAILURE
           * PROCESS WAS COMMITTED. WE NEED TO QUERY THE OTHER NODES ABOUT
           * THEIR STATUS.
           *-----------------------------------------------------------------*/
          for (nodePtr.i = 1; nodePtr.i < MAX_NDB_NODES; nodePtr.i++) {
            jam();
            ptrAss(nodePtr, nodeRec);
            if (nodePtr.p->phase == ZRUNNING) {
              jam();
              nodePtr.p->sendPresToStatus = Q_ACTIVE;
              signal->theData[0] = cpdistref;
              signal->theData[1] = cprepareFailureNr;
              sendSignal(nodePtr.p->blockRef, GSN_PRES_TOREQ, signal, 1, JBA);
            }  // if
          }    // for
        } else {
          jam();
          /*-----------------------------------------------------------------*/
          // In this case it could be that a commit process is still ongoing.
          // If so we must conclude it as the new master.
          /*-----------------------------------------------------------------*/
          for (nodePtr.i = 1; nodePtr.i < MAX_NDB_NODES; nodePtr.i++) {
            ptrAss(nodePtr, nodeRec);
            if (nodePtr.p->phase == ZRUNNING) {
              jamLine(nodePtr.i);
              nodePtr.p->sendCommitFailReqStatus = Q_ACTIVE;
              signal->theData[0] = cpdistref;
              signal->theData[1] = ccommitFailureNr;
              sendSignal(nodePtr.p->blockRef, GSN_COMMIT_FAILREQ, signal, 2,
                         JBA);
            }  // if
          }    // for
        }      // if
      }        // if
    }          // if
    cfailedNodes.set(failedNodePtr.i);

    /* We are at the start of failure processing.
     * Can take some time to process
     * Calculate the new end state membership
     */
    NdbNodeBitmask survivors(c_clusterNodes);
    survivors.bitANDC(cfailedNodes);

    if (sourceNode == getOwnNodeId()) {
      g_eventLogger->info(
          "Node %u leaving cluster due to %s.  "
          "Members : %s",
          failedNodePtr.i, FailRep::getFailCauseText(aFailCause),
          BaseString::getPrettyText(survivors).c_str());
    } else {
      g_eventLogger->info(
          "Node %u leaving cluster due to %s (notified by node %u).  "
          "Members : %s",
          failedNodePtr.i, FailRep::getFailCauseText(aFailCause), sourceNode,
          BaseString::getPrettyText(survivors).c_str());
    }
    if (president_failed) {
      jam();
      fail_starting_nodes(signal);
    }
  }  // if
}  // Qmgr::failReport()

/**
 * The president failed in a node restart: the started nodes survive it,
 * the nodes that have not started exit (failReportLab, execPREP_FAILREQ),
 * so in a cluster start this is not reached. The nodes the president was
 * including are still starting here, and they exit since they lose their
 * president. The new president does not go on with their inclusion
 * (failReport), so they fail here as in bug#42422, also those left to the
 * failed president (lost_starting_node). They are failed in this node
 * only: a node that has not sent us CM_NODEINFOREQ has no block reference
 * to send FAIL_REP to. The other members fail them in the same way, and
 * CLOSE_COMCONF has the president add them to the node failure
 * (PREP_FAILREF).
 */
void Qmgr::fail_starting_nodes(Signal *signal) {
  NodeRecPtr nodePtr;
  for (nodePtr.i = 1; nodePtr.i < MAX_NDB_NODES; nodePtr.i++) {
    ptrAss(nodePtr, nodeRec);
    if (nodePtr.p->phase == ZSTARTING) {
      jamLine(nodePtr.i);
      c_lost_starting_nodes.clear(nodePtr.i);
      nodePtr.p->phase = ZRUNNING;
      failReport(signal, nodePtr.i, (UintR)ZFALSE,
                 FailRep::ZOTHERNODE_FAILED_DURING_START, getOwnNodeId());
    }
  }
}

/*---------------------------------------------------------------------------*/
/*       INPUT:  TTDI_DYN_ID                                                 */
/*       OUTPUT: TTDI_NODE_ID                                                */
/*---------------------------------------------------------------------------*/
Uint16 Qmgr::translateDynamicIdToNodeId(Signal *signal, UintR TdynamicId) {
  NodeRecPtr tdiNodePtr;
  Uint16 TtdiNodeId = ZNIL;

  for (tdiNodePtr.i = 1; tdiNodePtr.i < MAX_NDB_NODES; tdiNodePtr.i++) {
    jam();
    ptrAss(tdiNodePtr, nodeRec);
    if (tdiNodePtr.p->ndynamicId == TdynamicId) {
      jam();
      TtdiNodeId = tdiNodePtr.i;
      break;
    }  // if
  }    // for
  if (TtdiNodeId == ZNIL) {
    jam();
    systemErrorLab(signal, __LINE__);
  }  // if
  return TtdiNodeId;
}  // Qmgr::translateDynamicIdToNodeId()

/**--------------------------------------------------------------------------
 *       WHEN RECEIVING PREPARE FAILURE REQUEST WE WILL IMMEDIATELY CLOSE
 *       COMMUNICATION WITH ALL THOSE NODES.
 *--------------------------------------------------------------------------*/
void Qmgr::sendCloseComReq(Signal *signal, BlockReference TBRef,
                           Uint16 aFailNo) {
  jam();
  CloseComReqConf *const closeCom = (CloseComReqConf *)&signal->theData[0];

  closeCom->xxxBlockRef = TBRef;
  closeCom->requestType = CloseComReqConf::RT_NODE_FAILURE;
  closeCom->failNo = aFailNo;
  closeCom->noOfNodes = cprepFailedNodes.count();
  closeCom->m_dbHbSender = cneighbourl;
  {
    closeCom->failedNodeId = 0; /* Indicates we're sending bitmask */
    LinearSectionPtr lsptr[3];
    lsptr[0].p = cprepFailedNodes.rep.data;
    lsptr[0].sz = cprepFailedNodes.getPackedLengthInWords();
    sendSignal(TRPMAN_REF, GSN_CLOSE_COMREQ, signal,
               CloseComReqConf::SignalLengthDB, JBB, lsptr, 1);
  }

}  // Qmgr::sendCloseComReq()

void Qmgr::sendPrepFailReqRef(Signal *signal, Uint32 dstBlockRef,
                              GlobalSignalNumber gsn, Uint32 blockRef,
                              Uint32 failNo, const NdbNodeBitmask &nodes) {
  PrepFailReqRef *const prepFail = (PrepFailReqRef *)&signal->theData[0];
  prepFail->xxxBlockRef = blockRef;
  prepFail->failNo = failNo;
  prepFail->noOfNodes = nodes.count();
  Uint32 packed_length = nodes.getPackedLengthInWords();

  if (ndbd_send_node_bitmask_in_section(
          getNodeInfo(refToNode(dstBlockRef)).m_version)) {
    Uint32 *temp_failed_nodes = &signal->theData[PrepFailReqRef::SignalLength];
    nodes.copyto(NdbNodeBitmask::Size, temp_failed_nodes);
    LinearSectionPtr lsptr[3];
    lsptr[0].p = temp_failed_nodes;
    lsptr[0].sz = packed_length;
    sendSignal(dstBlockRef, gsn, signal, PrepFailReqRef::SignalLength, JBA,
               lsptr, 1);
  } else if (packed_length <= NdbNodeBitmask48::Size) {
    nodes.copyto(NdbNodeBitmask48::Size, prepFail->theNodes);
    sendSignal(dstBlockRef, gsn, signal, PrepFailReqRef::SignalLength_v1, JBA);
  } else {
    ndbabort();
  }
}

/**--------------------------------------------------------------------------
 *       SEND PREPARE FAIL REQUEST FROM PRESIDENT.
 *---------------------------------------------------------------------------*/
void Qmgr::sendPrepFailReq(Signal *signal, Uint16 aNode) {
  NodeRecPtr sendNodePtr;
  sendNodePtr.i = aNode;
  ptrCheckGuard(sendNodePtr, MAX_NDB_NODES, nodeRec);
  sendNodePtr.p->sendPrepFailReqStatus = Q_ACTIVE;

  sendPrepFailReqRef(signal, sendNodePtr.p->blockRef, GSN_PREP_FAILREQ,
                     reference(), cfailureNr, cfailedNodes);
}  // Qmgr::sendPrepFailReq()

/**
 * Arbitration module.  Rest of QMGR calls us only via
 * the "handle" routines.
 */

/**
 * Config signals are logically part of CM_REG.
 */
void Qmgr::execARBIT_CFG(Signal *signal, NodeBitmaskPOD arbit_mask) {
  jamEntry();
  ArbitSignalData *sd = (ArbitSignalData *)&signal->theData[0];
  unsigned rank = sd->code;
  ndbrequire(1 <= rank && rank <= 2);
  arbitRec.apiMask[0].bitOR(arbit_mask);
  arbitRec.apiMask[rank].assign(arbit_mask);
}

/**
 * ContinueB delay (0=JBA 1=JBB)
 */
Uint32 Qmgr::getArbitDelay() {
  switch (arbitRec.state) {
    case ARBIT_NULL:
      jam();
      break;
    case ARBIT_INIT:
      jam();
      return 100;
    case ARBIT_FIND:
      jam();
      return 100;
    case ARBIT_PREP1:
      jam();
      return 100;
    case ARBIT_PREP2:
      jam();
      return 100;
    case ARBIT_START:
      jam();
      return 100;
    case ARBIT_RUN:
      jam();
      return 1000;
    case ARBIT_CHOOSE:
      jam();
      return 10;
    case ARBIT_CRASH:  // if we could wait
      jam();
      return 100;
  }
  ndbabort();
  return (Uint32)-1;
}

/**
 * Time to wait for reply.  There is only 1 config parameter
 * (timeout for CHOOSE).  XXX The rest are guesses.
 */
Uint32 Qmgr::getArbitTimeout() {
  switch (arbitRec.state) {
    case ARBIT_NULL:
      jam();
      break;
    case ARBIT_INIT:  // not used
      jam();
      [[fallthrough]];
    case ARBIT_FIND:
      jam();
      /* This timeout will be used only to print out a warning
       * when a suitable arbitrator is not found.
       */
      return 60000;
    case ARBIT_PREP1:
      jam();
      [[fallthrough]];
    case ARBIT_PREP2:
      jam();
      return 1000 + cnoOfNodes * Uint32(hb_send_timer.getDelay());
    case ARBIT_START:
      jam();
      return 1000 + arbitRec.timeout;
    case ARBIT_RUN:  // not used (yet)
      jam();
      return 1000;
    case ARBIT_CHOOSE:
      jam();
      return arbitRec.timeout;
    case ARBIT_CRASH:  // if we could wait
      jam();
      return 100;
  }
  ndbabort();
  return (Uint32)-1;
}

/**
 * Start arbitration thread when we are president and database
 * is opened for the first time.
 *
 * XXX  Do arbitration check just like on node failure.  Since
 * there is no arbitrator yet, must win on counts alone.
 */
void Qmgr::handleArbitStart(Signal *signal) {
  jam();
  ndbrequire(cpresident == getOwnNodeId());
  ndbrequire(arbitRec.state == ARBIT_NULL);
  arbitRec.state = ARBIT_INIT;
  DEB_ARBIT(("Arbit state = ARBIT_INIT from NULL"));
  arbitRec.newstate = true;
  startArbitThread(signal);
}

/**
 * Handle API node failure.  Called also by non-president nodes.
 * If we are president go back to INIT state, otherwise to NULL.
 * Start new thread to save time.
 */
void Qmgr::handleArbitApiFail(Signal *signal, Uint16 nodeId) {
  if (arbitRec.node != nodeId) {
    jam();
    return;
  }
  reportArbitEvent(signal, NDB_LE_ArbitState);
  arbitRec.node = 0;
  switch (arbitRec.state) {
    case ARBIT_NULL:  // should not happen
      jam();
      break;
    case ARBIT_INIT:
      jam();
      break;
    case ARBIT_FIND:
      jam();
      break;
    case ARBIT_PREP1:  // start from beginning
      jam();
      [[fallthrough]];
    case ARBIT_PREP2:
      jam();
      [[fallthrough]];
    case ARBIT_START:
      jam();
      [[fallthrough]];
    case ARBIT_RUN:
      if (cpresident == getOwnNodeId()) {
        jam();
        arbitRec.state = ARBIT_INIT;
        DEB_ARBIT(("Arbit state = ARBIT_INIT from RUN"));
        arbitRec.newstate = true;
        startArbitThread(signal);
      } else {
        jam();
        arbitRec.state = ARBIT_NULL;
        DEB_ARBIT(("Arbit state = ARBIT_NULL from RUN"));
      }
      break;
    case ARBIT_CHOOSE:  // XXX too late
      jam();
      break;
    case ARBIT_CRASH:
      jam();
      break;
    default:
      ndbabort();
  }
}

/**
 * Handle promotion of a rank-1 arbitrator candidate.  Called by the
 * president when an API node becomes ZAPI_ACTIVE while the current
 * arbitrator is a rank-2 fallback.  Tells the rank-2 arbitrator to
 * stop and re-runs the FIND -> PREP1 -> PREP2 -> START sequence so
 * the new rank-1 candidate takes over.  The mgmd-side startup gate
 * in MgmtSrvr::start() exits its wait loop once ArbitMgr::doStart()
 * is invoked again on the newly elected mgmd.
 */
void Qmgr::handleArbitApiPromotion(Signal *signal) {
  jam();
  ndbrequire(cpresident == getOwnNodeId());
  ndbrequire(arbitRec.method == ArbitRec::METHOD_DEFAULT);
  ndbrequire(arbitRec.state == ARBIT_RUN);
  ndbrequire(arbitRec.node != 0);

  /*
   * Tell the current rank-2 arbitrator to stop its thread so it does
   * not keep responding to ARBIT_CHOOSEREQ with a stale ticket.  Even
   * if the message is lost, mismatched tickets at the new arbitrator
   * round will reject any stray CHOOSE attempts.
   */
  BlockReference blockRef = calcApiClusterMgrBlockRef(arbitRec.node);
  ArbitSignalData *sd = (ArbitSignalData *)&signal->theData[0];
  sd->sender = getOwnNodeId();
  sd->code = 0;
  sd->node = arbitRec.node;
  sd->ticket = arbitRec.ticket;
  sd->mask.clear();
  sendSignal(blockRef, GSN_ARBIT_STOPORD, signal,
             ArbitSignalData::SignalLength, JBB);

  /*
   * Report the demotion as an arbitrator-state transition so it lands
   * in every data node's local log (via reportArbitEvent) as well as
   * the cluster log.  Operators see:
   *   "Lost arbitrator node N - demoted by rank 1 promotion [state=6]"
   */
  arbitRec.code = ArbitCode::ApiDemoted;
  reportArbitEvent(signal, NDB_LE_ArbitState);

  arbitRec.node = 0;
  arbitRec.state = ARBIT_INIT;
  DEB_ARBIT(("Arbit state = ARBIT_INIT from RUN (rank 1 promotion)"));
  arbitRec.newstate = true;
  startArbitThread(signal);
}

/**
 * Handle NDB node add.  Ignore if arbitration thread not yet
 * started.  If PREP is not ready, go back to INIT.  Otherwise
 * the new node gets arbitrator and ticket once we reach RUN state.
 * Start new thread to save time.
 */
void Qmgr::handleArbitNdbAdd(Signal *signal, Uint16 nodeId) {
  jam();
  ndbrequire(cpresident == getOwnNodeId());
  switch (arbitRec.state) {
    case ARBIT_NULL:  // before db opened
      jam();
      break;
    case ARBIT_INIT:  // start from beginning
      jam();
      [[fallthrough]];
    case ARBIT_FIND:
      jam();
      [[fallthrough]];
    case ARBIT_PREP1:
      jam();
      [[fallthrough]];
    case ARBIT_PREP2:
      jam();
      arbitRec.state = ARBIT_INIT;
      DEB_ARBIT(("Arbit state = ARBIT_INIT from PREP2"));
      arbitRec.newstate = true;
      startArbitThread(signal);
      break;
    case ARBIT_START:  // process in RUN state
      jam();
      [[fallthrough]];
    case ARBIT_RUN:
      jam();
      arbitRec.newMask.set(nodeId);
      break;
    case ARBIT_CHOOSE:  // XXX too late
      jam();
      break;
    case ARBIT_CRASH:
      jam();
      break;
    default:
      ndbabort();
  }
}

/**
 * Check in ARBIT_RUN that there is an arbitrator that can be asked.
 *
 * A node that takes over as president has its arbitrator and ticket from
 * the ARBIT_PREPREQ signals of the old president, and each node handles
 * the failure of an API node on its own. A node that handles the failure
 * of an arbitrator before it gets the PrepPart2 that names it enters
 * ARBIT_RUN with an arbitrator that is gone, and nothing tells it so
 * afterwards.
 *
 * ARBIT_CHOOSEREQ to an arbitrator that is not connected is dropped, so
 * the node would wait for the arbitration timeout and then fail. Sent to
 * arbitrator 0 it would be taken as a signal to our own node.
 *
 * With external arbitration there is no arbitrator node to check.
 */
bool Qmgr::arbitRunHasArbitrator() {
  ndbrequire(arbitRec.state == ARBIT_RUN);
  if (arbitRec.method != ArbitRec::METHOD_DEFAULT) {
    jam();
    return true;
  }
  if (arbitRec.node == 0) {
    jam();
    g_eventLogger->info("Arbitration state is ARBIT_RUN with no arbitrator");
    return false;
  }
  if (!c_connectedNodes.get(arbitRec.node)) {
    jam();
    g_eventLogger->info("Arbitrator node %u is not connected",
                        (unsigned)arbitRec.node);
    return false;
  }
  return true;
}

/**
 * Check if current nodeset can survive.  The decision is
 * based on node count, node groups, and on external arbitrator
 * (if we have one).  Always starts a new thread because
 * 1) CHOOSE cannot wait 2) if we are new president we need
 * a thread 3) if we are old president it does no harm.
 *
 * The following logic governs if we will survive or not.
 * 1) If at least one node group is fully dead then we will not survive.
 * 2) If 1) is false AND at least one group is fully alive then we will
 *    survive.
 * 3) If 1) AND 2) is false AND a majority of the previously alive nodes are
 *    dead then we will not survive.
 * 4) If 1) AND 2) AND 3) is false AND a majority of the previously alive
 *    nodes are still alive, then we will survive.
 * 5) If 1) AND 2) AND 3) AND 4) is false then exactly half of the previously
 *    alive nodes are dead and the other half is alive. In this case we will
 *    ask the arbitrator whether we can continue or not. If no arbitrator is
 *    currently selected then we will fail. If an arbitrator exists then it
 *    will respond with either WIN in which case our part of the cluster will
 *    remain alive and LOSE in which case our part of the cluster will not
 *    survive.
 *
 * The number of previously alive nodes are the sum of the currently alive
 * nodes plus the number of nodes currently forming a node set that will
 * die. All other nodes was dead in a previous node fail transaction and are
 * not counted in the number of previously alive nodes.
 */
void Qmgr::handleArbitCheck(Signal *signal) {
  jam();
  Uint32 prev_alive_nodes = count_previously_alive_nodes();
  ndbrequire(cpresident == getOwnNodeId());
  NdbNodeBitmask survivorNodes;
  NdbNodeBitmask beforeFailureNodes;
  /**
   * computeArbitNdbMask will only count nodes in the state ZRUNNING, crashed
   * nodes are thus not part of this set of nodes. The method
   * count_previously_alive_nodes counts both nodes in ZRUNNING and in
   * ZPREPARE_FAIL but deducts those that was previously not started to ensure
   * that we don't rely on non-started nodes in our check for whether
   * arbitration is required.
   */
  computeArbitNdbMask(survivorNodes);
  computeBeforeFailNdbMask(beforeFailureNodes);
  {
    jam();
    CheckNodeGroups *sd = (CheckNodeGroups *)&signal->theData[0];
    sd->blockRef = reference();
    sd->requestType = CheckNodeGroups::Direct | CheckNodeGroups::ArbitCheck |
                      CheckNodeGroups::UseBeforeFailMask;
    sd->mask = survivorNodes;
    sd->before_fail_mask = beforeFailureNodes;
    EXECUTE_DIRECT(DBDIH, GSN_CHECKNODEGROUPSREQ, signal,
                   CheckNodeGroups::SignalLengthArbitCheckLong);
    jamEntry();
    if (ERROR_INSERTED(943)) {
      ndbout << "Requiring arbitration, even if there is no"
             << " possible split." << endl;
      sd->output = CheckNodeGroups::Partitioning;
      DEB_ARBIT(("Arbit state = ARBIT_RUN in 943"));
      arbitRec.state = ARBIT_RUN;
    }
    switch (sd->output) {
      case CheckNodeGroups::Win:
        jam();
        arbitRec.code = ArbitCode::WinGroups;
        break;
      case CheckNodeGroups::Lose:
        jam();
        arbitRec.code = ArbitCode::LoseGroups;
        break;
      case CheckNodeGroups::Partitioning:
        jam();
        arbitRec.code = ArbitCode::Partitioning;
        if (2 * survivorNodes.count() > prev_alive_nodes) {
          /**
           * We have lost nodes in all node groups so we are in a
           * potentially partitioned state. If we have the majority
           * of the nodes in this partition we will definitely
           * survive.
           */
          jam();
          arbitRec.code = ArbitCode::WinNodes;
        } else if (2 * survivorNodes.count() < prev_alive_nodes) {
          jam();
          /**
           * More than half of the live nodes failed and nodes from
           * all node groups failed, we are definitely in a losing
           * streak and we will be part of the failing side. Time
           * to crash.
           */
          arbitRec.code = ArbitCode::LoseNodes;
        } else {
          jam();
          /**
           * Half of the live nodes failed, we can be in a partitioned
           * state, use the arbitrator to decide what to do next.
           */
        }
        break;
      default:
        ndbabort();
    }
  }
  /**
   * In ARBIT_RUN we keep the arbitrator if we win without it, and we ask
   * it if half of the nodes are left. Both need an arbitrator that can
   * be asked. If there is none we do as in any other state: look for a
   * new arbitrator if we win, and fail if half of the nodes are left.
   */
  const bool arbit_run =
      (arbitRec.state == ARBIT_RUN) && arbitRunHasArbitrator();
  switch (arbitRec.code) {
    case ArbitCode::LoseNodes:
      jam();
      goto crashme;
    case ArbitCode::LoseGroups:
      jam();
      goto crashme;
    case ArbitCode::WinNodes:
      jam();
      [[fallthrough]];
    case ArbitCode::WinGroups:
      jam();
      if (arbit_run) {
        jam();
        break;
      }
      arbitRec.state = ARBIT_INIT;
      DEB_ARBIT(("Arbit state = ARBIT_INIT from non-RUN WinGroups"));
      arbitRec.newstate = true;
      break;
    case ArbitCode::Partitioning:
      if (arbit_run) {
        jam();
        arbitRec.state = ARBIT_CHOOSE;
        DEB_ARBIT(("Arbit state = ARBIT_CHOOSE from RUN"));
        arbitRec.newstate = true;
        break;
      }
      if (arbitRec.apiMask[0].count() != 0) {
        jam();
        arbitRec.code = ArbitCode::LoseNorun;
      } else {
        jam();
        arbitRec.code = ArbitCode::LoseNocfg;
      }
      goto crashme;
    default:
    crashme:
      jam();
      arbitRec.state = ARBIT_CRASH;
      DEB_ARBIT(("Arbit state = ARBIT_CRASH"));
      arbitRec.newstate = true;
      break;
  }
  reportArbitEvent(signal, NDB_LE_ArbitResult);
  switch (arbitRec.state) {
    default:
      jam();
      arbitRec.newMask.bitAND(survivorNodes);  // delete failed nodes
      arbitRec.recvMask.bitAND(survivorNodes);
      sendCommitFailReq(signal);  // start commit of failed nodes
      break;
    case ARBIT_CHOOSE:
      jam();
      break;
    case ARBIT_CRASH:
      jam();
      break;
  }
  startArbitThread(signal);
}

/**
 * Start a new continueB thread.  The thread id is incremented
 * so that any old thread will exit.
 */
void Qmgr::startArbitThread(Signal *signal) {
  jam();
  ndbrequire(cpresident == getOwnNodeId());
  arbitRec.code = ArbitCode::ThreadStart;
  reportArbitEvent(signal, NDB_LE_ArbitState);
  signal->theData[1] = ++arbitRec.thread;
  runArbitThread(signal);
}

/**
 * Handle arbitration thread.  The initial thread normally ends
 * up in RUN state.  New thread can be started to save time.
 */
void Qmgr::runArbitThread(Signal *signal) {
#ifdef DEBUG_ARBIT
  char buf[256];
  NdbNodeBitmask ndbMask;
  char maskbuf[NdbNodeBitmask::TextLength + 1];
  computeArbitNdbMask(ndbMask);
  ndbout << "arbit thread:";
  ndbout << " state=" << arbitRec.state;
  ndbout << " newstate=" << arbitRec.newstate;
  ndbout << " thread=" << arbitRec.thread;
  ndbout << " node=" << arbitRec.node;
  arbitRec.ticket.getText(buf, sizeof(buf));
  ndbout << " ticket=" << buf;
  ndbMask.getText(maskbuf);
  ndbout << " ndbmask=" << maskbuf;
  ndbout << " sendcount=" << arbitRec.sendCount;
  ndbout << " recvcount=" << arbitRec.recvCount;
  arbitRec.recvMask.getText(maskbuf);
  ndbout << " recvmask=" << maskbuf;
  ndbout << " code=" << arbitRec.code;
  ndbout << endl;
#endif
  if (signal->theData[1] != arbitRec.thread) {
    jam();
    return;  // old thread dies
  }
  switch (arbitRec.state) {
    case ARBIT_INIT:  // main thread
      jam();
      stateArbitInit(signal);
      break;
    case ARBIT_FIND:
      jam();
      stateArbitFind(signal);
      break;
    case ARBIT_PREP1:
      jam();
      [[fallthrough]];
    case ARBIT_PREP2:
      jam();
      stateArbitPrep(signal);
      break;
    case ARBIT_START:
      jam();
      stateArbitStart(signal);
      break;
    case ARBIT_RUN:
      jam();
      stateArbitRun(signal);
      break;
    case ARBIT_CHOOSE:  // partitition thread
      jam();
      if (ERROR_INSERTED(945) && arbitRec.code == ArbitCode::WinChoose) {
        // Delay ARBIT_CHOOSE until NdbAPI node is disconnected
        break;
      }
      stateArbitChoose(signal);
      break;
    case ARBIT_CRASH:
      jam();
      stateArbitCrash(signal);
      break;
    default:
      ndbabort();
  }
  signal->theData[0] = ZARBIT_HANDLING;
  signal->theData[1] = arbitRec.thread;
  signal->theData[2] = arbitRec.state;  // just for signal log
  Uint32 delay = getArbitDelay();
  if (delay == 0) {
    jam();
    sendSignal(QMGR_REF, GSN_CONTINUEB, signal, 3, JBA);
  } else if (delay == 1) {
    jam();
    sendSignal(QMGR_REF, GSN_CONTINUEB, signal, 3, JBB);
  } else {
    jam();
    sendSignalWithDelay(QMGR_REF, GSN_CONTINUEB, signal, delay, 3);
  }  // if
}

/**
 * Handle INIT state.  Generate next ticket.  Switch to FIND
 * state without delay.
 */
void Qmgr::stateArbitInit(Signal *signal) {
  if (arbitRec.newstate) {
    jam();
    CRASH_INSERTION((Uint32)910 + arbitRec.state);

    arbitRec.node = 0;
    arbitRec.ticket.update();
    arbitRec.newMask.clear();
    arbitRec.code = 0;
    arbitRec.newstate = false;
  }
  arbitRec.setTimestamp();  // Init arbitration timer
  arbitRec.state = ARBIT_FIND;
  DEB_ARBIT(("Arbit state = ARBIT_FIND"));
  arbitRec.newstate = true;
  stateArbitFind(signal);
}

/**
 * Handle FIND state.  Find first arbitrator which is alive
 * and invoke PREP state without delay.  If none are found,
 * loop in FIND state.  This is forever if no arbitrators
 * are configured (not the normal case).
 *
 * XXX  Add adaptive behaviour to avoid getting stuck on API
 * nodes which are alive but do not respond or die too soon.
 */
void Qmgr::stateArbitFind(Signal *signal) {
  if (arbitRec.newstate) {
    jam();
    CRASH_INSERTION((Uint32)910 + arbitRec.state);

    arbitRec.code = 0;
    arbitRec.findStartTime = NdbTick_getCurrentTicks();
    arbitRec.newstate = false;
  }

  switch (arbitRec.method) {
    case ArbitRec::METHOD_EXTERNAL: {
      // Don't select any API node as arbitrator
      arbitRec.node = 0;
      arbitRec.state = ARBIT_PREP1;
      DEB_ARBIT(("Arbit state = ARBIT_PREP1"));
      arbitRec.newstate = true;
      stateArbitPrep(signal);
      return;
      break;
    }

    case ArbitRec::METHOD_DEFAULT: {
      NodeRecPtr aPtr;
      const unsigned stop = NodeBitmask::NotFound;

      /*
       * Always prefer a rank-1 arbitrator candidate (e.g. ndb_mgmd).
       * If none is currently ZAPI_ACTIVE, ArbitrationRankWait controls
       * how long we wait for one to appear before falling back to
       * rank 2.  rankWait == 0 disables the wait and preserves the
       * pre-RONDB-1058 behaviour of picking rank 2 immediately.
       */
      jam();
      aPtr.i = 0;
      while ((aPtr.i = arbitRec.apiMask[1].find(aPtr.i + 1)) != stop) {
        jam();
        ptrAss(aPtr, nodeRec);
        if (aPtr.p->phase != ZAPI_ACTIVE) continue;
        ndbrequire(c_connectedNodes.get(aPtr.i));
        arbitRec.node = aPtr.i;
        arbitRec.state = ARBIT_PREP1;
        DEB_ARBIT(("2:Arbit state = ARBIT_PREP1"));
        arbitRec.newstate = true;
        stateArbitPrep(signal);
        return;
      }

      /*
       * No rank-1 candidate active.  If the wait window has not yet
       * elapsed, return without selecting so runArbitThread() will
       * re-enter stateArbitFind() on the next CONTINUEB tick.
       */
      if (!arbitRec.rankWaitExpired()) {
        jam();
        if (arbitRec.getTimediff() > getArbitTimeout()) {
          jam();
          warningEvent(
              "Waiting up to %u ms for a rank 1 arbitrator (e.g. ndb_mgmd)",
              arbitRec.rankWait);
          arbitRec.setTimestamp();
        }
        return;
      }

      /* Wait expired (or feature disabled): allow rank-2 fallback. */
      jam();
      aPtr.i = 0;
      while ((aPtr.i = arbitRec.apiMask[2].find(aPtr.i + 1)) != stop) {
        jam();
        ptrAss(aPtr, nodeRec);
        if (aPtr.p->phase != ZAPI_ACTIVE) continue;
        ndbrequire(c_connectedNodes.get(aPtr.i));
        arbitRec.node = aPtr.i;
        arbitRec.state = ARBIT_PREP1;
        DEB_ARBIT(("3:Arbit state = ARBIT_PREP1 (rank 2 fallback)"));
        arbitRec.newstate = true;
        if (arbitRec.rankWait > 0) {
          jam();
          /*
           * Log both via infoEvent (cluster log / subscribers) and via
           * g_eventLogger->info (local data-node log).  The local log
           * line survives a mgmd outage and gives operators a full
           * trail of arbitrator transitions in ndbd.log.
           */
          infoEvent(
              "Arbitrator picked from rank 2 (node %u) after waiting %u ms "
              "for rank 1",
              (unsigned)arbitRec.node, arbitRec.rankWait);
          g_eventLogger->info(
              "Arbitrator picked from rank 2 (node %u) after waiting %u ms "
              "for rank 1",
              (unsigned)arbitRec.node, arbitRec.rankWait);
        }
        stateArbitPrep(signal);
        return;
      }

      /* If the president cannot find a suitable arbitrator then
       * it will report this once a minute. Success in finding
       * an arbitrator will be notified when the arbitrator
       * accepts and acks the offer.
       */

      if (arbitRec.getTimediff() > getArbitTimeout()) {
        jam();
        warningEvent(
            "Could not find an arbitrator, cluster is not partition-safe");
        arbitRec.setTimestamp();
      }
      return;
      break;
    }

    default:
      ndbabort();
  }
}

/**
 * Handle PREP states.  First round nulls any existing tickets.
 * Second round sends new ticket.  When all confirms have been
 * received invoke START state immediately.
 */
void Qmgr::stateArbitPrep(Signal *signal) {
  if (arbitRec.newstate) {
    jam();
    CRASH_INSERTION((Uint32)910 + arbitRec.state);

    arbitRec.sendCount = 0;                  // send all at once
    computeArbitNdbMask(arbitRec.recvMask);  // to send and recv
    arbitRec.recvMask.clear(getOwnNodeId());
    arbitRec.code = 0;
    arbitRec.newstate = false;
  }
  if (!arbitRec.sendCount) {
    jam();
    NodeRecPtr aPtr;
    aPtr.i = 0;
    const unsigned stop = NodeBitmask::NotFound;
    while ((aPtr.i = arbitRec.recvMask.find(aPtr.i + 1)) != stop) {
      jam();
      ptrAss(aPtr, nodeRec);
      ArbitSignalData *sd = (ArbitSignalData *)&signal->theData[0];
      sd->sender = getOwnNodeId();
      if (arbitRec.state == ARBIT_PREP1) {
        jam();
        sd->code = ArbitCode::PrepPart1;
      } else {
        jam();
        sd->code = ArbitCode::PrepPart2;
      }
      sd->node = arbitRec.node;
      sd->ticket = arbitRec.ticket;
      sd->mask.clear();
      sendSignal(aPtr.p->blockRef, GSN_ARBIT_PREPREQ, signal,
                 ArbitSignalData::SignalLength, JBB);
    }
    arbitRec.setTimestamp();  // send time
    arbitRec.sendCount = 1;
    return;
  }
  if (arbitRec.code != 0) {  // error
    jam();
    arbitRec.state = ARBIT_INIT;
    DEB_ARBIT(("Arbit state = ARBIT_INIT stateArbitPrep"));
    arbitRec.newstate = true;
    return;
  }
  if (arbitRec.recvMask.count() == 0) {  // recv all
    if (arbitRec.state == ARBIT_PREP1) {
      jam();
      DEB_ARBIT(("Arbit state = ARBIT_PREP2 stateArbitPrep"));
      arbitRec.state = ARBIT_PREP2;
      arbitRec.newstate = true;
    } else {
      jam();
      DEB_ARBIT(("Arbit state = ARBIT_START stateArbitPrep"));
      arbitRec.state = ARBIT_START;
      arbitRec.newstate = true;
      stateArbitStart(signal);
    }
    return;
  }
  if (arbitRec.getTimediff() > getArbitTimeout()) {
    jam();
    arbitRec.state = ARBIT_INIT;
    DEB_ARBIT(("Arbit state = ARBIT_INIT stateArbitPrep"));
    arbitRec.newstate = true;
    return;
  }
}

void Qmgr::execARBIT_PREPREQ(Signal *signal) {
  jamEntry();
  ArbitSignalData *sd = (ArbitSignalData *)&signal->theData[0];
  if (getOwnNodeId() == cpresident) {
    jam();
    return;  // wrong state
  }
  if (sd->sender != cpresident) {
    jam();
    return;  // wrong state
  }
  NodeRecPtr aPtr;
  aPtr.i = sd->sender;
  ptrAss(aPtr, nodeRec);
  switch (sd->code) {
    case ArbitCode::PrepPart1:  // zero them just to be sure
      jam();
      arbitRec.node = 0;
      arbitRec.ticket.clear();
      if (arbitRec.state == ARBIT_RUN &&
          arbitRec.method == ArbitRec::METHOD_DEFAULT) {
        /**
         * ARBIT_RUN says that we have an arbitrator and a ticket for it,
         * and now we have neither. We get them back with PrepPart2, but
         * PrepPart2 does not come if the president fails first, or if
         * the arbitrator that the president has selected fails first.
         *
         * The second case is what happens when an arbitrator exits. It
         * sends ARBIT_STOPREP to the president only. The president
         * selects a new arbitrator at once, and that can be the same
         * node again since it is still connected. Then the president
         * sees it fail and sends no PrepPart2. We see it fail too, but
         * it is no longer our arbitrator, so handleArbitApiFail() does
         * nothing.
         *
         * So leave ARBIT_RUN here, as handleArbitApiFail() does when we
         * lose the arbitrator. If we stayed in ARBIT_RUN and became
         * president, we would never look for an arbitrator, and with
         * half of the nodes left we would send ARBIT_CHOOSEREQ to
         * node 0.
         *
         * With external arbitration there is no arbitrator node, and
         * ARBIT_RUN with node 0 is the normal state.
         */
        jam();
        arbitRec.state = ARBIT_NULL;
        DEB_ARBIT(("Arbit state = ARBIT_NULL PrepPart1"));
      }
      break;
    case ArbitCode::PrepPart2:  // non-president enters RUN state
      jam();
      [[fallthrough]];
    case ArbitCode::PrepAtrun:
      jam();
      arbitRec.node = sd->node;
      arbitRec.ticket = sd->ticket;
      arbitRec.code = sd->code;
      reportArbitEvent(signal, NDB_LE_ArbitState);
      arbitRec.state = ARBIT_RUN;
      arbitRec.newstate = true;
      DEB_ARBIT(("Arbit state = ARBIT_RUN PrepAtRun"));

      // Non-president node logs.
      if (!c_connectedNodes.get(arbitRec.node)) {
        char buf[20];  // needs 16 + 1 for '\0'
        arbitRec.ticket.getText(buf, sizeof(buf));

        warningEvent(
            "President %u proposed disconnected node %u "
            "as arbitrator [ticket %s]",
            cpresident, arbitRec.node, buf);
        warningEvent("Cluster may be partially connected. Connected nodes: ");

        // Split the connected-node list, since warningEvents are
        // limited to ~24 words / 96 chars
        BaseString tmp(
            BaseString::getPrettyTextShort(c_connectedNodes).c_str());
        Vector<BaseString> split;
        tmp.split(split, "", 92);
        for (unsigned i = 0; i < split.size(); ++i) {
          warningEvent("%s", split[i].c_str());
        }
      }

      if (sd->code == ArbitCode::PrepAtrun) {
        jam();
        return;
      }
      break;
    default:
      jam();
      ndbabort();
  }
  sd->sender = getOwnNodeId();
  sd->code = 0;
  sendSignal(aPtr.p->blockRef, GSN_ARBIT_PREPCONF, signal,
             ArbitSignalData::SignalLength, JBB);
}

void Qmgr::execARBIT_PREPCONF(Signal *signal) {
  jamEntry();
  ArbitSignalData *sd = (ArbitSignalData *)&signal->theData[0];
  if (!arbitRec.match(sd)) {
    jam();
    return;  // stray signal
  }
  if (arbitRec.state != ARBIT_PREP1 && arbitRec.state != ARBIT_PREP2) {
    jam();
    return;  // wrong state
  }
  if (!arbitRec.recvMask.get(sd->sender)) {
    jam();
    return;  // wrong state
  }
  arbitRec.recvMask.clear(sd->sender);
  if (arbitRec.code == 0 && sd->code != 0) {
    jam();
    arbitRec.code = sd->code;
  }  // if
}

void Qmgr::execARBIT_PREPREF(Signal *signal) {
  jamEntry();
  ArbitSignalData *sd = (ArbitSignalData *)&signal->theData[0];
  if (sd->code == 0) {
    jam();
    sd->code = ArbitCode::ErrUnknown;
  }
  execARBIT_PREPCONF(signal);
}

/**
 * Handle START state.  On first call send start request to
 * the chosen arbitrator.  Then wait for a CONF.
 */
void Qmgr::stateArbitStart(Signal *signal) {
  if (arbitRec.newstate) {
    jam();
    CRASH_INSERTION((Uint32)910 + arbitRec.state);

    arbitRec.sendCount = 0;
    arbitRec.recvCount = 0;
    arbitRec.code = 0;
    arbitRec.newstate = false;
  }

  switch (arbitRec.method) {
    case ArbitRec::METHOD_EXTERNAL:
      jam();
      ndbrequire(arbitRec.node == 0);  // No arbitrator selected

      // Don't start arbitrator in API node => ARBIT_RUN
      arbitRec.state = ARBIT_RUN;
      DEB_ARBIT(("Arbit state = ARBIT_RUN stateArbitStart"));
      arbitRec.newstate = true;
      return;
      break;

    case ArbitRec::METHOD_DEFAULT:
      if (!arbitRec.sendCount) {
        jam();
        BlockReference blockRef = calcApiClusterMgrBlockRef(arbitRec.node);
        ArbitSignalData *sd = (ArbitSignalData *)&signal->theData[0];
        sd->sender = getOwnNodeId();
        sd->code = 0;
        sd->node = arbitRec.node;
        sd->ticket = arbitRec.ticket;
        sd->mask.clear();
        sendSignal(blockRef, GSN_ARBIT_STARTREQ, signal,
                   ArbitSignalData::SignalLength, JBB);
        arbitRec.sendCount = 1;
        arbitRec.setTimestamp();  // send time
        return;
      }
      if (arbitRec.recvCount) {
        jam();
        reportArbitEvent(signal, NDB_LE_ArbitState);
        if (arbitRec.code == ArbitCode::ApiStart) {
          jam();
          arbitRec.state = ARBIT_RUN;
          DEB_ARBIT(("Arbit state = ARBIT_RUN stateArbitStart:Default"));
          arbitRec.newstate = true;
          return;
        }
        arbitRec.state = ARBIT_INIT;
        DEB_ARBIT(("Arbit state = ARBIT_INIT stateArbitStart:Default"));
        arbitRec.newstate = true;
        return;
      }
      if (arbitRec.getTimediff() > getArbitTimeout()) {
        jam();
        arbitRec.code = ArbitCode::ErrTimeout;
        reportArbitEvent(signal, NDB_LE_ArbitState);
        arbitRec.state = ARBIT_INIT;
        DEB_ARBIT(("Arbit state = ARBIT_INIT stateArbitStart:Default timeout"));
        arbitRec.newstate = true;
        return;
      }
      break;

    default:
      ndbabort();
  }
}

void Qmgr::execARBIT_STARTCONF(Signal *signal) {
  jamEntry();
  ArbitSignalData *sd = (ArbitSignalData *)&signal->theData[0];
  if (!arbitRec.match(sd)) {
    jam();
    return;  // stray signal
  }
  if (arbitRec.state != ARBIT_START) {
    jam();
    return;  // wrong state
  }
  if (arbitRec.recvCount) {
    jam();
    return;  // wrong state
  }
  arbitRec.code = sd->code;
  arbitRec.recvCount = 1;
}

void Qmgr::execARBIT_STARTREF(Signal *signal) {
  jamEntry();
  ArbitSignalData *sd = (ArbitSignalData *)&signal->theData[0];
  if (sd->code == 0) {
    jam();
    sd->code = ArbitCode::ErrUnknown;
  }
  execARBIT_STARTCONF(signal);
}

/**
 * Handle RUN state.  Send ticket to any new nodes which have
 * appeared after PREP state.  We don't care about a CONF.
 */
void Qmgr::stateArbitRun(Signal *signal) {
  if (arbitRec.newstate) {
    jam();
    CRASH_INSERTION((Uint32)910 + arbitRec.state);

    arbitRec.code = 0;
    arbitRec.newstate = false;
  }
  NodeRecPtr aPtr;
  aPtr.i = 0;
  const unsigned stop = NodeBitmask::NotFound;
  while ((aPtr.i = arbitRec.newMask.find(aPtr.i + 1)) != stop) {
    jam();
    arbitRec.newMask.clear(aPtr.i);
    ptrAss(aPtr, nodeRec);
    ArbitSignalData *sd = (ArbitSignalData *)&signal->theData[0];
    sd->sender = getOwnNodeId();
    sd->code = ArbitCode::PrepAtrun;
    sd->node = arbitRec.node;
    sd->ticket = arbitRec.ticket;
    sd->mask.clear();
    sendSignal(aPtr.p->blockRef, GSN_ARBIT_PREPREQ, signal,
               ArbitSignalData::SignalLength, JBB);
  }
}

/**
 * Handle CHOOSE state.  Entered only from RUN state when
 * there is a possible network partitioning.  Send CHOOSE to
 * the arbitrator.  On win switch to INIT state because a new
 * ticket must be created.
 */
void Qmgr::stateArbitChoose(Signal *signal) {
  if (arbitRec.newstate) {
    jam();
    CRASH_INSERTION((Uint32)910 + arbitRec.state);

    arbitRec.sendCount = 0;
    arbitRec.recvCount = 0;
    arbitRec.code = 0;
    arbitRec.newstate = false;
  }

  switch (arbitRec.method) {
    case ArbitRec::METHOD_EXTERNAL: {
      if (!arbitRec.sendCount) {
        jam();
        ndbrequire(arbitRec.node == 0);  // No arbitrator selected
        // Don't send CHOOSE to anyone, just wait for timeout to expire
        arbitRec.sendCount = 1;
        arbitRec.setTimestamp();
        return;
      }

      if (arbitRec.getTimediff() > getArbitTimeout()) {
        jam();
        // Arbitration timeout has expired
        ndbrequire(arbitRec.node == 0);  // No arbitrator selected

        NdbNodeBitmask nodes;
        computeArbitNdbMask(nodes);
        arbitRec.code = ArbitCode::WinWaitExternal;
        reportArbitEvent(signal, NDB_LE_ArbitResult, nodes);

        sendCommitFailReq(signal);  // start commit of failed nodes
        arbitRec.state = ARBIT_INIT;
        DEB_ARBIT(("Arbit state = ARBIT_INIT stateArbitChoose"));
        arbitRec.newstate = true;
        return;
      }
      break;
    }

    case ArbitRec::METHOD_DEFAULT: {
      if (!arbitRec.sendCount) {
        jam();
        const BlockReference blockRef =
            calcApiClusterMgrBlockRef(arbitRec.node);
        ArbitSignalData *sd = (ArbitSignalData *)&signal->theData[0];
        sd->sender = getOwnNodeId();
        sd->code = 0;
        sd->node = arbitRec.node;
        sd->ticket = arbitRec.ticket;
        computeArbitNdbMask(sd->mask);
        if (ERROR_INSERTED(943)) {
          ndbout << "Not sending GSN_ARBIT_CHOOSEREQ, thereby causing"
                 << " arbitration to time out." << endl;
        } else {
          sendSignal(blockRef, GSN_ARBIT_CHOOSEREQ, signal,
                     ArbitSignalData::SignalLength, JBA);
        }
        arbitRec.sendCount = 1;
        arbitRec.setTimestamp();  // send time
        return;
      }

      if (arbitRec.recvCount) {
        jam();
        reportArbitEvent(signal, NDB_LE_ArbitResult);
        if (arbitRec.code == ArbitCode::WinChoose) {
          jam();
          sendCommitFailReq(signal);  // start commit of failed nodes
          arbitRec.state = ARBIT_INIT;
          DEB_ARBIT(("Arbit state = ARBIT_INIT stateArbitChoose:Default"));
          arbitRec.newstate = true;
          return;
        }
        arbitRec.state = ARBIT_CRASH;
        DEB_ARBIT(("Arbit state = ARBIT_CRASH stateArbitChoose:Default"));
        arbitRec.newstate = true;
        stateArbitCrash(signal);  // do it at once
        return;
      }

      if (arbitRec.getTimediff() > getArbitTimeout()) {
        jam();
        // Arbitration timeout has expired
        arbitRec.code = ArbitCode::ErrTimeout;
        reportArbitEvent(signal, NDB_LE_ArbitState);
        arbitRec.state = ARBIT_CRASH;
        DEB_ARBIT(("Arbit state = ARBIT_CRASH stateArbitChoose:Def timeout"));
        arbitRec.newstate = true;
        stateArbitCrash(signal);  // do it at once
        return;
      }
      break;
    }

    default:
      ndbabort();
  }
}

void Qmgr::execARBIT_CHOOSECONF(Signal *signal) {
  jamEntry();
  ArbitSignalData *sd = (ArbitSignalData *)&signal->theData[0];
  if (!arbitRec.match(sd)) {
    jam();
    return;  // stray signal
  }
  if (arbitRec.state != ARBIT_CHOOSE) {
    jam();
    return;  // wrong state
  }
  if (arbitRec.recvCount) {
    jam();
    return;  // wrong state
  }
  arbitRec.recvCount = 1;
  arbitRec.code = sd->code;
}

void Qmgr::execARBIT_CHOOSEREF(Signal *signal) {
  jamEntry();
  ArbitSignalData *sd = (ArbitSignalData *)&signal->theData[0];
  if (sd->code == 0) {
    jam();
    sd->code = ArbitCode::ErrUnknown;
  }
  execARBIT_CHOOSECONF(signal);
}

/**
 * Handle CRASH state.  We must crash immediately.
 * XXX tell other nodes in our party to crash too.
 */
void Qmgr::stateArbitCrash(Signal *signal) {
  jam();
  if (arbitRec.newstate) {
    jam();
    CRASH_INSERTION((Uint32)910 + arbitRec.state);
    arbitRec.setTimestamp();
    arbitRec.code = 0;
    arbitRec.newstate = false;
  }
#ifdef ndb_arbit_crash_wait_for_event_report_to_get_out
  if (!(arbitRec.getTimediff() > getArbitTimeout())) return;
#endif
  CRASH_INSERTION(932);
  CRASH_INSERTION(938);
  CRASH_INSERTION(943);
  CRASH_INSERTION(944);
  progError(__LINE__, NDBD_EXIT_ARBIT_SHUTDOWN,
            "Arbitrator decided to shutdown this node");
}

/**
 * Arbitrator may inform us that it will exit.  This lets us
 * start looking sooner for a new one.  Handle it like API node
 * failure.
 */
void Qmgr::execARBIT_STOPREP(Signal *signal) {
  jamEntry();
  ArbitSignalData *sd = (ArbitSignalData *)&signal->theData[0];
  if (!arbitRec.match(sd)) {
    jam();
    return;  // stray signal
  }
  arbitRec.code = ArbitCode::ApiExit;
  handleArbitApiFail(signal, arbitRec.node);
}

Uint32 Qmgr::count_previously_alive_nodes() {
  /**
   * This function is called as part of PREP_FAILCONF handling. This
   * means that we are preparing a node failure. This means that
   * NDBCNTR have not yet heard about the node failure and thus we
   * can still use the method is_node_started to see whether the
   * node was fully started before this failure.
   *
   * This method is called as part of arbitration check. A node is
   * only counted as previously alive if the node was fully started.
   *
   * In addition we check that the node is a data node and that the
   * QMGR node state is what we expect it to be if it was previously
   * alive.
   */
  Uint32 count = 0;
  NodeRecPtr aPtr;
  for (aPtr.i = 1; aPtr.i < MAX_NDB_NODES; aPtr.i++) {
    ptrAss(aPtr, nodeRec);
    if (getNodeInfo(aPtr.i).getType() == NodeInfo::DB &&
        c_ndbcntr->is_node_started(aPtr.i) &&
        (aPtr.p->phase == ZRUNNING || aPtr.p->phase == ZPREPARE_FAIL)) {
      jam();
      jamLine(Uint16(aPtr.i));
      count++;
    }
  }
  return count;
}

void Qmgr::computeArbitNdbMask(NodeBitmaskPOD &aMask) {
  NodeRecPtr aPtr;
  aMask.clear();
  for (aPtr.i = 1; aPtr.i < MAX_NDB_NODES; aPtr.i++) {
    jam();
    ptrAss(aPtr, nodeRec);
    if (getNodeInfo(aPtr.i).getType() == NodeInfo::DB &&
        aPtr.p->phase == ZRUNNING) {
      jam();
      aMask.set(aPtr.i);
    }
  }
}


void Qmgr::computeArbitNdbMask(NdbNodeBitmaskPOD &aMask) {
  NodeRecPtr aPtr;
  aMask.clear();
  for (aPtr.i = 1; aPtr.i < MAX_NDB_NODES; aPtr.i++) {
    jam();
    ptrAss(aPtr, nodeRec);
    if (getNodeInfo(aPtr.i).getType() == NodeInfo::DB &&
        aPtr.p->phase == ZRUNNING) {
      jam();
      aMask.set(aPtr.i);
    }
  }
}

void Qmgr::computeBeforeFailNdbMask(NdbNodeBitmaskPOD &aMask) {
  NodeRecPtr aPtr;
  aMask.clear();
  for (aPtr.i = 1; aPtr.i < MAX_NDB_NODES; aPtr.i++) {
    jam();
    ptrAss(aPtr, nodeRec);
    if (getNodeInfo(aPtr.i).getType() == NodeInfo::DB &&
        (aPtr.p->phase == ZRUNNING || aPtr.p->phase == ZPREPARE_FAIL)) {
      jam();
      aMask.set(aPtr.i);
    }
  }
}

/**
 * Report arbitration event.  We use arbitration signal format
 * where sender (word 0) is event type.
 */
void Qmgr::reportArbitEvent(Signal *signal, Ndb_logevent_type type,
                            const NdbNodeBitmask mask) {
  ArbitSignalData *sd = (ArbitSignalData *)&signal->theData[0];
  sd->sender = type;
  sd->code = arbitRec.code | (arbitRec.state << 16);
  sd->node = arbitRec.node;
  sd->ticket = arbitRec.ticket;
  sd->mask = mask;

  // Log to console/stdout
  LogLevel ll;
  ll.setLogLevel(LogLevel::llNodeRestart, 15);
  g_eventLogger->log(type, &signal->theData[0], ArbitSignalData::SignalLength,
                     0, &ll);

  sendSignal(CMVMI_REF, GSN_EVENT_REP, signal, ArbitSignalData::SignalLength,
             JBB);
}

// end of arbitration module

void Qmgr::execDUMP_STATE_ORD(Signal *signal) {
  if (signal->theData[0] == 1) {
    unsigned max_nodes = MAX_NDB_NODES;
    if (signal->getLength() == 2) {
      max_nodes = signal->theData[1];
      if (max_nodes == 0 || max_nodes >= MAX_NODES) {
        max_nodes = MAX_NODES;
      } else {
        max_nodes++;  // Include node id argument in loop
      }
    }
    infoEvent("creadyDistCom = %d, cpresident = %d\n", creadyDistCom,
              cpresident);
    infoEvent("cpresidentAlive = %d, cpresidentCand = %d (gci: %d)\n",
              cpresidentAlive, c_start.m_president_candidate,
              c_start.m_president_candidate_gci);
    infoEvent("ctoStatus = %d\n", ctoStatus);
    for (Uint32 i = 1; i < max_nodes; i++) {
      NodeRecPtr nodePtr;
      nodePtr.i = i;
      ptrCheckGuard(nodePtr, MAX_NODES, nodeRec);
      char buf[100];
      switch (nodePtr.p->phase) {
        case ZINIT:
          sprintf(buf, "Node %d: ZINIT(%d)", i, nodePtr.p->phase);
          break;
        case ZSTARTING:
          sprintf(buf, "Node %d: ZSTARTING(%d)", i, nodePtr.p->phase);
          break;
        case ZRUNNING:
          sprintf(buf, "Node %d: ZRUNNING(%d)", i, nodePtr.p->phase);
          break;
        case ZPREPARE_FAIL:
          sprintf(buf, "Node %d: ZPREPARE_FAIL(%d)", i, nodePtr.p->phase);
          break;
        case ZFAIL_CLOSING:
          sprintf(buf, "Node %d: ZFAIL_CLOSING(%d)", i, nodePtr.p->phase);
          break;
        case ZAPI_INACTIVE:
          sprintf(buf, "Node %d: ZAPI_INACTIVE(%d)", i, nodePtr.p->phase);
          break;
        case ZAPI_ACTIVE:
          sprintf(buf, "Node %d: ZAPI_ACTIVE(%d)", i, nodePtr.p->phase);
          break;
        case ZAPI_ACTIVATION_ONGOING:
          sprintf(buf, "Node %d: ZAPI_ACTIVATION_ONGOING(%d)", i,
                  nodePtr.p->phase);
          break;
        default:
          sprintf(buf, "Node %d: <UNKNOWN>(%d)", i, nodePtr.p->phase);
          break;
      }
      infoEvent("%s", buf);
    }
  }

#ifdef ERROR_INSERT
  if (signal->theData[0] == 935 && signal->getLength() == 2) {
    SET_ERROR_INSERT_VALUE(935);
    c_error_insert_extra = signal->theData[1];
  }

  if (signal->theData[0] == DumpStateOrd::QmgrSetNodeInactive &&
      signal->getLength() >= 2) {
    const Uint32 nodeId = signal->theData[1];
    const bool qmgr_only = signal->getLength() >= 3 && signal->theData[2] == 1;
    if (nodeId > 0 && nodeId < MAX_NODES &&
        getNodeInfo(nodeId).getType() == NodeInfo::DB) {
      g_eventLogger->info("QMGR: DUMP 936 marking node %u inactive%s", nodeId,
                          qmgr_only ? " in QMGR only" : "");
      g_not_active_nodes.set(nodeId);
      if (!qmgr_only) {
        globalTransporterRegistry.set_active_node(nodeId, 0, true);
      }
    }
  }

  if (signal->theData[0] == DumpStateOrd::QmgrSetDynamicId &&
      signal->getLength() == 3) {
    const NodeId nodeId = signal->theData[1];
    const Uint32 dynamicId = signal->theData[2];
    if (nodeId > 0 && nodeId < MAX_NDB_NODES &&
        dynamicId > 0 && dynamicId <= 0xFFFF) {
      NodeRecPtr nodePtr;
      nodePtr.i = nodeId;
      ptrCheckGuard(nodePtr, MAX_NDB_NODES, nodeRec);
      if (nodePtr.p->phase == ZRUNNING) {
        const UintR oldDynamicId = nodePtr.p->ndynamicId;
        nodePtr.p->ndynamicId =
            (oldDynamicId & ~(UintR)0xFFFF) | dynamicId;
        g_eventLogger->info(
            "QMGR: DUMP 937 changed node %u dynamic ID from %u to %u",
            nodeId, (Uint32)(oldDynamicId & 0xFFFF), dynamicId);
      }
    }
  }
#endif

  if (signal->theData[0] == 900 && signal->getLength() == 2) {
    g_eventLogger->info("disconnecting %u", signal->theData[1]);
    api_failed(signal, signal->theData[1], AFC_Notification,
               signal->getSendersBlockRef());
  }

  if (signal->theData[0] == 908) {
    int tag = signal->getLength() < 2 ? -1 : signal->theData[1];
    char buf[8192];
    // for easy grepping in *out.log ...
    strcpy(buf, "HB:");
    if (tag >= 0) sprintf(buf + strlen(buf), "%d:", tag);
    sprintf(buf + strlen(buf), " pres:%u", cpresident);
    sprintf(buf + strlen(buf), " own:%u", getOwnNodeId());
    NodeRecPtr myNodePtr;
    myNodePtr.i = getOwnNodeId();
    ptrCheckGuard(myNodePtr, MAX_NDB_NODES, nodeRec);
    sprintf(buf + strlen(buf), " dyn:%u-%u", myNodePtr.p->ndynamicId & 0xFFFF,
            myNodePtr.p->ndynamicId >> 16);
    sprintf(buf + strlen(buf), " mxdyn:%u", c_maxDynamicId);
    sprintf(buf + strlen(buf), " hb:%u->%u->%u", cneighbourl, getOwnNodeId(),
            cneighbourh);
    sprintf(buf + strlen(buf), " node:dyn-hi,cfg:");
    NodeRecPtr nodePtr;
    for (nodePtr.i = 1; nodePtr.i < MAX_NDB_NODES; nodePtr.i++) {
      ptrAss(nodePtr, nodeRec);
      Uint32 type = getNodeInfo(nodePtr.i).m_type;
      if (type == NodeInfo::DB) {
        sprintf(buf + strlen(buf), " %u:%u-%u,%u", nodePtr.i,
                nodePtr.p->ndynamicId & 0xFFFF, nodePtr.p->ndynamicId >> 16,
                nodePtr.p->hbOrder);
      }
    }
    ndbout << buf << endl;
  }

#ifdef ERROR_INSERT
  Uint32 dumpCode = signal->theData[0];
  if ((dumpCode == 9992) || (dumpCode == 9993)) {
    if (signal->getLength() == 2) {
      Uint32 nodeId = signal->theData[1];
      Uint32 &newNodeId = signal->theData[1];
      Uint32 length = 2;
      //assert(257 > MAX_NODES);
      if (nodeId > MAX_NODES) {
        const char *type = "None";
        switch (nodeId) {
          case 257: {
            /* Left (lower) neighbour */
            newNodeId = cneighbourl;
            type = "Left neighbour";
            break;
          }
          case 258: {
            /* Right (higher) neighbour */
            newNodeId = cneighbourh;
            type = "Right neighbour";
            break;
          }
          case 259: {
            /* President */
            newNodeId = cpresident;
            type = "President";
            break;
          }
        }
        g_eventLogger->info(
            "QMGR : Mapping request on node id %u to node id %u (%s)", nodeId,
            newNodeId, type);
        if (newNodeId != nodeId) {
          sendSignal(CMVMI_REF, GSN_DUMP_STATE_ORD, signal, length, JBB);
        }
      }
    }
  }

  if (dumpCode == 9994) {
    g_eventLogger->info("setCCDelay(%u)", signal->theData[1]);
    setCCDelay(signal->theData[1]);
    m_connectivity_check.m_enabled = true;
  }
#endif

  if (signal->theData[0] == 939 && signal->getLength() == 2) {
    jam();
    Uint32 nodeId = signal->theData[1];
    g_eventLogger->info("Force close communication to %u", nodeId);
    SET_ERROR_INSERT_VALUE2(939, nodeId);
    CloseComReqConf *closeCom =
        CAST_PTR(CloseComReqConf, signal->getDataPtrSend());

    closeCom->xxxBlockRef = reference();
    closeCom->requestType = CloseComReqConf::RT_NO_REPLY;
    closeCom->failNo = 0;
    closeCom->noOfNodes = 1;
    closeCom->failedNodeId = nodeId;
    closeCom->m_dbHbSender = cneighbourl;
    sendSignal(TRPMAN_REF, GSN_CLOSE_COMREQ, signal,
               CloseComReqConf::SignalLengthDB, JBB);
  }
  if (signal->theData[0] == 909) {
    jam();
    if (signal->getLength() == 2) {
      jam();
      g_eventLogger->info("QMGR : Setting c_apiFailureTimeoutSecs to %u",
                          signal->theData[1]);
      c_apiFailureTimeoutSecs = signal->theData[1];
    }
  }
#ifdef ERROR_INSERT
  /**
   * Data node security test injector (debug builds only): synthesize a
   * MALICIOUS_SIGNAL_REPORT against a node, exercising the QMGR-side path
   * (counter increment, SECURITY_EVENT log emission, and Tier A disconnect)
   * from `ndb_mgm`. Used by mysql-test/suite/ndb/ndb_security* — obviates
   * writing a custom NDB-API client just to craft malformed signals.
   *
   *   DUMP 9100 <offendingNodeId> <violationType>
   *
   * The tier is derived from the violation type via g_violation_info[].
   * Returns immediately after invoking the handler to avoid further dump-code
   * checks running against the clobbered signal buffer.
   */
  if (signal->theData[0] == 9100 && signal->getLength() == 3) {
    jam();
    const Uint32 offendingNodeId = signal->theData[1];
    const Uint32 vtype = signal->theData[2];
    g_eventLogger->info(
        "Security test injection: nodeId=%u violation_type=%u",
        offendingNodeId, vtype);
    MaliciousSignalReport *rep =
        CAST_PTR(MaliciousSignalReport, signal->getDataPtrSend());
    rep->offendingNodeId = offendingNodeId;
    rep->violationType = vtype;
    execMALICIOUS_SIGNAL_REPORT(signal);
    return;
  }
#endif
}  // Qmgr::execDUMP_STATE_ORD()

void Qmgr::execAPI_BROADCAST_REP(Signal *signal) {
  jamEntry();
  ApiBroadcastRep api = *(const ApiBroadcastRep *)signal->getDataPtr();

  SectionHandle handle(this, signal);
  Uint32 len = signal->getLength() - ApiBroadcastRep::SignalLength;
  memmove(signal->theData, signal->theData + ApiBroadcastRep::SignalLength,
          4 * len);

  NodeBitmask mask;
  NodeRecPtr nodePtr;
  for (nodePtr.i = 1; nodePtr.i < MAX_NODES; nodePtr.i++) {
    jam();
    ptrAss(nodePtr, nodeRec);
    if (nodePtr.p->phase == ZAPI_ACTIVE &&
        getNodeInfo(nodePtr.i).m_version >= api.minVersion) {
      jam();
      mask.set(nodePtr.i);
    }
  }

  if (mask.isclear()) {
    jam();
    releaseSections(handle);
    return;
  }

  NodeReceiverGroup rg(API_CLUSTERMGR, mask);
  sendSignal(rg, api.gsn, signal, len, JBB, &handle);
}

void Qmgr::execTRP_KEEP_ALIVE(Signal *signal) {
  /*
   * This signal is sent via explicit transporter and signal may come in other
   * order than other signals from same sender.
   * That is ok since this signal is only there to generate traffic such that
   * connection is not taken as idle connection and disconnected if one run in
   * an environment there connection traffics are monitored and disconnected
   * if idle for too long.
   */
  jamEntry();
}

void Qmgr::execNODE_FAILREP(Signal *signal) {
  jamEntry();
  NodeFailRep *nodeFail = (NodeFailRep *)signal->getDataPtr();
  if (signal->getNoOfSections() >= 1) {
    ndbrequire(ndbd_send_node_bitmask_in_section(
        getNodeInfo(refToNode(signal->getSendersBlockRef())).m_version));
    SegmentedSectionPtr ptr;
    SectionHandle handle(this, signal);
    ndbrequire(handle.getSection(ptr, 0));
    memset(nodeFail->theNodes, 0, sizeof(nodeFail->theNodes));
    copy(nodeFail->theNodes, ptr);
    releaseSections(handle);
  } else {
    memset(nodeFail->theNodes + NdbNodeBitmask48::Size, 0, _NDB_NBM_DIFF_BYTES);
  }

  NdbNodeBitmask allFailed;
  allFailed.assign(NdbNodeBitmask::Size, nodeFail->theNodes);

  // make sure any distributed signals get acknowledged
  // destructive of the signal
  NdbNodeBitmask failedNodes;
  failedNodes.assign(NdbNodeBitmask::Size, nodeFail->theNodes);
  c_counterMgr.execNODE_FAILREP(signal, failedNodes);
  Uint32 nodeId = 0;
  while (!allFailed.isclear()) {
    nodeId = allFailed.find(nodeId + 1);
    // ndbrequire(nodeId != Bitmask::NotFound);
    allFailed.clear(nodeId);
    NodeRecPtr nodePtr;
    nodePtr.i = nodeId;
    ptrCheckGuard(nodePtr, MAX_NDB_NODES, nodeRec);
    nodePtr.p->m_is_multi_trp_setup = false;
    nodePtr.p->m_is_ready_to_switch_trp = false;
    nodePtr.p->m_is_freeze_thread_completed = false;
    nodePtr.p->m_is_activate_trp_ready_for_me = false;
    nodePtr.p->m_is_activate_trp_ready_for_other = false;
    nodePtr.p->m_is_preparing_switch_trp = false;
    nodePtr.p->m_is_using_multi_trp = false;
    nodePtr.p->m_set_up_multi_trp_started = false;
    nodePtr.p->m_multi_trp_blockref = 0;
    nodePtr.p->m_used_num_multi_trps = 0;
    nodePtr.p->m_check_multi_trp_connect_loop_count = 0;
    nodePtr.p->m_num_activated_trps = 0;
    nodePtr.p->m_count_multi_trp_ref = 0;
    if (nodePtr.p->m_is_in_same_nodegroup)
    {
      jam();
      check_no_multi_trp(signal, nodePtr.i);
      globalTransporterRegistry.lockMultiTransporters();
      Multi_Transporter *multi_trp =
          globalTransporterRegistry.get_node_multi_transporter(nodePtr.i);
      if (multi_trp != nullptr &&
          globalTransporterRegistry.get_num_active_transporters(multi_trp) >
              1) {
        /**
         * The timing of the NODE_FAILREP signal is such that the transporter
         * haven't had time to switch the active transporters yet, we know
         * this will happen, so we switch now to use the base transporter for
         * the neighbour node. The node is currently down, so will have to
         * be setup before it can be used again.
         *
         * We will restore the active transporters to be the multi
         * transporters to enable the transporters to be handled by the
         * disconnect code. This is why it is required to lock the
         * multi transporter mutex while performing this action.
         */
        DEB_MULTI_TRP(("switch_active_trp for node %u's transporter",
                       nodePtr.i));
        globalTransporterRegistry.switch_active_trp(multi_trp);
      }

      DEB_MULTI_TRP(("Change neighbour node setup for node %u", nodePtr.i));
      startChangeNeighbourNode();
      setNeighbourNode(nodePtr.i);
      endChangeNeighbourNode();
      globalTransporterRegistry.unlockMultiTransporters();
    }
  }
}

static const char *getAllocFailureExplanation(Uint32 errorCode) {
  switch (errorCode) {
    case AllocNodeIdRef::NoError:
      return "No Error";
    case AllocNodeIdRef::Undefined:
      return "Undefined error.  Retry";
    case AllocNodeIdRef::NF_FakeErrorREF:
      return "Node Failure. Retry";
    case AllocNodeIdRef::Busy:
      return "System busy with another nodeid allocation. Retry";
    case AllocNodeIdRef::NotMaster:
      return "Request to incorrect node. Retry";
    case AllocNodeIdRef::NodeReserved:
      return "Node id already reserved";
    case AllocNodeIdRef::NodeConnected:
      return "Node id already in use";
    case AllocNodeIdRef::NodeFailureHandlingNotCompleted:
      return "Node id not yet ready for use.  Retry";
    case AllocNodeIdRef::NodeTypeMismatch:
      return "Node id of wrong type";
    case AllocNodeIdRef::NotReady:
      return "Data node not ready for nodeid allocation yet. Retry";
    default:
      return "Unknown error code";
  }
}

void Qmgr::execALLOC_NODEID_REQ(Signal *signal) {
  jamEntry();
  AllocNodeIdReq req = *(AllocNodeIdReq *)signal->getDataPtr();
  Uint32 error = 0;

  NodeRecPtr nodePtr;
  nodePtr.i = req.nodeId;
  if ((nodePtr.i >= MAX_NODES) ||
      ((req.nodeType == NodeInfo::DB) && (nodePtr.i >= MAX_NDB_NODES))) {
    /* Ignore messages about nodes not even within range */
    jam();
    return;
  }
  ptrAss(nodePtr, nodeRec);

  if (refToBlock(req.senderRef) != QMGR)  // request from management server
  {
    /* master */
    Dbdih *dih = (Dbdih *)globalData.getBlock(DBDIH, instance());
    bool is_dih_master = dih->is_master();
    if (getOwnNodeId() != cpresident || !is_dih_master) {
      jam();
      /**
       * Either we are not president which leads to that we are not master
       * in DIH, or we are president but hasn't yet seen our election to
       * master in DIH. Either way we respond with NotMaster, if we are
       * president and not master the response will lead to a retry which
       * is likely to be successful.
       */
      if (getOwnNodeId() == cpresident) {
        jam();
        g_eventLogger->debug("President, but not master at ALLOC_NODEID_REQ");
      }
      error = AllocNodeIdRef::NotMaster;
    } else if (!opAllocNodeIdReq.m_tracker.done()) {
      jam();
      error = AllocNodeIdRef::Busy;
    } else if (c_connectedNodes.get(req.nodeId)) {
      jam();
      error = AllocNodeIdRef::NodeConnected;
    } else if (nodePtr.p->m_secret != 0) {
      jam();
      error = AllocNodeIdRef::NodeReserved;
    } else if (req.nodeType != getNodeInfo(req.nodeId).m_type) {
      jam();
      error = AllocNodeIdRef::NodeTypeMismatch;
    } else if (req.nodeType == NodeInfo::API && c_allow_api_connect == 0) {
      jam();
      error = AllocNodeIdRef::NotReady;
    }

    if (error) {
      jam();
      g_eventLogger->debug(
          "Alloc node id request for node %u rejected due to %s (%u)",
          nodePtr.i, getAllocFailureExplanation(error), error);
      AllocNodeIdRef *ref = (AllocNodeIdRef *)signal->getDataPtrSend();
      ref->senderRef = reference();
      ref->errorCode = error;
      ref->masterRef = numberToRef(QMGR, cpresident);
      ref->senderData = req.senderData;
      ref->nodeId = req.nodeId;
      sendSignal(req.senderRef, GSN_ALLOC_NODEID_REF, signal,
                 AllocNodeIdRef::SignalLength, JBB);
      return;
    }

    if (ERROR_INSERTED(934) && req.nodeId != getOwnNodeId()) {
      CRASH_INSERTION(934);
    }

    /**
     * generate secret
     */
    const NDB_TICKS now = NdbTick_getCurrentTicks();
    const Uint32 secret_hi = Uint32(now.getUint64() >> 24);
    const Uint32 secret_lo = Uint32(now.getUint64() << 8) + getOwnNodeId();
    req.secret_hi = secret_hi;
    req.secret_lo = secret_lo;

    if (req.timeout > 60000) req.timeout = 60000;

    nodePtr.p->m_secret = (Uint64(secret_hi) << 32) + secret_lo;
    nodePtr.p->m_alloc_timeout = NdbTick_AddMilliseconds(now, req.timeout);

    opAllocNodeIdReq.m_req = req;
    opAllocNodeIdReq.m_error = 0;
    opAllocNodeIdReq.m_connectCount =
        getNodeInfo(refToNode(req.senderRef)).m_connectCount;

    jam();
    AllocNodeIdReq *req2 = (AllocNodeIdReq *)signal->getDataPtrSend();
    *req2 = req;
    req2->senderRef = reference();
    NodeReceiverGroup rg(QMGR, c_clusterNodes);
    RequestTracker &p = opAllocNodeIdReq.m_tracker;
    p.init<AllocNodeIdRef>(c_counterMgr, rg, GSN_ALLOC_NODEID_REF, 0);

    sendSignal(rg, GSN_ALLOC_NODEID_REQ, signal,
               AllocNodeIdReq::SignalLengthQMGR, JBB);
    return;
  }

  /* participant */
  if (c_connectedNodes.get(req.nodeId)) {
    jam();
    error = AllocNodeIdRef::NodeConnected;
  } else if (req.nodeType != getNodeInfo(req.nodeId).m_type) {
    jam();
    error = AllocNodeIdRef::NodeTypeMismatch;
  } else if ((nodePtr.p->failState != NORMAL) ||
             ((req.nodeType == NodeInfo::DB) &&
              (cfailedNodes.get(nodePtr.i)))) {
    /**
     * Either the node has committed its node failure in QMGR but not yet
     * completed the node internal node failure handling. Or the node
     * failure commit process is still ongoing in QMGR. We should not
     * allocate a node id in either case.
     */
    jam();
    error = AllocNodeIdRef::NodeFailureHandlingNotCompleted;
  } else if (req.nodeType == NodeInfo::API &&
             nodePtr.p->phase != ZAPI_INACTIVE) {
    jam();
    if (cpresident != getOwnNodeId() && c_allow_api_connect == 0) {
      /**
       * Don't block during NR
       */
      jam();
    } else {
      jam();
      if (nodePtr.p->phase == ZFAIL_CLOSING) {
        /* Occurs during node startup */
        error = AllocNodeIdRef::NodeFailureHandlingNotCompleted;
      } else {
        error = AllocNodeIdRef::NodeReserved;
      }
    }
  }
#if 0
  /**
   * For now only make "time/secret" based reservation on master
   *   as we otherwise also need to clear it on failure + handle
   *   master failure
   */
  else if (nodePtr.p->m_secret != 0)
  {
    jam();
    error = AllocNodeIdRef::NodeReserved;
  }
#endif

  if (error) {
    jam();
    g_eventLogger->info(
        "Alloc node id request for node %u rejected due to %s (%u)", req.nodeId,
        getAllocFailureExplanation(error), error);
    AllocNodeIdRef *ref = (AllocNodeIdRef *)signal->getDataPtrSend();
    ref->senderRef = reference();
    ref->errorCode = error;
    ref->senderData = req.senderData;
    ref->nodeId = req.nodeId;
    ref->masterRef = numberToRef(QMGR, cpresident);
    sendSignal(req.senderRef, GSN_ALLOC_NODEID_REF, signal,
               AllocNodeIdRef::SignalLength, JBB);
    return;
  }

  AllocNodeIdConf *conf = (AllocNodeIdConf *)signal->getDataPtrSend();
  conf->senderRef = reference();
  conf->secret_hi = req.secret_hi;
  conf->secret_lo = req.secret_lo;
  sendSignal(req.senderRef, GSN_ALLOC_NODEID_CONF, signal,
             AllocNodeIdConf::SignalLength, JBB);
}

void Qmgr::execALLOC_NODEID_CONF(Signal *signal) {
  /* master */

  jamEntry();
  const AllocNodeIdConf *conf = (AllocNodeIdConf *)signal->getDataPtr();
  opAllocNodeIdReq.m_tracker.reportConf(c_counterMgr,
                                        refToNode(conf->senderRef));

  if (signal->getLength() >= AllocNodeIdConf::SignalLength) {
    jam();
    if (opAllocNodeIdReq.m_req.secret_hi != conf->secret_hi ||
        opAllocNodeIdReq.m_req.secret_lo != conf->secret_lo) {
      jam();
      if (opAllocNodeIdReq.m_error == 0) {
        jam();
        opAllocNodeIdReq.m_error = AllocNodeIdRef::Undefined;
      }
    }
  }

  completeAllocNodeIdReq(signal);
}

void Qmgr::execALLOC_NODEID_REF(Signal *signal) {
  /* master */

  jamEntry();
  const AllocNodeIdRef *ref = (AllocNodeIdRef *)signal->getDataPtr();

  if (ref->errorCode == AllocNodeIdRef::NF_FakeErrorREF) {
    jam();
    if (ref->nodeId == refToNode(ref->senderRef)) {
      /**
       * The node id we are trying to allocate has responded with a REF,
       * this was sent in response to a node failure, so we are most
       * likely not ready to allocate this node id yet. Report node
       * failure handling not ready yet.
       */
      jam();
      opAllocNodeIdReq.m_tracker.reportRef(c_counterMgr,
                                           refToNode(ref->senderRef));
      if (opAllocNodeIdReq.m_error == 0) {
        jam();
        opAllocNodeIdReq.m_error =
            AllocNodeIdRef::NodeFailureHandlingNotCompleted;
      }
    } else {
      jam();
      opAllocNodeIdReq.m_tracker.ignoreRef(c_counterMgr,
                                           refToNode(ref->senderRef));
    }
  } else {
    jam();
    opAllocNodeIdReq.m_tracker.reportRef(c_counterMgr,
                                         refToNode(ref->senderRef));
    if (opAllocNodeIdReq.m_error == 0) {
      jam();
      opAllocNodeIdReq.m_error = ref->errorCode;
    }
  }
  completeAllocNodeIdReq(signal);
}

void Qmgr::completeAllocNodeIdReq(Signal *signal) {
  /* master */

  if (!opAllocNodeIdReq.m_tracker.done()) {
    jam();
    return;
  }

  if (opAllocNodeIdReq.m_connectCount !=
      getNodeInfo(refToNode(opAllocNodeIdReq.m_req.senderRef)).m_connectCount) {
    // management server not same version as the original requester
    jam();
    return;
  }

  if (opAllocNodeIdReq.m_tracker.hasRef()) {
    jam();

    {
      /**
       * Clear reservation
       */
      NodeRecPtr nodePtr;
      nodePtr.i = opAllocNodeIdReq.m_req.nodeId;
      ptrAss(nodePtr, nodeRec);
      nodePtr.p->m_secret = 0;
    }
    g_eventLogger->info(
        "Alloc node id request for node %u rejected due to %s (%u)",
        opAllocNodeIdReq.m_req.nodeId,
        getAllocFailureExplanation(opAllocNodeIdReq.m_error),
        opAllocNodeIdReq.m_error);

    AllocNodeIdRef *ref = (AllocNodeIdRef *)signal->getDataPtrSend();
    ref->senderRef = reference();
    ref->senderData = opAllocNodeIdReq.m_req.senderData;
    ref->nodeId = opAllocNodeIdReq.m_req.nodeId;
    ref->errorCode = opAllocNodeIdReq.m_error;
    ref->masterRef = numberToRef(QMGR, cpresident);
    ndbassert(AllocNodeIdRef::SignalLength == 5);
    sendSignal(opAllocNodeIdReq.m_req.senderRef, GSN_ALLOC_NODEID_REF, signal,
               AllocNodeIdRef::SignalLength, JBB);
    return;
  }

  jam();

  g_eventLogger->info("Alloc node id for node %u succeeded",
                      opAllocNodeIdReq.m_req.nodeId);
  AllocNodeIdConf *conf = (AllocNodeIdConf *)signal->getDataPtrSend();
  conf->senderRef = reference();
  conf->senderData = opAllocNodeIdReq.m_req.senderData;
  conf->nodeId = opAllocNodeIdReq.m_req.nodeId;
  conf->secret_lo = opAllocNodeIdReq.m_req.secret_lo;
  conf->secret_hi = opAllocNodeIdReq.m_req.secret_hi;
  sendSignal(opAllocNodeIdReq.m_req.senderRef, GSN_ALLOC_NODEID_CONF, signal,
             AllocNodeIdConf::SignalLength, JBB);

  /**
   * We are the master and master DIH wants to keep track of node restart
   * state to be able to control LCP start and stop and also to be able
   * to easily report this state to the user when he asks for it.
   */
  AllocNodeIdRep *rep = (AllocNodeIdRep *)signal->getDataPtrSend();
  rep->nodeId = opAllocNodeIdReq.m_req.nodeId;
  EXECUTE_DIRECT(DBDIH, GSN_ALLOC_NODEID_REP, signal,
                 AllocNodeIdRep::SignalLength);
}

void Qmgr::execSTOP_REQ(Signal *signal) {
  jamEntry();

  const StopReq *req = (const StopReq *)signal->getDataPtr();
  c_stopReq.senderRef = req->senderRef;
  c_stopReq.senderData = req->senderData;
  c_stopReq.requestInfo = req->requestInfo;
  c_stopReq.nodes.clear();
  if (signal->getNoOfSections() >= 1) {
    jam();
    SectionHandle handle(this, signal);
    SegmentedSectionPtr ptr;
    ndbrequire(handle.getSection(ptr, 0));
    ndbrequire(ptr.sz <= NdbNodeBitmask::Size);
    copy(c_stopReq.nodes.rep.data, ptr);
    releaseSections(handle);
  } else {
    jam();
    c_stopReq.nodes.assign(NdbNodeBitmask48::Size, req->nodes);
  }

  if (c_stopReq.senderRef) {
    jam();
    ndbrequire(c_stopReq.nodes.get(getOwnNodeId()));

    StopConf *conf = (StopConf *)signal->getDataPtrSend();
    conf->senderData = c_stopReq.senderData;
    conf->nodeState = getOwnNodeId();
    sendSignal(c_stopReq.senderRef, GSN_STOP_CONF, signal,
               StopConf::SignalLength, JBA);
  }
}

bool Qmgr::check_multi_node_shutdown(Signal *signal) {
  if (c_stopReq.senderRef && c_stopReq.nodes.get(getOwnNodeId())) {
    jam();
    if (StopReq::getPerformRestart(c_stopReq.requestInfo)) {
      jam();
      StartOrd *startOrd = (StartOrd *)&signal->theData[0];
      startOrd->restartInfo = c_stopReq.requestInfo;
      sendSignal(CMVMI_REF, GSN_START_ORD, signal, 2, JBA);
    } else {
      sendSignal(CMVMI_REF, GSN_STOP_ORD, signal, 1, JBA);
    }
    return true;
  }
  return false;
}

int Qmgr::check_hb_order_config() {
  m_hb_order_config_used = false;
  Uint32 count = 0;
  Uint32 count_zero = 0;
  NodeRecPtr nodePtr;
  for (nodePtr.i = 1; nodePtr.i < MAX_NDB_NODES; nodePtr.i++) {
    ptrAss(nodePtr, nodeRec);
    const NodeInfo &nodeInfo = getNodeInfo(nodePtr.i);
    if (nodeInfo.m_type == NodeInfo::DB) {
      count++;
      if (nodePtr.p->hbOrder == 0) count_zero++;
    }
  }
  ndbrequire(count != 0);  // must have node info
  if (count_zero == count) {
    jam();
    return 0;  // no hbOrder defined
  }
  if (count_zero != 0) {
    jam();
    return -1;  // error: not all zero or all nonzero
  }
  for (nodePtr.i = 1; nodePtr.i < MAX_NDB_NODES; nodePtr.i++) {
    ptrAss(nodePtr, nodeRec);
    const NodeInfo &nodeInfo = getNodeInfo(nodePtr.i);
    if (nodeInfo.m_type == NodeInfo::DB) {
      NodeRecPtr nodePtr2;
      for (nodePtr2.i = nodePtr.i + 1; nodePtr2.i < MAX_NDB_NODES;
           nodePtr2.i++) {
        ptrAss(nodePtr2, nodeRec);
        const NodeInfo &nodeInfo2 = getNodeInfo(nodePtr2.i);
        if (nodeInfo2.m_type == NodeInfo::DB) {
          if (nodePtr.i != nodePtr2.i &&
              nodePtr.p->hbOrder == nodePtr2.p->hbOrder) {
            jam();
            return -2;  // error: duplicate nonzero value
          }
        }
      }
    }
  }
  m_hb_order_config_used = true;
  return 0;
}

static const Uint32 CC_SuspectTicks = 1;
static const Uint32 CC_FailedTicks = 2;

void Qmgr::startConnectivityCheck(Signal *signal, Uint32 reason,
                                  Uint32 causingNode) {
  jam();
  ndbrequire(m_connectivity_check.getEnabled());

  if (m_connectivity_check.m_active) {
    jam();
    /* Connectivity check underway already
     * do nothing
     */
    return;
  }

  m_connectivity_check.m_nodesPinged.clear();

  /* Send NODE_PINGREQ signal to all other running nodes, and
   * initialise connectivity check bitmasks.
   * Note that nodes may already be considered suspect due to
   * a previous connectivity check round.
   */
  Uint32 ownId = getOwnNodeId();
  NodePingReq *pingReq = CAST_PTR(NodePingReq, &signal->theData[0]);
  pingReq->senderData = ++m_connectivity_check.m_currentRound;
  pingReq->senderRef = reference();

  for (Uint32 i = 1; i < MAX_NDB_NODES; i++) {
    if (i != ownId) {
      NodeRec &node = nodeRec[i];
      if (node.phase == ZRUNNING) {
        /* If connection was considered ok, treat as unknown,
         * If it was considered slow, continue to treat
         *   as slow
         */
        sendSignal(node.blockRef, GSN_NODE_PING_REQ, signal,
                   NodePingReq::SignalLength, JBA);

        m_connectivity_check.m_nodesPinged.set(i);
      }
    }
  }

  /* Initialise result bitmasks */
  m_connectivity_check.m_nodesWaiting.assign(
      m_connectivity_check.m_nodesPinged);
  m_connectivity_check.m_nodesFailedDuring.clear();

  /* Ensure only live nodes are considered suspect */
  m_connectivity_check.m_nodesSuspect.bitAND(
      m_connectivity_check.m_nodesPinged);

  const char *reasonText = "Unknown";
  bool firstTime = true;

  switch (reason) {
    case FailRep::ZHEARTBEAT_FAILURE:
      reasonText = "Heartbeat failure";
      break;
    case FailRep::ZCONNECT_CHECK_FAILURE:
      reasonText = "Connectivity check request";
      break;
    default:
      firstTime = false;
      ndbrequire(m_connectivity_check.m_nodesSuspect.count() > 0);
      break;
  }

  if (!m_connectivity_check.m_nodesPinged.isclear()) {
    jam();
    {
      char buff[NdbNodeBitmask::TextLength + 1];
      m_connectivity_check.m_nodesPinged.getText(buff);
      if (firstTime) {
        g_eventLogger->info(
            "QMGR : Starting connectivity check of %u other nodes (%s) due to "
            "%s from node %u.",
            m_connectivity_check.m_nodesPinged.count(), buff, reasonText,
            causingNode);
      } else {
        char buff2[NdbNodeBitmask::TextLength + 1];
        m_connectivity_check.m_nodesSuspect.getText(buff2);
        g_eventLogger->info(
            "QMGR : Restarting connectivity check of %u other nodes (%s) due "
            "to %u syspect nodes (%s)",
            m_connectivity_check.m_nodesPinged.count(), buff,
            m_connectivity_check.m_nodesSuspect.count(), buff2);
      }
    }

    /* Generate cluster log event */
    Uint32 bitmaskSz = NdbNodeBitmask::Size;
    signal->theData[0] = NDB_LE_ConnectCheckStarted;
    signal->theData[1] = m_connectivity_check.m_nodesPinged.count();
    signal->theData[2] = reason;
    signal->theData[3] = causingNode;
    signal->theData[4] = bitmaskSz;
    Uint32 *sigPtr = &signal->theData[5];
    m_connectivity_check.m_nodesPinged.copyto(bitmaskSz, sigPtr);
    sigPtr += bitmaskSz;
    m_connectivity_check.m_nodesSuspect.copyto(bitmaskSz, sigPtr);

    LinearSectionPtr lsptr[3];
    lsptr[0].p = signal->theData;
    lsptr[0].sz = 5 + 2 * NdbNodeBitmask::Size;
    sendSignal(CMVMI_REF, GSN_EVENT_REP, signal, 1, JBB, lsptr, 1);

    m_connectivity_check.m_active = true;
    m_connectivity_check.m_tick = 0;
    const NDB_TICKS now = NdbTick_getCurrentTicks();
    m_connectivity_check.m_timer.reset(now);
  } else {
    g_eventLogger->info(
        "QMGR : Connectivity check requested due to %s (from %u) not started "
        "as no other running nodes.",
        reasonText, causingNode);
  }
}

void Qmgr::execNODE_PINGREQ(Signal *signal) {
  jamEntry();
  Uint32 ownId = getOwnNodeId();
  const NodePingReq *pingReq = CAST_CONSTPTR(NodePingReq, &signal->theData[0]);
  Uint32 sendersRef = signal->getSendersBlockRef();
  Uint32 sendersNodeId = refToNode(sendersRef);
  Uint32 senderData = pingReq->senderData;

  ndbrequire(sendersNodeId != ownId);

  /* We will start our own connectivity check if necessary
   * before responding with PING_CONF to the requestor.
   * This means that the sending node will receive our PING_REQ
   * before our PING_CONF, which should avoid them starting an
   * unnecessary extra connectivity check round in some cases.
   */
  if (likely(m_connectivity_check.getEnabled())) {
    jam();
    /* We have connectivity checking configured */
    if (!m_connectivity_check.m_active) {
      jam();

      {
        /* Don't start a new connectivity check if the requesting
         * node has failed from our point of view
         */
        NodeRecPtr nodePtr;
        nodePtr.i = sendersNodeId;
        ptrCheckGuard(nodePtr, MAX_NDB_NODES, nodeRec);
        if (unlikely(nodePtr.p->phase != ZRUNNING)) {
          jam();

          g_eventLogger->warning(
              "QMGR : Discarding NODE_PINGREQ from non-running node %u (%u)",
              sendersNodeId, nodePtr.p->phase);
          return;
        }
      }

      /* Start our own Connectivity Check now indicating reason and causing node
       */
      startConnectivityCheck(signal, FailRep::ZCONNECT_CHECK_FAILURE,
                             sendersNodeId);
    }
  } else {
    jam();
    g_eventLogger->warning(
        "QMGR : NODE_PINGREQ received from node %u, but connectivity "
        "checking not configured on this node.  Ensure all "
        "nodes have the same configuration for parameter "
        "ConnectCheckIntervalMillis.",
        sendersNodeId);
  }

  /* Now respond with NODE_PINGCONF */
  NodePingConf *pingConf = CAST_PTR(NodePingConf, &signal->theData[0]);

  pingConf->senderData = senderData;
  pingConf->senderRef = reference();

  sendSignal(sendersRef, GSN_NODE_PING_CONF, signal, NodePingConf::SignalLength,
             JBA);
}

void Qmgr::ConnectCheckRec::reportNodeConnect(Uint32 nodeId) {
  /* Clear any suspicion */
  m_nodesSuspect.clear(nodeId);
}

bool Qmgr::ConnectCheckRec::reportNodeFailure(Uint32 nodeId) {
  if (unlikely(m_active)) {
    m_nodesFailedDuring.set(nodeId);

    if (m_nodesWaiting.get(nodeId)) {
      /* We were waiting for a NODE_PING_CONF from this node,
       * remove it from the set
       */
      m_nodesWaiting.clear(nodeId);

      return m_nodesWaiting.isclear();
    }
  }
  return false;
}

void Qmgr::execNODE_PINGCONF(Signal *signal) {
  jamEntry();

  ndbrequire(m_connectivity_check.getEnabled());

  const NodePingConf *pingConf =
      CAST_CONSTPTR(NodePingConf, &signal->theData[0]);
  Uint32 sendersBlockRef = signal->getSendersBlockRef();
  Uint32 sendersNodeId = refToNode(sendersBlockRef);
  Uint32 roundNumber = pingConf->senderData;

  ndbrequire(sendersNodeId != getOwnNodeId());
  ndbrequire((m_connectivity_check.m_active) || /* Normal */
             (m_connectivity_check.m_nodesWaiting.get(
                  sendersNodeId) || /* We killed last round */
              m_connectivity_check.m_nodesFailedDuring.get(
                  sendersNodeId))); /* Someone killed */

  if (unlikely((!m_connectivity_check.m_active) ||
               (roundNumber != m_connectivity_check.m_currentRound))) {
    g_eventLogger->warning(
        "QMGR : Received NODEPING_CONF from node %u for round %u, "
        "but we are %sactive on round %u.  Discarding.",
        sendersNodeId, roundNumber,
        ((m_connectivity_check.m_active) ? "" : "in"),
        m_connectivity_check.m_currentRound);
    return;
  }

  if (ERROR_INSERTED(938)) {
    g_eventLogger->info("QMGR : execNODE_PING_CONF() from %u in tick %u",
                        sendersNodeId, m_connectivity_check.m_tick);
  }

  /* Node must have been pinged, we must be waiting for the response,
   * or the node must have already failed
   */
  ndbrequire(m_connectivity_check.m_nodesPinged.get(sendersNodeId));
  ndbrequire(m_connectivity_check.m_nodesWaiting.get(sendersNodeId) ||
             m_connectivity_check.m_nodesFailedDuring.get(sendersNodeId));

  m_connectivity_check.m_nodesWaiting.clear(sendersNodeId);

  if (likely(m_connectivity_check.m_tick < CC_SuspectTicks)) {
    jam();
    /* Node responded on time, clear any suspicion about it */
    m_connectivity_check.m_nodesSuspect.clear(sendersNodeId);
  }

  if (m_connectivity_check.m_nodesWaiting.isclear()) {
    jam();
    /* Connectivity check round is now finished */
    connectivityCheckCompleted(signal);
  }
}

void Qmgr::connectivityCheckCompleted(Signal *signal) {
  jam();

  m_connectivity_check.m_active = false;

  /* Log the following :
   * Nodes checked
   * Nodes responded ok
   * Nodes responded late (now suspect)
   * Nodes failed to respond.
   * Nodes failed during
   */
  char pinged[NdbNodeBitmask::TextLength + 1];
  char late[NdbNodeBitmask::TextLength + 1];
  char silent[NdbNodeBitmask::TextLength + 1];
  char failed[NdbNodeBitmask::TextLength + 1];

  /* Any 'waiting' nodes have been killed
   * Surviving suspects do not include them.
   */
  NdbNodeBitmask survivingSuspects(m_connectivity_check.m_nodesSuspect);
  survivingSuspects.bitANDC(m_connectivity_check.m_nodesWaiting);

  /* Nodes that failed during the check are also excluded */
  survivingSuspects.bitANDC(m_connectivity_check.m_nodesFailedDuring);

  m_connectivity_check.m_nodesPinged.getText(pinged);
  survivingSuspects.getText(late);
  m_connectivity_check.m_nodesWaiting.getText(silent);
  m_connectivity_check.m_nodesFailedDuring.getText(failed);

  g_eventLogger->info(
      "QMGR : Connectivity check completed, "
      "%u other nodes checked (%s), "
      "%u responded on time, "
      "%u responded late (%s), "
      "%u no response will be failed (%s), "
      "%u failed during check (%s)\n",
      m_connectivity_check.m_nodesPinged.count(), pinged,
      m_connectivity_check.m_nodesPinged.count() -
          m_connectivity_check.m_nodesSuspect.count(),
      survivingSuspects.count(), late,
      m_connectivity_check.m_nodesWaiting.count(), silent,
      m_connectivity_check.m_nodesFailedDuring.count(), failed);

  /* Log in Cluster log */
  signal->theData[0] = NDB_LE_ConnectCheckCompleted;
  signal->theData[1] = m_connectivity_check.m_nodesPinged.count();
  signal->theData[2] = survivingSuspects.count();
  signal->theData[3] = m_connectivity_check.m_nodesWaiting.count() +
                       m_connectivity_check.m_nodesFailedDuring.count();

  sendSignal(CMVMI_REF, GSN_EVENT_REP, signal, 4, JBB);

  if (survivingSuspects.count() > 0) {
    jam();
    /* Still suspect nodes, start another round */
    g_eventLogger->info(
        "QMGR : Starting new connectivity check due to suspect nodes.");
    /* Restart connectivity check, no external reason or cause */
    startConnectivityCheck(signal, 0, 0);
  } else {
    jam();
    /* No suspect nodes, stop the protocol now */

    g_eventLogger->info("QMGR : All other nodes (%u) connectivity ok.",
                        m_connectivity_check.m_nodesPinged.count() -
                            (m_connectivity_check.m_nodesWaiting.count() +
                             m_connectivity_check.m_nodesFailedDuring.count()));

    /* Send a heartbeat to our right neighbour at this point as a gesture
     * of goodwill
     */
    sendHeartbeat(signal);
    hb_send_timer.reset(NdbTick_getCurrentTicks());
  };
}

void Qmgr::checkConnectivityTimeSignal(Signal *signal) {
  /* Executed periodically when a connectivity check is
   * underway.
   * After CC_SuspectTicks have elapsed, any nodes
   * which have not responded are considered
   * 'Suspect'.
   * After CC_FailedTicks have elapsed, any nodes
   * which have not responded are considered
   * to have failed, and failure handling
   * begins.
   */
  jam();

  /* Preconditions, otherwise we shouldn't have been called */
  ndbrequire(m_connectivity_check.getEnabled());
  ndbrequire(m_connectivity_check.m_active);
  ndbrequire(!m_connectivity_check.m_nodesWaiting.isclear());

  m_connectivity_check.m_tick++;

  switch (m_connectivity_check.m_tick) {
    case CC_SuspectTicks: {
      jam();
      /* Still waiting to hear from some nodes, they are now
       * suspect
       */
      m_connectivity_check.m_nodesSuspect.bitOR(
          m_connectivity_check.m_nodesWaiting);
      return;
    }
    case CC_FailedTicks: {
      jam();
      /* Still waiting to hear from some nodes, they will now
       * be failed
       */
      m_connectivity_check.m_active = false;
      Uint32 nodeId = 0;

      while ((nodeId = m_connectivity_check.m_nodesWaiting.find(nodeId)) !=
             BitmaskImpl::NotFound) {
        jam();
        /* Log failure reason */
        /* Todo : Connectivity Check specific failure log? */
        signal->theData[0] = NDB_LE_DeadDueToHeartbeat;
        signal->theData[1] = nodeId;

        sendSignal(CMVMI_REF, GSN_EVENT_REP, signal, 2, JBB);

        /* Fail the node */
        /* TODO : Consider real time break here */
        failReportLab(signal, nodeId, FailRep::ZCONNECT_CHECK_FAILURE,
                      getOwnNodeId());
        nodeId++;
      }

      /* Now handle the end of the Connectivity Check */
      connectivityCheckCompleted(signal);
    }
  }
}

bool Qmgr::isNodeConnectivitySuspect(Uint32 nodeId) const {
  return m_connectivity_check.m_nodesSuspect.get(nodeId);
}

void Qmgr::handleFailFromSuspect(Signal *signal, Uint32 reason,
                                 Uint16 aFailedNode, Uint16 sourceNode) {
  jam();

  const char *reasonText = "Unknown";

  /* We have received a failure report about some node X from
   * some other node that we consider to have suspect connectivity
   * which may have caused the report.
   *
   * We will 'invert' the sense of this, and handle it as
   * a failure report of the sender, with the same cause.
   */
  switch (reason) {
    case FailRep::ZCONNECT_CHECK_FAILURE:
      jam();
      /* Suspect says that connectivity check failed for another node.
       * As suspect has bad connectivity from our point of view, we
       * blame him.
       */
      reasonText = "ZCONNECT_CHECK_FAILURE";
      break;
    case FailRep::ZLINK_FAILURE:
      jam();
      /* Suspect says that link failed for another node.
       * As suspect has bad connectivity from our point of view, we
       * blame her.
       */
      reasonText = "ZLINK_FAILURE";
      break;
    default:
      ndbabort();
  }

  g_eventLogger->warning(
      "QMGR : Received Connectivity failure notification about "
      "%u from suspect node %u with reason %s.  "
      "Mapping to failure of %u sourced by me.",
      aFailedNode, sourceNode, reasonText, sourceNode);

  signal->theData[0] = NDB_LE_NodeFailRejected;
  signal->theData[1] = reason;
  signal->theData[2] = aFailedNode;
  signal->theData[3] = sourceNode;

  sendSignal(CMVMI_REF, GSN_EVENT_REP, signal, 4, JBB);

  failReportLab(signal, sourceNode, (FailRep::FailCause)reason, getOwnNodeId());
}

ProcessInfo *Qmgr::getProcessInfo(Uint32 nodeId) {
  ProcessInfo *storedProcessInfo = 0;
  Int16 index = processInfoNodeIndex[nodeId];
  if (index >= 0)
    storedProcessInfo = &receivedProcessInfo[index];
  else if (nodeId == getOwnNodeId())
    storedProcessInfo = getOwnProcessInfo(getOwnNodeId());
  return storedProcessInfo;
}

void Qmgr::execDBINFO_SCANREQ(Signal *signal) {
  DbinfoScanReq req = *(DbinfoScanReq *)signal->theData;
  Ndbinfo::Ratelimit rl;

  jamEntry();
  switch (req.tableId) {
    case Ndbinfo::MEMBERSHIP_TABLEID: {
      jam();
      Ndbinfo::Row row(signal, req);
      row.write_uint32(getOwnNodeId());
      row.write_uint32(getNodeState().nodeGroup);
      row.write_uint32(cneighbourl);
      row.write_uint32(cneighbourh);
      row.write_uint32(cpresident);

      // President successor
      Uint32 successor = 0;
      {
        NodeRecPtr nodePtr;
        UintR minDynamicId = (UintR)-1;
        for (nodePtr.i = 1; nodePtr.i < MAX_NDB_NODES; nodePtr.i++) {
          jam();
          ptrAss(nodePtr, nodeRec);
          if (nodePtr.p->phase == ZRUNNING) {
            if ((nodePtr.p->ndynamicId & 0xFFFF) < minDynamicId) {
              jam();
              if (cpresident != nodePtr.i) {
                minDynamicId = (nodePtr.p->ndynamicId & 0xFFFF);
                successor = nodePtr.i;
              }
            }
          }
        }
      }
      row.write_uint32(successor);

      NodeRecPtr myNodePtr;
      myNodePtr.i = getOwnNodeId();
      ptrCheckGuard(myNodePtr, MAX_NDB_NODES, nodeRec);
      row.write_uint32(myNodePtr.p->ndynamicId);

      row.write_uint32(arbitRec.node);  // arbitrator

      char ticket[20];  // Need 16 characters + 1 for trailing '\0'
      arbitRec.ticket.getText(ticket, sizeof(ticket));
      row.write_string(ticket);

      row.write_uint32(arbitRec.state);

      // arbitrator connected
      row.write_uint32(c_connectedNodes.get(arbitRec.node));

      // Find potential (rank1 and rank2) arbitrators that are connected.
      NodeRecPtr aPtr;
      // buf_size: Node nr (max 3 chars) and ', '  + trailing '\0'
      const int buf_size = 5 * MAX_NODES + 1;
      char buf[5 * ABS_MAX_NODES + 1];

      for (unsigned rank = 1; rank <= 2; rank++) {
        jam();
        aPtr.i = 0;
        const unsigned stop = NodeBitmask::NotFound;
        int buf_offset = 0;
        const char *delimiter = "";

        while ((aPtr.i = arbitRec.apiMask[rank].find(aPtr.i + 1)) != stop) {
          jam();
          ptrAss(aPtr, nodeRec);
          if (c_connectedNodes.get(aPtr.i)) {
            buf_offset +=
                BaseString::snprintf(buf + buf_offset, buf_size - buf_offset,
                                     "%s%u", delimiter, aPtr.i);
            delimiter = ", ";
          }
        }

        if (buf_offset == 0)
          row.write_string("-");
        else
          row.write_string(buf);
      }

      ndbinfo_send_row(signal, req, row, rl);
      break;
    }
    case Ndbinfo::PROCESSES_TABLEID: {
      jam();
      for (int i = 1; i <= max_api_node_id; i++) {
        NodeInfo nodeInfo = getNodeInfo(i);
        if (nodeInfo.m_connected) {
          char version_buffer[NDB_VERSION_STRING_BUF_SZ];
          ndbGetVersionString(nodeInfo.m_version, nodeInfo.m_mysql_version, 0,
                              version_buffer, NDB_VERSION_STRING_BUF_SZ);

          ProcessInfo *processInfo = getProcessInfo(i);
          if (processInfo && processInfo->isValid()) {
            char uri_buffer[512];
            processInfo->getServiceUri(uri_buffer, sizeof(uri_buffer));
            Ndbinfo::Row row(signal, req);
            row.write_uint32(getOwnNodeId());              // reporting_node_id
            row.write_uint32(i);                           // node_id
            row.write_uint32(nodeInfo.getType());          // node_type
            row.write_string(version_buffer);              // node_version
            row.write_uint32(processInfo->getPid());       // process_id
            row.write_uint32(processInfo->getAngelPid());  // angel_process_id
            row.write_string(processInfo->getProcessName());  // process_name
            row.write_string(uri_buffer);                     // service_URI
            ndbinfo_send_row(signal, req, row, rl);
          } else if (nodeInfo.m_type != NodeInfo::DB &&
                     nodeInfo.m_version > 0 &&
                     !ndbd_supports_processinfo(nodeInfo.m_version)) {
            /* MGM/API node is too old to send ProcessInfoRep, so create a
               fallback-style report */

            ndb_sockaddr addr =
                globalTransporterRegistry.get_connect_address_node(i);
            char service_uri[INET6_ADDRSTRLEN + 6];
            strcpy(service_uri, "ndb://");
            Ndb_inet_ntop(&addr, service_uri + 6, 46);

            Ndbinfo::Row row(signal, req);
            row.write_uint32(getOwnNodeId());      // reporting_node_id
            row.write_uint32(i);                   // node_id
            row.write_uint32(nodeInfo.getType());  // node_type
            row.write_string(version_buffer);      // node_version
            row.write_uint32(0);                   // process_id
            row.write_uint32(0);                   // angel_process_id
            row.write_string("");                  // process_name
            row.write_string(service_uri);         // service_URI
            ndbinfo_send_row(signal, req, row, rl);
          }
        }
      }
      break;
    }
    case Ndbinfo::SECURITY_VIOLATIONS_TABLEID: {
      jam();
      /* One row per violation type — static catalog from g_violation_info[]. */
      for (Uint32 i = 0; i < NUM_VIOLATION_TYPES; i++) {
        Ndbinfo::Row row(signal, req);
        row.write_uint32(i);                          // violation_id
        row.write_uint32(g_violation_info[i].tier);   // tier
        row.write_string(g_violation_info[i].reason); // reason
        ndbinfo_send_row(signal, req, row, rl);
      }
      break;
    }
    case Ndbinfo::SECURITY_VIOLATION_COUNTS_TABLEID: {
      jam();
      /* One row per violation type that has at least one strike. */
      for (Uint32 i = 0; i < NUM_VIOLATION_TYPES; i++) {
        if (m_violationCounts[i] == 0) continue;
        Ndbinfo::Row row(signal, req);
        row.write_uint32(getOwnNodeId());      // reporting_node_id
        row.write_uint32(i);                   // violation_id
        row.write_uint64(m_violationCounts[i]);// count
        ndbinfo_send_row(signal, req, row, rl);
      }
      break;
    }
    default:
      break;
  }
  ndbinfo_send_scan_conf(signal, req, rl);
}

void Qmgr::execPROCESSINFO_REP(Signal *signal) {
  jamEntry();
  ProcessInfoRep *report = (ProcessInfoRep *)signal->theData;
  SectionHandle handle(this, signal);
  SegmentedSectionPtr pathSectionPtr, hostSectionPtr;

  ndbrequire(report->node_id < MAX_NODES);
  ProcessInfo *processInfo = getProcessInfo(report->node_id);
  if (processInfo) {
    /* Set everything except the connection name and host address */
    processInfo->initializeFromProcessInfoRep(report);

    /* Set the URI path */
    if (handle.getSection(pathSectionPtr, ProcessInfoRep::PathSectionNum)) {
      processInfo->setUriPath(pathSectionPtr.p->theData);
    }

    /* Set the host address */
    if (handle.getSection(hostSectionPtr, ProcessInfoRep::HostSectionNum)) {
      processInfo->setHostAddress(hostSectionPtr.p->theData);
    } else {
      /* Use the address from the transporter registry.
         As implemented below we use setHostAddress() with struct in_addr
         to set an IPv4 address.  An alternate more abstract version
         of ProcessInfo::setHostAddress() is also available, which
         takes a struct sockaddr * and length.
      */
      ndb_sockaddr addr =
          globalTransporterRegistry.get_connect_address_node(report->node_id);
      processInfo->setHostAddress(&addr);
    }
  }
  releaseSections(handle);
}

void Qmgr::execISOLATE_ORD(Signal *signal) {
  jamEntry();

  IsolateOrd *sig = (IsolateOrd *)signal->theData;

  ndbrequire(sig->senderRef != 0);
  Uint32 sz;
  Uint32 num_sections = signal->getNoOfSections();
  SectionHandle handle(this, signal);
  if (num_sections) {
    jam();
    ndbrequire(num_sections == 1);
    SegmentedSectionPtr ptr;
    ndbrequire(handle.getSection(ptr, 0));
    ndbrequire(ptr.sz <= NdbNodeBitmask::Size);
    copy(sig->nodesToIsolate, ptr);
    sz = ptr.sz;
  } else {
    jam();
    ndbrequire(signal->getLength() == IsolateOrd::SignalLengthWithBitmask48);
    memset(sig->nodesToIsolate + NdbNodeBitmask48::Size, 0,
           _NDB_NBM_DIFF_BYTES);
    sz = NdbNodeBitmask::Size;
  }
  NdbNodeBitmask victims;
  memset(&victims, 0, sizeof(victims));
  victims.assign(sz, sig->nodesToIsolate);
  ndbrequire(!victims.isclear());

  switch (sig->isolateStep) {
    case IsolateOrd::IS_REQ: {
      jam();
      releaseSections(handle);
      /* Initial request, broadcast immediately */

      /* Need to get the set of live nodes to broadcast to */
      NdbNodeBitmask hitmen(c_clusterNodes);

      sig->isolateStep = IsolateOrd::IS_BROADCAST;
      unsigned nodeId = hitmen.find_first();
      do {
        jam();
        BlockReference ref = calcQmgrBlockRef(nodeId);
        if (ndbd_send_node_bitmask_in_section(getNodeInfo(nodeId).m_version)) {
          jam();
          LinearSectionPtr lsptr[3];
          lsptr[0].p = (Uint32 *)&victims;
          lsptr[0].sz = victims.getPackedLengthInWords();
          sendSignal(ref, GSN_ISOLATE_ORD, signal, IsolateOrd::SignalLength,
                     JBA, lsptr, 1);
        } else {
          jam();
          ndbrequire(victims.getPackedLengthInWords() <= 2);
          memset(&sig->nodesToIsolate, 0, 8);
          memcpy(&sig->nodesToIsolate, &victims,
                 4 * victims.getPackedLengthInWords());
          sendSignal(ref, GSN_ISOLATE_ORD, signal,
                     IsolateOrd::SignalLengthWithBitmask48, JBA);
        }
        nodeId = hitmen.find_next(nodeId + 1);
      } while (nodeId != BitmaskImpl::NotFound);

      ndbrequire(!hitmen.isclear()); /* At least me */
      return;
    }
    case IsolateOrd::IS_BROADCAST: {
      jam();
      /* Received request, delay */
      sig->isolateStep = IsolateOrd::IS_DELAY;

      if (sig->delayMillis > 0) {
        /* Delay processing until delayMillis passes */
        jam();
        sendSignalWithDelay(reference(), GSN_ISOLATE_ORD, signal,
                            sig->delayMillis, IsolateOrd::SignalLength,
                            &handle);
        return;
      }
    }
      [[fallthrough]];
    case IsolateOrd::IS_DELAY: {
      jam();

      releaseSections(handle);
      if (ERROR_INSERTED(942)) {
        jam();
        g_eventLogger->info("QMGR discarding IsolateRequest");
        return;
      }

      /* Map to FAIL_REP signal(s) */
      Uint32 failSource = refToNode(sig->senderRef);

      unsigned nodeId = victims.find_first();
      do {
        jam();

        /* TODO : Consider checking node state and skipping if
         * failing already
         * Consider logging that action is being taken here
         */

        FailRep *failRep = (FailRep *)&signal->theData[0];
        failRep->failNodeId = nodeId;
        failRep->failCause = FailRep::ZFORCED_ISOLATION;
        failRep->failSourceNodeId = failSource;

        sendSignal(reference(), GSN_FAIL_REP, signal, 3, JBA);

        nodeId = victims.find_next(nodeId + 1);
      } while (nodeId != BitmaskImpl::NotFound);

      /* Fail rep signals are en-route... */

      return;
    }
  }

  ndbabort();
}

void Qmgr::execNODE_STATE_REP(Signal *signal) {
  jam();
  const NodeState prevState = getNodeState();
  SimulatedBlock::execNODE_STATE_REP(signal);
  const NodeState newState = getNodeState();

  /* Check whether we are changing state.
   *
   * Reaching the restart barrier (RONDB-1096) flips
   * getNodeRecovered() without changing the start level. API nodes
   * gate their view of us as alive on that predicate and otherwise
   * only refresh it on their API_REGREQ heartbeat (up to
   * HeartbeatIntervalDbApi late), so push the state to them just as
   * for the started transition.
   */
  if (prevState.startLevel != newState.startLevel ||
      prevState.nodeGroup != newState.nodeGroup ||
      prevState.getNodeRecovered() != newState.getNodeRecovered()) {
    jam();
    /* Inform APIs */
    signal->theData[0] = ZNOTIFY_STATE_CHANGE;
    signal->theData[1] = 1;
    sendSignal(reference(), GSN_CONTINUEB, signal, 2, JBB);
  }

  return;
}

void Qmgr::handleStateChange(Signal *signal, Uint32 nodeToNotify) {
  jam();
  bool take_a_break = false;

  do {
    const NodeInfo::NodeType nt = getNodeInfo(nodeToNotify).getType();

    if (nt == NodeInfo::API || nt == NodeInfo::MGM) {
      jam();

      NodeRecPtr notifyNode;
      notifyNode.i = nodeToNotify;
      ptrCheckGuard(notifyNode, MAX_NODES, nodeRec);

      if (notifyNode.p->phase == ZAPI_ACTIVE) {
        jam();
        ndbassert(c_connectedNodes.get(nodeToNotify));

        /**
         * Ok, send an unsolicited API_REGCONF to inform
         * the API of the state change
         */
        set_hb_count(nodeToNotify) = 0;
        sendApiRegConf(signal, nodeToNotify);

        take_a_break = true;
      }
    }

    nodeToNotify++;
  } while (nodeToNotify < MAX_NODES && !take_a_break);

  if (nodeToNotify < MAX_NODES) {
    jam();
    signal->theData[0] = ZNOTIFY_STATE_CHANGE;
    signal->theData[1] = nodeToNotify;
    sendSignal(reference(), GSN_CONTINUEB, signal, 2, JBB);
  }

  return;
}

/**
 * SET_UP_MULTI_TRP_REQ starts the setup of multi socket transporters
 * that currently is setup between two data nodes in the same node group.
 * This signal is sent in start phase 3 from NDBCNTR  when we are performing
 * an initial start or a cluster restart at a time when we know the version
 * info about other data nodes. For node restarts it is sent later in phase
 * 4 when the master has informed us of the current sysfile. We need to wait
 * for this to ensure that we know the node group information for all nodes.
 * We will only allow one use of SET_UP_MULTI_TRP_REQ per start of a data
 * node. We can still participate in setting up multi sockets after that,
 * but only when another node is starting and requesting us to assist in
 * setting up a multi socket setup.
 *
 * We cannot use multi sockets towards versions before MySQL Cluster
 * 8.0.20.
 *
 * The signal flow to accomplish this setup of multi sockets is the
 * following. It is currently only possible to setup when a node is
 * starting up, but some parts of the code is prepared to also handle
 * this change while the cluster is operational.
 *
 * The protocol below assumes that both node support multi sockets.
 *
 * NDBCNTR/DBDIH          QMGR                              QMGR neighbour
 *    SET_UP_MULTI_TRP_REQ
 *    ------------------->
 *
 * Scenario 1: QMGR Neighbour starts after first QMGR
 *                        GET_NUM_MULTI_TRP_REQ
 *                        ------------------------------------->
 *                        GET_NUM_MULTI_TRP_CONF
 *                        <------------------------------------
 *                     Create multi transporters
 *                     Connect multi transporters
 *
 *                        GET_NUM_MULTI_TRP_REQ
 *                        <------------------------------------
 *                        GET_NUM_MULTI_TRP_CONF
 *                        ------------------------------------>
 *                                                  Create multi transporter
 *                                                  Connect multi transporter
 *                       Multi transporters connect to each other
 *
 * QMGR                                                  QMGR Neighbour
 *     SWITCH_MULTI_TRP_REQ
 *   ---------------------------------------------------------->
 *                                                       When QMGR neighbour
 *                                                       has added to epoll
 *                                                       set.
 *     SWITCH_MULTI_TRP_REQ
 *   <---------------------------------------------------------
 *     SWITCH_MULTI_TRP_CONF
 *   <---------------------------------------------------------
 *     SWITCH_MULTI_TRP_CONF (in response to REQ)
 *   --------------------------------------------------------->
 *     Now both nodes are ready to perform the actual switch over
 *
 *  The node with higher node id will always start the switch over and
 *  this node will always connect all nodes to completion before starting
 *  any switch over. The other node is allowed to start the switch over
 *  if the node is connected and the other requests a switch over.
 *
 * When we start the switch over we will always get a printout of this
 * in the node log.
 *
 *
 *  QMGR               THRMAN Proxy                 THRMAN
 *    FREEZE_THREAD_REQ
 *    ---------------------->
 *                           FREEZE_THREAD_REQ
 *                           -------------------------->>
 *                                                   Freeze all threads
 *                                                   except main thread
 *              FREEZE_ACTION_REQ
 *    <--------------------------------------------------
 *    Switch to using multi transporter sockets
 *
 * At this point the only thread that is active is the main thread.
 * Every other thread is frozen waiting to be woken up when the
 * new multi socket setup is set up. We will send the last signal
 * ACTIVATE_TRP_REQ on the old transporter, before we send that we
 * ensure that we have locked all send transporters and after that
 * we enable the send buffer and after that all signals will be
 * sent on the new multi sockets.
 *
 * QMGR                  THRMAN (main thread)            QMGR Neighbour
 *       ACTIVATE_TRP_REQ
 *   -------------------------------------------------------->
 *       FREEZE_ACTION_CONF
 *   -------------------------->
 *                           unlock all thread
 *                           wait until all threads woken up again
 *       FREEZE_THREAD_CONF
 *   <--------------------------
 *
 * In parallel with the above we will also do the same thing in the
 * neighbour node and this node will initiate the second round of
 * events when we receive the signal ACTIVATE_TRP_REQ.
 *
 * QMGR         TRPMAN Proxy     TRPMAN                  QMGR Neighbour
 *       ACTIVATE_TRP_REQ
 *   <--------------------------------------------------------
 *   SYNC_THREAD_VIA_REQ
 *   --------------->
 *                   SYNC_THREAD_VIA_REQ
 *                   --------------->>                  THRMANs
 *                                    SYNC_THREAD_REQ
 *                                    -------------------->>
 *                                    SYNC_THREAD_CONF
 *                                    <<--------------------
 *                   SYNC_THREAD_VIA_CONF
 *                   <<---------------
 *   SYNC_THREAD_VIA_CONF
 *   <---------------
 *
 * SYNC_THREAD_VIA_REQ/CONF is used to ensure that all receive threads
 * have delivered any signals it has received. Since at this point we
 * haven't activated the new multi sockets, and we have deactivated
 * the old socket, this means that we have a clear signal order in that
 * signal sent on old socket is always delivered to all other threads
 * before any new signal on the new multi socket transporters are
 * delivered.
 *
 *   <---------------
 *     ACTIVATE_TRP_REQ
 *   --------------->-------------->>
 *                                Activate the receive on the
 *                                new transporters
 *     ACTIVATE_TRP_CONF
 *   <<------------------------------
 *     ACTIVATE_TRP_CONF
 *   --------------------------------------------------------->
 *                                                           Here the
 *                                                        switch is completed
 *  After receiving ACTIVATE_TRP_CONF we have no use of the socket anymore
 *  and since the sender obviously has also
 *
 * If more nodes are in node group to also set up we do it after this.
 * Otherwise we are ready.
 *
 *  QMGR                           NDBCNTR/DBDIH
 *      SET_UP_MULTI_TRP_CONF
 *    ------------------------------->
 */
void Qmgr::execSET_UP_MULTI_TRP_REQ(Signal *signal) {
  jamEntry();
  if (m_ref_set_up_multi_trp_req != 0) {
    jam();
    DEB_MULTI_TRP(("Already handled SET_UP_MULTI_TRP_REQ"));
    sendSignal(signal->theData[0], GSN_SET_UP_MULTI_TRP_CONF, signal, 1, JBB);
    return;
  }
  m_ref_set_up_multi_trp_req = signal->theData[0];
  m_get_num_multi_trps_sent = 0;
  for (Uint32 node_id = 1; node_id < MAX_NDB_NODES; node_id++) {
    NodeRecPtr nodePtr;
    nodePtr.i = node_id;
    ptrAss(nodePtr, nodeRec);
    nodePtr.p->m_used_num_multi_trps = m_num_multi_trps;
    nodePtr.p->m_initial_set_up_multi_trp_done = false;
  }
  DEB_MULTI_TRP(("m_num_multi_trps = %u", m_num_multi_trps));
  bool done = false;
  bool completed = get_num_multi_trps(signal, done);
  if (!completed) {
    jam();
    return;
  } else {
    jam();
    DEB_MULTI_TRP(("m_num_multi_trps == 1, no need to setup multi sockets"));
  }
  complete_multi_trp_setup(signal, done);
}

void Qmgr::get_node_group_mask(Signal *signal, NdbNodeBitmask &mask) {
  CheckNodeGroups *sd = (CheckNodeGroups *)signal->getDataPtrSend();
  sd->blockRef = reference();
  sd->requestType =
      CheckNodeGroups::Direct | CheckNodeGroups::GetNodeGroupMembers;
  sd->nodeId = getOwnNodeId();
  EXECUTE_DIRECT_MT(DBDIH, GSN_CHECKNODEGROUPSREQ, signal,
                    CheckNodeGroups::SignalLength, 0);
  jamEntry();
  mask.assign(sd->mask);
  mask.clear(getOwnNodeId());
}

bool Qmgr::get_num_multi_trps(Signal *signal, bool &done) {
  jamEntry();
  NdbNodeBitmask mask;
  get_node_group_mask(signal, mask);
  m_get_num_multi_trps_sent++;
  if (m_num_multi_trps == 1) {
    jam();
    done = true;
  }
  for (Uint32 node_id = 1; node_id < MAX_NDB_NODES; node_id++) {
    if (mask.get(node_id)) {
      jam();
      jamLine(node_id);
      DEB_MULTI_TRP(("Node %u is in the same node group", node_id));
      NodeRecPtr nodePtr;
      nodePtr.i = node_id;
      ptrAss(nodePtr, nodeRec);
      nodePtr.p->m_is_in_same_nodegroup = true;
      done = true;
      Uint32 version = getNodeInfo(nodePtr.i).m_version;
      if (m_num_multi_trps > 1) {
        create_multi_transporter(nodePtr.i);
        if (nodePtr.p->phase == ZRUNNING && ndbd_use_multi_ng_trps(version) &&
            (c_ndbcntr->is_node_started(nodePtr.i) ||
             c_ndbcntr->is_node_starting(nodePtr.i))) {
          jam();
          if (ERROR_INSERTED(970)) {
            NdbSleep_MilliSleep(500);
          }
          nodePtr.p->m_set_up_multi_trp_started = true;
          inc_get_num_multi_trps_sent(nodePtr.i);
          send_get_num_multi_trp_req(signal, node_id);
        }
      }
    }
  }
  m_get_num_multi_trps_sent--;
  return (m_get_num_multi_trps_sent == 0);
}
void
Qmgr::execGET_NUM_MULTI_TRP_REQ(Signal* signal)
{
  jamEntry();
  GetNumMultiTrpReq *req = (GetNumMultiTrpReq *)&signal->theData[0];
  Uint32 sender_node_id = req->nodeId;

  NodeRecPtr nodePtr;
  nodePtr.i = sender_node_id;
  ptrCheckGuard(nodePtr, MAX_NDB_NODES, nodeRec);
  nodePtr.p->m_initial_set_up_multi_trp_done =
      req->initial_set_up_multi_trp_done;
  /*
   * Set used number of multi sockets to be minimum of our own config
   * and the node config of the node contacting us.
   */
  nodePtr.p->m_used_num_multi_trps = MIN(req->numMultiTrps, m_num_multi_trps);

  if (m_initial_set_up_multi_trp_done && nodePtr.p->m_used_num_multi_trps > 1) {
    /**
     * We passed the startup phase 2 where the connection setup
     * of multi transporters happens normally. So the node sending
     * this message is a new node starting and we're either already
     * started or have passed phase 2 of the startup. We will start
     * enabling communication to this new node.
     *
     * This is only required if we want to use more than one socket.
     */
    jam();
    DEB_MULTI_TRP(("Node %u starting, prepare switch trp using %u trps",
                   sender_node_id,
                   nodePtr.p->m_used_num_multi_trps));
    CRASH_INSERTION(951);
    connect_multi_transporter(signal, sender_node_id);
    if (ERROR_INSERTED(972)) {
      NdbSleep_MilliSleep(500);
    }
  } else {
    jam();
    if (ERROR_INSERTED(971)) {
      NdbSleep_MilliSleep(500);
    }
  }
  if (m_ref_set_up_multi_trp_req != 0) {
    jam();
    DEB_MULTI_TRP(
        ("Node %u starting, sent GET_NUM_MULTI_TRP_REQ, get"
         " num multi %u",
         sender_node_id, nodePtr.p->m_used_num_multi_trps));
    GetNumMultiTrpConf *conf = (GetNumMultiTrpConf *)signal->getDataPtrSend();
    conf->numMultiTrps = nodePtr.p->m_used_num_multi_trps;
    conf->nodeId = getOwnNodeId();
    conf->initial_set_up_multi_trp_done = m_initial_set_up_multi_trp_done;

    BlockReference ref = calcQmgrBlockRef(sender_node_id);
    sendSignal(ref, GSN_GET_NUM_MULTI_TRP_CONF, signal,
               GetNumMultiTrpConf::SignalLength, JBB);
  } else {
    jam();
    DEB_MULTI_TRP(
        ("Node %u starting, GET_NUM_MULTI_TRP_REQ sent,"
         " we're not ready",
         sender_node_id));
    GetNumMultiTrpRef *ref = (GetNumMultiTrpRef *)signal->getDataPtrSend();
    ref->nodeId = getOwnNodeId();
    ref->errorCode = GetNumMultiTrpRef::NotReadyYet;
    BlockReference block_ref = calcQmgrBlockRef(sender_node_id);
    sendSignal(block_ref, GSN_GET_NUM_MULTI_TRP_REF, signal,
               GetNumMultiTrpRef::SignalLength, JBB);
  }
}

void Qmgr::execGET_NUM_MULTI_TRP_REF(Signal *signal) {
  GetNumMultiTrpRef ref = *(GetNumMultiTrpRef *)&signal->theData[0];
  /**
   * The other node is not ready yet, we'll wait for it to become ready before
   * progressing.
   */
  NodeRecPtr nodePtr;
  nodePtr.i = ref.nodeId;
  ptrCheckGuard(nodePtr, MAX_NDB_NODES, nodeRec);
  nodePtr.p->m_count_multi_trp_ref++;
  if (nodePtr.p->m_count_multi_trp_ref > 60) {
    jam();
    nodePtr.p->m_count_multi_trp_ref = 0;
    DEB_MULTI_TRP(("GET_NUM_MULTI_TRP_REF 60 times from %u", ref.nodeId));
    ndbassert(false);
    dec_get_num_multi_trps_sent(ref.nodeId);
    complete_multi_trp_setup(signal, false);
    return;
  }
  DEB_MULTI_TRP(("GET_NUM_MULTI_TRP_REF received from %u", ref.nodeId));
  signal->theData[0] = ZRESEND_GET_NUM_MULTI_TRP_REQ;
  signal->theData[1] = ref.nodeId;
  sendSignalWithDelay(reference(), GSN_CONTINUEB, signal, 500, 2);
}

void Qmgr::complete_multi_trp_setup(Signal *signal, bool set_done) {
  if (m_get_num_multi_trps_sent == 0) {
    jam();
    if (set_done) {
      jam();
      m_initial_set_up_multi_trp_done = true;
    }
    sendSignal(m_ref_set_up_multi_trp_req, GSN_SET_UP_MULTI_TRP_CONF, signal, 1,
               JBB);
    if (!set_done) {
      jam();
      m_ref_set_up_multi_trp_req = 0;
    }
  } else {
    jam();
  }
}

void Qmgr::send_get_num_multi_trp_req(Signal *signal, NodeId node_id) {
  if (m_get_num_multi_trps_sent == 0) {
    jam();
    DEB_MULTI_TRP(
        ("We have already completed the SET_UP_MULTI_TRP_REQ"
         ", no need to continue retrying"));
    complete_multi_trp_setup(signal, false);
    return;
  }
  jam();
  DEB_MULTI_TRP(("Get num multi trp for node %u", node_id));
  GetNumMultiTrpReq *req = (GetNumMultiTrpReq *)signal->getDataPtrSend();
  req->nodeId = getOwnNodeId();
  req->numMultiTrps = m_num_multi_trps;
  req->initial_set_up_multi_trp_done = false;
  BlockReference ref = calcQmgrBlockRef(node_id);
  sendSignal(ref, GSN_GET_NUM_MULTI_TRP_REQ, signal,
             GetNumMultiTrpReq::SignalLength, JBB);
}

void Qmgr::inc_get_num_multi_trps_sent(NodeId node_id) {
  NodeRecPtr nodePtr;
  nodePtr.i = node_id;
  ptrCheckGuard(nodePtr, MAX_NDB_NODES, nodeRec);
  ndbrequire(!nodePtr.p->m_is_get_num_multi_trp_active);
  m_get_num_multi_trps_sent++;
  nodePtr.p->m_is_get_num_multi_trp_active = true;
}

void Qmgr::dec_get_num_multi_trps_sent(NodeId node_id) {
  NodeRecPtr nodePtr;
  nodePtr.i = node_id;
  ptrCheckGuard(nodePtr, MAX_NDB_NODES, nodeRec);
  ndbrequire(m_get_num_multi_trps_sent > 0);
  ndbrequire(nodePtr.p->m_is_get_num_multi_trp_active);
  m_get_num_multi_trps_sent--;
  nodePtr.p->m_is_get_num_multi_trp_active = false;
}

void Qmgr::execGET_NUM_MULTI_TRP_CONF(Signal *signal) {
  /**
   * We receive the number of sockets to use from the other node. Could
   * also be a signal we sent to ourselves if the other node isn't
   * started yet or is running a version not supporting multi sockets.
   * In these cases the number of sockets will always be 1.
   */
  jamEntry();
  CRASH_INSERTION(951);
  GetNumMultiTrpConf *conf = (GetNumMultiTrpConf *)&signal->theData[0];
  Uint32 sender_node_id = conf->nodeId;
  NodeRecPtr nodePtr;
  nodePtr.i = sender_node_id;
  ptrCheckGuard(nodePtr, MAX_NDB_NODES, nodeRec);

  nodePtr.p->m_count_multi_trp_ref = 0;
  Uint32 rec_num_multi_trps = conf->numMultiTrps;
  Uint32 initial_set_up_multi_trp_done = conf->initial_set_up_multi_trp_done;
  ndbrequire(nodePtr.p->m_used_num_multi_trps > 0);
  ndbrequire(rec_num_multi_trps <= m_num_multi_trps);
  /**
   * If the other side cannot handle the number of multi sockets we wanted,
   * we set it to the other sides number instead.
   */
  nodePtr.p->m_used_num_multi_trps =
      MIN(conf->numMultiTrps, nodePtr.p->m_used_num_multi_trps);
  nodePtr.p->m_initial_set_up_multi_trp_done = initial_set_up_multi_trp_done;
  dec_get_num_multi_trps_sent(nodePtr.i);
  if (rec_num_multi_trps == 1) {
    jam();
    DEB_MULTI_TRP(("No need to setup multi sockets to node %u", nodePtr.i));
    complete_multi_trp_setup(signal, true);
    return;
  }
  DEB_MULTI_TRP(("GET_NUM_MULTI_TRP_CONF received from %u using %u trps",
                 sender_node_id, nodePtr.p->m_used_num_multi_trps));
  jam();
  connect_multi_transporter(signal, nodePtr.i);
  if (ERROR_INSERTED(973)) {
    NdbSleep_MilliSleep(1500);
  }
}

void Qmgr::create_multi_transporter(NodeId node_id) {
  jamEntry();
  DEB_MULTI_TRP(("Create multi trp for node %u", node_id));
  globalTransporterRegistry.createMultiTransporter(node_id, m_num_multi_trps);
}

/*
 * TRP_KEEP_ALIVE
 */

void Qmgr::send_trp_keep_alive_start(Signal *signal) {
  jam();
  c_keepalive_seqnum++;
  if (c_keep_alive_send_in_progress) {
    jam();
    g_eventLogger->warning(
        "Sending keep alive messages on all links is slow, "
        "skipping one round (%u) of sending.",
        c_keepalive_seqnum);
    return;
  }
  c_keep_alive_send_in_progress = true;
  constexpr Uint32 node_id = 0;
  signal->theData[0] = ZSEND_TRP_KEEP_ALIVE;
  signal->theData[1] = node_id;
  signal->theData[2] = c_keepalive_seqnum;
  send_trp_keep_alive(signal);
}

void Qmgr::send_trp_keep_alive(Signal *signal) {
  jam();

  Uint32 node_id = signal->theData[1];
  Uint32 keepalive_seqnum = signal->theData[2];

  if ((node_id = c_clusterNodes.find(node_id)) != NdbNodeBitmask::NotFound) {
    jam();
    NodeInfo nodeInfo = getNodeInfo(node_id);
    ndbrequire(nodeInfo.m_type == NodeInfo::DB);
    if (node_id != getOwnNodeId() && nodeInfo.m_version != 0 &&
        ndbd_support_trp_keep_alive(nodeInfo.m_version)) {
      jam();

      const BlockReference qmgr_ref = calcQmgrBlockRef(node_id);

      TrpKeepAlive *sig = reinterpret_cast<TrpKeepAlive *>(signal->theData);
      sig->senderRef = reference();
      sig->keepalive_seqnum = keepalive_seqnum;
      Signal25 *signal25 = reinterpret_cast<Signal25 *>(signal);
      sendSignalOverAllLinks(qmgr_ref, GSN_TRP_KEEP_ALIVE, signal25, 2, JBB);
    }
    node_id++;
  }

  if (node_id == NdbNodeBitmask::NotFound) {
    jam();
    c_keep_alive_send_in_progress = false;
    return;
  }

  signal->theData[0] = ZSEND_TRP_KEEP_ALIVE;
  signal->theData[1] = node_id;
  signal->theData[2] = keepalive_seqnum;
  sendSignal(reference(), GSN_CONTINUEB, signal, 3, JBA);
}

#include "../../../common/transporter/Multi_Transporter.hpp"
#include "../../../common/transporter/Transporter.hpp"

void Qmgr::connect_multi_transporter(Signal *signal, NodeId node_id) {
  /**
   * We have created the Multi transporters, now it is time to setup
   * connections to those that are running and also to switch over to
   * using the multi transporter. We currently only perform this as
   * part of startup. This means that if a node is already started
   * it is the responsibility of the starting node always to perform
   * the setup. If both nodes are starting the node with lowest node
   * id is responsible for the setup.
   */
  NodeRecPtr nodePtr;
  nodePtr.i = node_id;
  ptrCheckGuard(nodePtr, MAX_NDB_NODES, nodeRec);
  nodePtr.p->m_check_multi_trp_connect_loop_count = 0;
  nodePtr.p->m_is_preparing_switch_trp = true;
  /**
   * Connect a multi-transporter.
   * For clients this happens by moving the transporters inside the
   * multi-transporter into the allTransporters array and initiate the
   * CONNECTING protocol with start_connecting(). The multiTransporter parts
   * then connects as any other transporter and finally report_connect'ed.
   * QMGR will wait until all parts of the MultiTransporter has CONNECTED,
   * then 'switch' the MultiTransporter.
   *
   * To differentiate between normal transporters and these transporters
   * that are part of a multi-transporter we have a method called
   * isPartOfMultiTransporter. The method set_part_of_multi_transporter
   * toggles this state, by default it is false.
   *
   * By replacing the position in theNodeIdTransporters with a
   * multi transporter we ensure that connect_server will handle the
   * connection properly.
   */
  Multi_Transporter *multi_trp =
      globalTransporterRegistry.get_node_multi_transporter(node_id);
  ndbrequire(multi_trp != nullptr);

  globalTransporterRegistry.lockMultiTransporters();
  multi_trp->set_num_inactive_transporters(nodePtr.p->m_used_num_multi_trps);
  Uint32 num_inactive_transporters = multi_trp->get_num_inactive_transporters();

  for (Uint32 i = 0; i < num_inactive_transporters; i++) {
    jam();
    Transporter *t = multi_trp->get_inactive_transporter(i);
    globalTransporterRegistry.insert_allTransporters(t);
    assign_recv_thread_new_trp(t->getTransporterIndex());
    DEB_MULTI_TRP(
        ("Start connecting trp id %u for node %u, mti = %u, server: %u",
         t->getTransporterIndex(), node_id, t->get_multi_transporter_instance(),
         t->isServer));
    globalTransporterRegistry.start_connecting(t->getTransporterIndex());
  }
  globalTransporterRegistry.unlockMultiTransporters();
  signal->theData[0] = ZCHECK_MULTI_TRP_CONNECT;
  signal->theData[1] = node_id;
  sendSignalWithDelay(reference(), GSN_CONTINUEB, signal, 10, 2);
}

void Qmgr::check_connect_multi_transporter(Signal *signal, NodeId node_id) {
  NodeRecPtr nodePtr;
  nodePtr.i = node_id;
  ptrCheckGuard(nodePtr, MAX_NDB_NODES, nodeRec);
  globalTransporterRegistry.lockMultiTransporters();
  Multi_Transporter *multi_trp =
      globalTransporterRegistry.get_node_multi_transporter(node_id);
  if (nodePtr.p->phase == ZRUNNING) {
    jam();
    bool connected = true;
    Uint32 num_inactive_transporters =
        multi_trp->get_num_inactive_transporters();
    for (Uint32 i = 0; i < num_inactive_transporters; i++) {
      jam();
      Transporter *tmp_trp = multi_trp->get_inactive_transporter(i);
      const TrpId trpId = tmp_trp->getTransporterIndex();
      const bool is_connected = globalTransporterRegistry.is_connected(trpId);
      if (!is_connected) {
        jam();
        connected = false;
        break;
      }
    }
    if (!connected) {
      jam();
      globalTransporterRegistry.unlockMultiTransporters();
      nodePtr.p->m_check_multi_trp_connect_loop_count++;
      /**
       * We are only connecting to nodes already connected, thus we
       * should not fail to connect here, just in case something
       * weird happens we will still fail after waiting for
       * 30 minutes (100 * 30 * 60 times sending 10ms delayed signal).
       */
      ndbrequire(nodePtr.p->m_check_multi_trp_connect_loop_count <
                 (100 * 60 * 30));
      signal->theData[0] = ZCHECK_MULTI_TRP_CONNECT;
      signal->theData[1] = node_id;
      sendSignalWithDelay(reference(), GSN_CONTINUEB, signal, 10, 2);
      return;
    }
    DEB_MULTI_TRP(("Multi trp connected for node %u", node_id));
    globalTransporterRegistry.unlockMultiTransporters();
    ndbrequire(nodePtr.p->m_is_multi_trp_setup == false);
    nodePtr.p->m_is_multi_trp_setup = true;
    if (!check_all_multi_trp_nodes_connected()) {
      jam();
      /* We are not ready to start switch process yet. */
      return;
    }
    if (!select_node_id_for_switch(node_id, true)) {
      /**
       * We were already busy with a switch, could also be
       * that we didn't find any lower node id to switch to.
       * We will only initiate switch from nodes with lower
       * node ids than our node id.
       *
       * By always selecting the highest node id to start with,
       * we ensure that we select a node that hasn't initiated
       * any switch on their own. Thus we are certain that this
       * node will eventually accept our switch request even if
       * it has to process all the other neighbour nodes before
       * us. This is definitely not an optimal algorithm, but it
       * is safe in that it avoids deadlock that could lead to
       * eternal wait states.
       */
      jam();
      return;
    }
    // Done as part of switch_multi_transporter as well:
    assign_multi_trps_to_send_threads();
    send_switch_multi_transporter(signal, node_id, false);
    return;
  } else {
    /**
     * The connection is no longer using the Multi_Transporter object.
     * Can only happen when the connection is broken before we completed
     * the connection setup of all connections. No need to do anything
     * more in this case other than release mutex.
     */
    jam();
    if (ERROR_INSERTED(974)) {
      NdbSleep_MilliSleep(1500);
    }
    nodePtr.p->m_is_preparing_switch_trp = false;
    globalTransporterRegistry.unlockMultiTransporters();
    check_more_trp_switch_nodes(signal, true);
  }
  return;
}

void Qmgr::send_switch_multi_transporter(Signal *signal, NodeId node_id,
                                         bool retry) {
  NodeRecPtr nodePtr;
  nodePtr.i = node_id;
  ptrCheckGuard(nodePtr, MAX_NDB_NODES, nodeRec);
  jam();
  if (!retry) {
    jam();
    ndbrequire(m_current_switch_multi_trp_node == 0);
  } else if (m_current_switch_multi_trp_node == node_id) {
    jam();
    DEB_MULTI_TRP(
        ("Retry of send SWITCH_MULTI_TRP_REQ to node %u"
         " not needed since already ongoing",
         node_id));
    return;
  } else if (m_current_switch_multi_trp_node != 0) {
    jam();
    DEB_MULTI_TRP(
        ("Retry of send SWITCH_MULTI_TRP_REQ to node %u"
         " failed since other node already started",
         node_id));
    return;
  } else if (nodePtr.p->m_is_using_multi_trp) {
    jam();
    DEB_MULTI_TRP(
        ("Retry of send SWITCH_MULTI_TRP_REQ to node %u"
         " not needed since already setup",
         node_id));
    return;
  } else if (!(nodePtr.p->phase == ZRUNNING &&
               nodePtr.p->m_is_in_same_nodegroup &&
               nodePtr.p->m_is_preparing_switch_trp &&
               nodePtr.p->m_is_multi_trp_setup)) {
    DEB_MULTI_TRP(
        ("Retry of send SWITCH_MULTI_TRP_REQ to node %u"
         " not needed since node isn't running or hasn't"
         " been prepared again after a node failure",
         node_id));
    return;
  } else {
    jam();
    DEB_MULTI_TRP(("Retry of SWITCH_MULTI_TRP_REQ to node %u", node_id));
  }
  m_current_switch_multi_trp_node = node_id;
  nodePtr.p->m_is_ready_to_switch_trp = true;
  g_eventLogger->info("Send SWITCH_MULTI_TRP_REQ to node %u", node_id);
  SwitchMultiTrpReq* req = (SwitchMultiTrpReq*)signal->getDataPtrSend();
  req->nodeId = getOwnNodeId();
  req->senderRef = reference();
  BlockReference ref = calcQmgrBlockRef(node_id);
  sendSignal(ref, GSN_SWITCH_MULTI_TRP_REQ, signal,
             SwitchMultiTrpReq::SignalLength, JBB);
  if (ERROR_INSERTED(978)) {
    NdbSleep_MilliSleep(1500);
  }
}

void Qmgr::execSWITCH_MULTI_TRP_REQ(Signal *signal) {
  SwitchMultiTrpReq *req = (SwitchMultiTrpReq *)&signal->theData[0];
  NodeId node_id = req->nodeId;
  BlockReference block_ref = req->senderRef;
  DEB_MULTI_TRP(("SWITCH_MULTI_TRP_REQ node %u", node_id));
  NodeRecPtr nodePtr;
  nodePtr.i = node_id;
  ptrCheckGuard(nodePtr, MAX_NDB_NODES, nodeRec);
  assign_multi_trps_to_send_threads();

  CRASH_INSERTION(954);
  if (!check_all_multi_trp_nodes_connected())
  {
    jam();
    ndbrequire(m_current_switch_multi_trp_node != node_id);
    g_eventLogger->info("Send SWITCH_MULTI_TRP_REF node %u, not all"
                        " connected yet", node_id);
    SwitchMultiTrpRef *ref = (SwitchMultiTrpRef*)signal->getDataPtrSend();
    ref->nodeId = getOwnNodeId();
    ref->errorCode = SwitchMultiTrpRef::SMTR_NOT_READY_FOR_SWITCH;
    globalData.thePrintFlag = true;
    sendSignal(block_ref, GSN_SWITCH_MULTI_TRP_REF, signal,
               SwitchMultiTrpRef::SignalLength, JBB);
    globalData.thePrintFlag = false;
    return;
  }
  else if (m_current_switch_multi_trp_node != 0 &&
           m_current_switch_multi_trp_node != node_id)
  {
    /**
     * We are already trying to connect multi sockets to another
     * node. We will wait for this to complete before moving
     * on to the next node.
     */
    jam();
    g_eventLogger->info("Send SWITCH_MULTI_TRP_REF node %u, switch ongoing",
                        node_id);
    SwitchMultiTrpRef *ref = (SwitchMultiTrpRef*)signal->getDataPtrSend();
    ref->nodeId = getOwnNodeId();
    ref->errorCode = SwitchMultiTrpRef::SMTR_NOT_READY_FOR_SWITCH;
    globalData.thePrintFlag = true;
    sendSignal(block_ref, GSN_SWITCH_MULTI_TRP_REF, signal,
               SwitchMultiTrpRef::SignalLength, JBB);
    globalData.thePrintFlag = false;
    return;
  }
  if (m_current_switch_multi_trp_node == 0)
  {
    jam();
    /**
     * We haven't selected any node to connect multi sockets to yet.
     * In that case it is safe to answer positively since we know
     * that this cannot cause any deadlock.
     *
     * We will send both SWITCH_MULTI_TRP_REQ and SWITCH_MULTI_TRP_CONF
     * in this case.
     */
    ndbrequire(!nodePtr.p->m_is_ready_to_switch_trp);
    SwitchMultiTrpReq *req = (SwitchMultiTrpReq *)signal->getDataPtrSend();
    req->nodeId = getOwnNodeId();
    req->senderRef = reference();
    BlockReference ref = calcQmgrBlockRef(node_id);
    sendSignal(ref, GSN_SWITCH_MULTI_TRP_REQ, signal,
               SwitchMultiTrpReq::SignalLength, JBB);
  } else {
    ndbrequire(m_current_switch_multi_trp_node == node_id);
  }
  ndbrequire(nodePtr.p->m_is_multi_trp_setup)
      nodePtr.p->m_is_ready_to_switch_trp = true;
  m_current_switch_multi_trp_node = node_id;
  jam();
  DEB_MULTI_TRP(("Send SWITCH_MULTI_TRP_CONF node %u", node_id));
  if (ERROR_INSERTED(979)) {
    NdbSleep_MilliSleep(1500);
  }
  SwitchMultiTrpConf *conf = (SwitchMultiTrpConf *)signal->getDataPtrSend();
  conf->nodeId = getOwnNodeId();
  sendSignal(block_ref, GSN_SWITCH_MULTI_TRP_CONF, signal,
             SwitchMultiTrpConf::SignalLength, JBB);
}

void Qmgr::execSWITCH_MULTI_TRP_CONF(Signal *signal) {
  /**
   * This signal can get lost if the other node fails and we have
   * already started.
   *
   * The TransporterRegistry will ensure that we switch back to using a
   * single transporter in this case, the DISCONNECT_REP code and the
   * NODE_FAILREP code will ensure that we reset the variables used
   * to setup the multi sockets next time the node starts up.
   */
  jamEntry();
  CRASH_INSERTION(955);
  SwitchMultiTrpConf *conf = (SwitchMultiTrpConf *)&signal->theData[0];
  Uint32 node_id = conf->nodeId;
  NodeRecPtr nodePtr;
  nodePtr.i = node_id;
  ptrCheckGuard(nodePtr, MAX_NDB_NODES, nodeRec);
  ndbrequire(nodePtr.p->m_is_ready_to_switch_trp == true);
  ndbrequire(nodePtr.p->m_is_multi_trp_setup == true);
  DEB_MULTI_TRP(("Recvd SWITCH_MULTI_TRP_CONF node %u", node_id));
  if (ERROR_INSERTED(980)) {
    NdbSleep_MilliSleep(1500);
  }
  switch_multi_transporter(signal, node_id);
}

void Qmgr::execSWITCH_MULTI_TRP_REF(Signal *signal) {
  /**
   * The other node wasn't ready to connect multi sockets to us yet.
   * We will wait for a short time and try again.
   */
  SwitchMultiTrpRef *ref = (SwitchMultiTrpRef *)&signal->theData[0];
  Uint32 node_id = ref->nodeId;
  NodeRecPtr nodePtr;
  nodePtr.i = node_id;
  ptrCheckGuard(nodePtr, MAX_NDB_NODES, nodeRec);
  ndbrequire(m_current_switch_multi_trp_node == node_id);
  ndbrequire(nodePtr.p->m_is_ready_to_switch_trp);
  m_current_switch_multi_trp_node = 0;
  nodePtr.p->m_is_ready_to_switch_trp = false;
  g_eventLogger->info("Recvd SWITCH_MULTI_TRP_REF from node %u", node_id);
  signal->theData[0] = ZSWITCH_MULTI_TRP;
  signal->theData[1] = node_id;
  sendSignalWithDelay(reference(), GSN_CONTINUEB, signal, 1000, 2);
}

void Qmgr::switch_multi_transporter(Signal *signal, NodeId node_id) {
  ndbrequire(m_current_switch_multi_trp_node == node_id);
  NodeRecPtr nodePtr;
  nodePtr.i = node_id;
  ptrCheckGuard(nodePtr, MAX_NDB_NODES, nodeRec);
  g_eventLogger->info("Switch to %u multi trp(s) for node %u",
                      nodePtr.p->m_used_num_multi_trps,
                      node_id);
  nodePtr.p->m_is_preparing_switch_trp = false;
  nodePtr.p->m_is_ready_to_switch_trp = false;
  nodePtr.p->m_is_multi_trp_setup = false;
  /**
   * We have now reached the point where it is time to switch the transporter
   * from using the old transporters, currently in the active transporter set.
   *
   * The switch must be made such that we don't risk changing signal order
   * for signals sent from one thread to another thread in another node.
   *
   * To accomplish this we will ensure that all block threads are blocked
   * in THRMAN. THRMAN exists in each block thread. So a signal to THRMAN
   * in each THRMAN can be used to quickly synchronize all threads in the
   * node and keep them waiting in THRMAN. When all threads have stopped we
   * will also call lockMultiTransporters to avoid the connect threads from
   * interfering in the middle of this change and finally we will lock
   * the send mutex on the node we are changing to ensure that also the
   * send threads avoid interference with this process.
   *
   * At this point also each thread will have flushed the send buffers to
   * ensure that we can ensure that the last signal sent in the node
   * connection is a ACTIVATE_TRP_REQ signal. When the receiver gets this
   * signal he can activate the receiving from the new transporters since
   * we have ensured that no more signals will be received on the old
   * transporters.
   *
   * When all this things have been prepared and the ACTIVATE_TRP_REQ signal
   * is sent, now is the time to switch the active transporters and also
   * to change the MultiTransporter to use the new hash algorithm, this
   * is automatic by changing the number of transporters.
   *
   * We close the original socket when ACTIVATE_TRP_CONF is received from
   * the other side indicating that we are now in communication with the
   * other side over the new transporters.
   */
  FreezeThreadReq *req = CAST_PTR(FreezeThreadReq, signal->getDataPtrSend());
  req->nodeId = node_id;
  req->senderRef = reference();
  sendSignal(THRMAN_REF, GSN_FREEZE_THREAD_REQ, signal,
             FreezeThreadReq::SignalLength, JBA);
  return;
}

void Qmgr::execFREEZE_ACTION_REQ(Signal *signal) {
  jamEntry();
  FreezeActionReq *req = (FreezeActionReq *)&signal->theData[0];
  Uint32 node_id = req->nodeId;
  BlockReference ret_ref = req->senderRef;
  CRASH_INSERTION(956);
  if (ERROR_INSERTED(981)) {
    NdbSleep_MilliSleep(1500);
  }
  /**
   * All threads except our thread is now frozen.
   *
   * Before we send the final signal on the current transporter we switch to
   * having the multi socket transporters as neighbours. By so doing we ensure
   * that the current transporter is inserted into the non-neighbour list when
   * sending the signal. If we would change after the sending we would miss
   * sending this signal since we change to the new neighbour setup after
   * sending, but before we perform the actual send.
   *
   * It is a bit tricky to change the neighbour transporters. We check the
   * neighbour in sendSignal and expect that in do_send that the same
   * neighbour handling is performed. We handle this here by first changing
   * the neighbour setting and next sending the signal. This ensures that
   * the transporter will be handled by non-neighbour handling.
   *
   * We will lock the send to
   * the current transporter to ensure that the transporter will notice when
   * the last signal have been sent. Next we will send the last signal
   * on the the currently active socket. When this signal is sent we will flush
   * the send buffers to ensure that the transporter knows when the last data
   * have been sent. We will then flag to the transporter that it should
   * shutdown the socket for writes. When both sides have performed this
   * action the socket will be closed.
   *
   * These actions will ensure that ACTIVATE_TRP_REQ is the last data
   * received on the current transporter and ensure that from now on
   * all sends are directed to the new set of transporters.
   * To ensure that no other thread is changing the multi transporter
   * setup we will lock the multi transporter mutex while performing
   * these actions. The only other thread that can be active here is
   * the send threads since we blocked all other threads at this point.
   *
   * Next we will release all mutexes and send FREEZE_ACTION_CONF to
   * THRMAN to ensure that things get started again. We will receive
   * FREEZE_THREAD_CONF back from THRMAN when all threads are in action
   * again.
   */
  DEB_MULTI_TRP(("Block threads frozen for node %u", node_id));

  globalTransporterRegistry.lockMultiTransporters();
  Multi_Transporter *multi_trp =
      globalTransporterRegistry.get_node_multi_transporter(node_id);
  if (is_multi_socket_setup_active(node_id, true)) {
    jam();

    Transporter *current_trp = multi_trp->get_active_transporter(0);
    current_trp->lock_send_transporter();

    Uint32 num_inactive_transporters =
        multi_trp->get_num_inactive_transporters();
    for (Uint32 i = 0; i < num_inactive_transporters; i++) {
      jam();
      Transporter *tmp_trp = multi_trp->get_inactive_transporter(i);
      tmp_trp->lock_send_transporter();
    }
    DEB_MULTI_TRP(("Send ACTIVATE_TRP_REQ to node %u, num_inactive: %u",
                   node_id,
                   num_inactive_transporters));
    ActivateTrpReq* act_trp_req = CAST_PTR(ActivateTrpReq,
                                           signal->getDataPtrSend());
    act_trp_req->nodeId = getOwnNodeId();
    act_trp_req->numTrps = num_inactive_transporters;
    act_trp_req->senderRef = reference();
    sendSignal(calcQmgrBlockRef(node_id), GSN_ACTIVATE_TRP_REQ, signal,
               ActivateTrpReq::SignalLength, JBB);

    flush_send_buffers();
    /* Either perform send or insert_trp below TODO */
    current_trp->unlock_send_transporter();

    if (ERROR_INSERTED(982)) {
      NdbSleep_MilliSleep(2500);
    }
    multi_trp->switch_active_trp();

    Uint32 num_active_transporters = multi_trp->get_num_active_transporters();
    for (Uint32 i = 0; i < num_active_transporters; i++) {
      jam();
      Transporter *tmp_trp = multi_trp->get_active_transporter(i);
      tmp_trp->unlock_send_transporter();
    }
    globalTransporterRegistry.unlockMultiTransporters();

    if (ERROR_INSERTED(983)) {
      NdbSleep_MilliSleep(2500);
    }
    startChangeNeighbourNode();
    setNeighbourNode(node_id);
    endChangeNeighbourNode();

    if (ERROR_INSERTED(984)) {
      NdbSleep_MilliSleep(2500);
    }
    DEB_MULTI_TRP(
        ("Now communication is active with node %u using multi trp"
         ", using %u transporters",
         node_id, num_active_transporters));
  } else {
    jam();
    DEB_MULTI_TRP(("Node %u failed when freezing threads", node_id));
    globalTransporterRegistry.unlockMultiTransporters();
  }
  FreezeActionConf *conf = CAST_PTR(FreezeActionConf, signal->getDataPtrSend());
  conf->nodeId = node_id;
  sendSignal(ret_ref, GSN_FREEZE_ACTION_CONF, signal,
             FreezeActionConf::SignalLength, JBA);
}

bool Qmgr::is_multi_socket_setup_active(Uint32 node_id, bool locked) {
  bool ret_val = false;
  NodeRecPtr nodePtr;
  nodePtr.i = node_id;
  ptrCheckGuard(nodePtr, MAX_NDB_NODES, nodeRec);
  if (!locked) {
    globalTransporterRegistry.lockMultiTransporters();
  }
  if (c_connectedNodes.get(node_id) && nodePtr.p->phase == ZRUNNING) {
    jam();
    DEB_MULTI_TRP(("Multi socket setup for node %u is active", node_id));
    ret_val = true;
  }
  if (!locked) {
    globalTransporterRegistry.unlockMultiTransporters();
  }
  return ret_val;
}

void Qmgr::execFREEZE_THREAD_CONF(Signal *signal) {
  FreezeThreadConf *conf = (FreezeThreadConf *)&signal->theData[0];
  Uint32 node_id = conf->nodeId;
  NodeRecPtr nodePtr;
  nodePtr.i = node_id;
  ptrCheckGuard(nodePtr, MAX_NDB_NODES, nodeRec);
  CRASH_INSERTION(957);
  if (is_multi_socket_setup_active(node_id, false)) {
    jam();
    nodePtr.p->m_is_freeze_thread_completed = true;
    DEB_MULTI_TRP(("Freeze block threads for node %u completed", node_id));
    if (ERROR_INSERTED(985)) {
      NdbSleep_MilliSleep(1500);
    }
    check_switch_completed(signal, node_id);
  } else {
    jam();
    DEB_MULTI_TRP(("2:Node %u failed when freezing threads", node_id));
  }
}

void Qmgr::execACTIVATE_TRP_REQ(Signal *signal) {
  /**
   * Receiving this signal implies that node sending it is still
   * seen as being up and running.
   */
  jamEntry();
  CRASH_INSERTION(958);
  ActivateTrpReq *req = (ActivateTrpReq *)&signal->theData[0];
  Uint32 node_id = req->nodeId;
  Uint32 num_trps = req->numTrps;
  NodeRecPtr nodePtr;
  nodePtr.i = node_id;
  ptrCheckGuard(nodePtr, MAX_NDB_NODES, nodeRec);
  nodePtr.p->m_multi_trp_blockref = req->senderRef;
  nodePtr.p->m_num_activated_trps = num_trps;
  ndbrequire(num_trps == nodePtr.p->m_used_num_multi_trps);

  if (ERROR_INSERTED(977)) {
    NdbSleep_MilliSleep(1500);
  }
  SyncThreadViaReqConf *syncReq =
      (SyncThreadViaReqConf *)signal->getDataPtrSend();
  syncReq->senderRef = reference();
  syncReq->senderData = node_id;
  syncReq->actionType = SyncThreadViaReqConf::FOR_ACTIVATE_TRP_REQ;
  sendSignal(TRPMAN_REF, GSN_SYNC_THREAD_VIA_REQ, signal,
             SyncThreadViaReqConf::SignalLength, JBA);
}

void Qmgr::handle_activate_trp_req(Signal *signal, Uint32 node_id) {
  jam();
  NodeRecPtr nodePtr;
  nodePtr.i = node_id;
  ptrCheckGuard(nodePtr, MAX_NDB_NODES, nodeRec);
  Uint32 num_trps = nodePtr.p->m_num_activated_trps;
  CRASH_INSERTION(959);
  nodePtr.p->m_num_activated_trps = 0;
  DEB_MULTI_TRP(("Activate receive in multi trp for node %u, from ref: %x",
                 node_id, nodePtr.p->m_multi_trp_blockref));
  globalTransporterRegistry.lockMultiTransporters();
  Multi_Transporter *multi_trp =
      globalTransporterRegistry.get_node_multi_transporter(node_id);
  if (is_multi_socket_setup_active(node_id, true)) {
    jam();
    Transporter *t;
    ndbrequire(num_trps > 1);
    for (Uint32 i = 0; i < num_trps; i++)
    {
      if (multi_trp->get_num_inactive_transporters() == num_trps)
      {
        jam();
        t = multi_trp->get_inactive_transporter(i);
      } else {
        jam();
        t = multi_trp->get_active_transporter(i);
        ndbrequire(multi_trp->get_num_active_transporters() == num_trps);
      }
      Uint32 trp_id = t->getTransporterIndex();
      ActivateTrpReq *act_trp_req =
          CAST_PTR(ActivateTrpReq, signal->getDataPtrSend());
      act_trp_req->nodeId = node_id;
      act_trp_req->trpId = trp_id;
      act_trp_req->numTrps = num_trps;
      act_trp_req->senderRef = reference();
      sendSignal(TRPMAN_REF, GSN_ACTIVATE_TRP_REQ, signal,
                 ActivateTrpReq::SignalLength, JBB);
      if (ERROR_INSERTED(986)) {
        NdbSleep_MilliSleep(500);
      }
    }
  }
  globalTransporterRegistry.unlockMultiTransporters();
}

void Qmgr::execACTIVATE_TRP_CONF(Signal *signal) {
  jamEntry();
  ActivateTrpConf *conf = (ActivateTrpConf *)&signal->theData[0];
  Uint32 node_id = conf->nodeId;
  BlockReference sender_ref = conf->senderRef;
  NodeRecPtr nodePtr;
  nodePtr.i = node_id;
  ptrCheckGuard(nodePtr, MAX_NDB_NODES, nodeRec);

  DEB_MULTI_TRP(
      ("ACTIVATE_TRP_CONF(QMGR) own node %u about node %u"
       ", ref: %x",
       getOwnNodeId(), node_id, sender_ref));
  if (refToNode(sender_ref) == getOwnNodeId()) {
    if (is_multi_socket_setup_active(node_id, false)) {
      jam();
      CRASH_INSERTION(960);
      nodePtr.p->m_num_activated_trps++;
      if (nodePtr.p->m_num_activated_trps < nodePtr.p->m_used_num_multi_trps) {
        jam();
        return;
      }
      DEB_MULTI_TRP(
          ("Complete activation recv for multi trp node %u,"
           " own node: %u",
           node_id, getOwnNodeId()));
      ndbrequire(nodePtr.p->m_num_activated_trps ==
                 nodePtr.p->m_used_num_multi_trps);
      ActivateTrpConf *conf =
          CAST_PTR(ActivateTrpConf, signal->getDataPtrSend());
      conf->nodeId = getOwnNodeId();
      conf->senderRef = reference();
      BlockReference ref = nodePtr.p->m_multi_trp_blockref;
      nodePtr.p->m_multi_trp_blockref = 0;
      ndbrequire(refToNode(ref) == node_id);
      ndbrequire(refToMain(ref) == QMGR);
      sendSignal(ref, GSN_ACTIVATE_TRP_CONF, signal,
                 ActivateTrpConf::SignalLength, JBB);
      nodePtr.p->m_is_activate_trp_ready_for_me = true;
      if (ERROR_INSERTED(975)) {
        NdbSleep_MilliSleep(1500);
      }
      check_switch_completed(signal, node_id);
    } else {
      jam();
      DEB_MULTI_TRP(("Node %u failed in multi trp activation", node_id));
    }
  } else {
    jam();
    CRASH_INSERTION(952);
    DEB_MULTI_TRP(("Completed activation recv for multi trp node %u", node_id));
    ndbrequire(is_multi_socket_setup_active(node_id, false));
    nodePtr.p->m_is_activate_trp_ready_for_other = true;
    check_switch_completed(signal, node_id);
  }
}

void Qmgr::check_switch_completed(Signal *signal, NodeId node_id) {
  NodeRecPtr nodePtr;
  nodePtr.i = node_id;
  ptrCheckGuard(nodePtr, MAX_NDB_NODES, nodeRec);
  if (!(nodePtr.p->m_is_activate_trp_ready_for_other &&
        nodePtr.p->m_is_activate_trp_ready_for_me &&
        nodePtr.p->m_is_freeze_thread_completed)) {
    jam();
    DEB_MULTI_TRP(("Still waiting for node %u switch to complete", node_id));
    return;
  }

  /**
   * When switch has completed the now 'inactive_transporter' will not be
   * needed any more and is disconnected.
   */
  globalTransporterRegistry.lockMultiTransporters();
  Multi_Transporter *multi_trp =
      globalTransporterRegistry.get_node_multi_transporter(node_id);
  ndbrequire(multi_trp != nullptr);
  Uint32 num_inactive_transporters = multi_trp->get_num_inactive_transporters();
  for (Uint32 i = 0; i < num_inactive_transporters; i++) {
    jam();
    Transporter *tmp_trp = multi_trp->get_inactive_transporter(i);
    TrpId trp_id = tmp_trp->getTransporterIndex();
    globalTransporterRegistry.start_disconnecting(trp_id);
  }
  globalTransporterRegistry.unlockMultiTransporters();
  /**
   * We have now completed the switch to new set of transporters, the
   * old set is inactive and will be put back if the node fails. We
   * are now ready to see if any more nodes require attention.
   */
  if (ERROR_INSERTED(976)) {
    NdbSleep_MilliSleep(1500);
  }
  m_current_switch_multi_trp_node = 0;
  nodePtr.p->m_is_using_multi_trp = true;
  nodePtr.p->m_is_ready_to_switch_trp = false;
  nodePtr.p->m_is_activate_trp_ready_for_me = false;
  nodePtr.p->m_is_activate_trp_ready_for_other = false;
  nodePtr.p->m_is_freeze_thread_completed = false;
  nodePtr.p->m_set_up_multi_trp_started = false;
  g_eventLogger->info("Completed switch to multi trp for node %u", node_id);
  CRASH_INSERTION(953);
  check_more_trp_switch_nodes(signal, false);
}

void
Qmgr::check_more_trp_switch_nodes(Signal* signal, bool node_fail)
{
  if (!check_all_multi_trp_nodes_connected())
  {
    jam();
    /* Still waiting for nodes to complete connect */
    g_eventLogger->info("Still waiting for nodes to complete connect after %s",
                        node_fail ? "node failure" : "completed switch over");
    return;
  }
  NodeId node_id = 0;
  if (select_node_id_for_switch(node_id, false)) {
    jam();
    send_switch_multi_transporter(signal, node_id, false);
    return;
  }
  if (m_initial_set_up_multi_trp_done) {
    jam();
    g_eventLogger->info("Initial setup already done");
    return;
  }
  if (m_get_num_multi_trps_sent != 0) {
    jam();
    g_eventLogger->info("Still waiting for GET_NUM_MULTI_TRP_REQ");
    return;
  }
  bool done = true;
  for (Uint32 node_id = 1; node_id < MAX_NDB_NODES; node_id++) {
    NodeRecPtr nodePtr;
    nodePtr.i = node_id;
    ptrCheckGuard(nodePtr, MAX_NDB_NODES, nodeRec);
    if (nodePtr.p->m_is_in_same_nodegroup &&
        nodePtr.p->phase == ZRUNNING &&
        nodePtr.p->m_set_up_multi_trp_started &&
        nodePtr.p->m_used_num_multi_trps > 1)
    {
      if (!nodePtr.p->m_is_using_multi_trp)
      {
        jam();
        g_eventLogger->info("Node %u isn't done with multi trp setup yet",
                            nodePtr.i);
        done = false;
      }
    }
  }
  if (done) {
    jam();
    g_eventLogger->info("Initial setup of multi trp now done");
    m_initial_set_up_multi_trp_done = true;
    sendSignal(m_ref_set_up_multi_trp_req, GSN_SET_UP_MULTI_TRP_CONF, signal, 1,
               JBB);
  }
  else
  {
    g_eventLogger->info("Not done with setup of multi trp yet");
    jam();
  }
}

void Qmgr::check_no_multi_trp(Signal *signal, NodeId node_id) {
  NodeRecPtr nodePtr;
  nodePtr.i = node_id;
  ptrCheckGuard(nodePtr, MAX_NDB_NODES, nodeRec);
  if (nodePtr.p->m_is_get_num_multi_trp_active) {
    jam();
    dec_get_num_multi_trps_sent(nodePtr.i);
  }
  DEB_MULTI_TRP(("check_no_multi_trp for node %u", node_id));
  if (node_id == m_current_switch_multi_trp_node) {
    jam();
    m_current_switch_multi_trp_node = 0;
    check_more_trp_switch_nodes(signal, true);
  }
}

bool Qmgr::check_all_multi_trp_nodes_connected() {
  /**
   * Wait for all neighbour nodes to connect all multi transporters
   * before proceeding with the next phase where we start switching
   * to multi transporter setup.
   */
  NodeRecPtr nodePtr;
  for (nodePtr.i = 1; nodePtr.i < MAX_NDB_NODES; nodePtr.i++) {
    ptrAss(nodePtr, nodeRec);
    if (nodePtr.p->phase == ZRUNNING && nodePtr.p->m_is_in_same_nodegroup &&
        (nodePtr.p->m_is_preparing_switch_trp ||
         nodePtr.p->m_is_get_num_multi_trp_active)) {
      /* Neighbour node preparing switch */
      jam();
      jamLine(Uint16(nodePtr.i));
      if (!nodePtr.p->m_is_multi_trp_setup) {
        jam();
        /* Still waiting for connections of this node to complete */
        return false;
      }
    }
  }
  jam();
  /* All nodes to connect are done */
  return true;
}

bool Qmgr::select_node_id_for_switch(NodeId &node_id, bool check_found) {
  NodeId max_node_id = 0;
  NodeRecPtr nodePtr;
  for (nodePtr.i = 1; nodePtr.i < MAX_NDB_NODES; nodePtr.i++) {
    ptrAss(nodePtr, nodeRec);
    if (nodePtr.p->phase == ZRUNNING && nodePtr.p->m_is_in_same_nodegroup &&
        nodePtr.p->m_is_preparing_switch_trp &&
        nodePtr.p->m_is_multi_trp_setup) {
      if (nodePtr.i > max_node_id) {
        jam();
        jamLine(Uint16(nodePtr.i));
        max_node_id = nodePtr.i;
      }
    }
  }
  ndbrequire((!check_found) || (max_node_id != 0));
  if (m_current_switch_multi_trp_node != 0) {
    jam();
    return false;
  }
  if (max_node_id < getOwnNodeId()) {
    jam();
    return false;
  }
  node_id = max_node_id;
  nodePtr.i = max_node_id;
  ptrCheckGuard(nodePtr, MAX_NDB_NODES, nodeRec);
  ndbrequire(!nodePtr.p->m_is_ready_to_switch_trp);
  jam();
  return true;
}
