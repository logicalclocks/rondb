/*
   Copyright (c) 2003, 2026, Oracle and/or its affiliates.
   Copyright (c) 2024, 2026, Hopsworks and/or its affiliates.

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

#include <ndb_global.h>
#include <cstring>
#include "openssl/ssl.h"
#include "util/require.h"

#include "ConfigManager.hpp"
#include "Defragger.hpp"
#include "MgmtSrvr.hpp"
#include "Services.hpp"
#include "ndb_mgmd_error.h"

#include <GlobalSignalNumbers.h>
#include <NdbSleep.h>
#include <kernel_types.h>
#include <ndb_version.h>
#include <DebuggerNames.hpp>
#include <EventLogger.hpp>
#include <NdbApiSignal.hpp>
#include <NdbOut.hpp>
#include <OwnProcessInfo.hpp>
#include <logger/ConsoleLogHandler.hpp>
#include <logger/FileLogHandler.hpp>
#include <logger/SysLogHandler.hpp>
#include <portlib/NdbDir.hpp>

#include <signaldata/DictTabInfo.hpp>
#include <signaldata/AlterDatabase.hpp>
#include <signaldata/CreateDatabase.hpp>
#include <signaldata/CreateTable.hpp>
#include <signaldata/DropDatabase.hpp>
#include <signaldata/DropTable.hpp>
#include <signaldata/GetTabInfo.hpp>
#include <signaldata/QueryDatabase.hpp>
#include <signaldata/AllocNodeId.hpp>
#include <signaldata/ApiVersion.hpp>
#include <signaldata/BackupSignalData.hpp>
#include <signaldata/CreateNodegroup.hpp>
#include <signaldata/DropNodegroup.hpp>
#include <signaldata/DumpStateOrd.hpp>
#include <signaldata/EventReport.hpp>
#include <signaldata/EventSubscribeReq.hpp>
#include <signaldata/FsOpenReq.hpp>
#include <signaldata/GetConfig.hpp>
#include <signaldata/NFCompleteRep.hpp>
#include <signaldata/NodeFailRep.hpp>
#include <signaldata/ResumeReq.hpp>
#include <signaldata/SchemaTrans.hpp>
#include <signaldata/StartOrd.hpp>
#include <signaldata/Sync.hpp>
#include <signaldata/Activate.hpp>
#include <signaldata/SetHostname.hpp>
#include <signaldata/TamperOrd.hpp>
#include <signaldata/TestOrd.hpp>
#include "NdbTCP.h"
#include "portlib/ndb_openssl_version.h"
#include "portlib/ndb_sockaddr.h"
#include <signaldata/SetDomainId.hpp>
#include <signaldata/SetConfigParam.hpp>

#include <NdbConfig.h>
#include <SocketServer.hpp>

#include <ndberror.h>
#include <NdbAutoPtr.hpp>
#include <NdbDir.hpp>

#include <mgmapi.h>
#include <mgmapi_config_parameters.h>
#include <mgmapi_configuration.hpp>

#include <SignalSender.hpp>

#include <LogBuffer.hpp>

/**
 * NODE_FAILREP handling
 *
 * The management server never sees a NODE_FAILREP in the form the data
 * node sent it. Qmgr addresses the signal to the API node's ClusterMgr,
 * which decodes whichever wire form arrived (a section holding the packed
 * NdbNodeBitmask, or one of the legacy inline layouts) and re-broadcasts
 * the failed nodes to its clients, including the SignalSenders used here,
 * as NodeFailRep::SignalLength words plus exactly one section holding a
 * packed NodeBitmask (see ClusterMgr::execNODE_FAILREP). ClusterMgr also
 * generates the signal itself, in the same form, for API and MGM nodes it
 * detects as gone.
 *
 * So the only shape accepted here is: no inline mask (getNodeMaskLength()
 * == 0) and one section. The section buffer holds exactly ptr[0].sz words,
 * the packed length of the sender's mask, so that is the only valid scan
 * bound: never derive the length from the buffer contents, since
 * NodeBitmask::getPackedLengthInWords(ptr) would read NodeBitmask::Size
 * words from a buffer that only holds ptr[0].sz of them.
 */
static const Uint32 *node_failrep_mask(const NdbApiSignal &header,
                                       const LinearSectionPtr ptr[],
                                       Uint32 &len) {
  assert(NodeFailRep::getNodeMaskLength(header.getLength()) == 0);
  assert(header.m_noOfSections == 1);
  len = ptr[0].sz;
  return ptr[0].p;
}

/* Is 'nodeId' among the failed nodes reported by 'signal'? */
static bool node_failrep_has_node(const SimpleSignal *signal, NodeId nodeId) {
  Uint32 len;
  const Uint32 *nbm = node_failrep_mask(signal->header, signal->ptr, len);
  return BitmaskImpl::safe_get(len, nbm, nodeId);
}

/**
 * Copy the failed nodes reported by 'signal' into 'mask'. A mask shorter
 * than the received one (NdbNodeBitmask, when only data nodes matter)
 * keeps the node ids that fit and drops the rest. Words not covered by
 * the received mask are cleared.
 */
template <unsigned size>
static void node_failrep_get_mask(const SimpleSignal *signal,
                                  BitmaskPOD<size> &mask) {
  Uint32 len;
  const Uint32 *nbm = node_failrep_mask(signal->header, signal->ptr, len);
  const Uint32 words = (len < size) ? len : size;
  BitmaskImpl::assign(words, mask.rep.data, nbm);
  for (Uint32 i = words; i < size; i++) mask.rep.data[i] = 0;
}

int g_errorInsert = 0;
#define ERROR_INSERTED(x) (g_errorInsert == x)

#define INIT_SIGNAL_SENDER(ss, nodeId)           \
  SignalSender ss(theFacade);                    \
  ss.lock(); /* lock will be released on exit */ \
  {                                              \
    int result = okToSendTo(nodeId, true);       \
    if (result != 0) {                           \
      return result;                             \
    }                                            \
  }

#if 0
#define DEBUG_FPRINTF(arglist) do { fprintf arglist ; } while (0)
#else
#define DEBUG_FPRINTF(a)
#endif

static constexpr bool openssl_version_ok =
    (OPENSSL_VERSION_NUMBER >= NDB_TLS_MINIMUM_OPENSSL);

void *MgmtSrvr::logLevelThread_C(void *m) {
  MgmtSrvr *mgm = (MgmtSrvr *)m;
  mgm->logLevelThreadRun();
  return 0;
}

#ifdef NOT_USED
static NdbOut &operator<<(NdbOut &out, const LogLevel &ll) {
  out << "[LogLevel: ";
  for (size_t i = 0; i < LogLevel::LOGLEVEL_CATEGORIES; i++)
    out << ll.getLogLevel((LogLevel::EventCategory)i) << " ";
  out << "]";
  return out;
}
#endif

void MgmtSrvr::logLevelThreadRun() {
  while (!_isStopThread) {
    Vector<NodeId> failed_started_nodes;
    Vector<EventSubscribeReq> failed_log_level_requests;

    /**
     * Handle started nodes
     */
    m_started_nodes.lock();
    if (m_started_nodes.size() > 0) {
      // calculate max log level
      EventSubscribeReq req;
      {
        LogLevel tmp;
        m_event_listner.lock();
        for (int i = m_event_listner.m_clients.size() - 1; i >= 0; i--)
          tmp.set_max(m_event_listner[i].m_logLevel);
        m_event_listner.unlock();
        req.assign(tmp);
      }
      req.blockRef = _ownReference;
      while (m_started_nodes.size() > 0) {
        Uint32 node = m_started_nodes[0];
        m_started_nodes.erase(0, false);
        m_started_nodes.unlock();

        if (setEventReportingLevelImpl(node, req) ||
            push_activate_switches(node)) {
          failed_started_nodes.push_back(node);
        }
        m_started_nodes.lock();
      }
    }
    m_started_nodes.unlock();

    m_log_level_requests.lock();
    while (m_log_level_requests.size() > 0) {
      EventSubscribeReq req = m_log_level_requests[0];
      m_log_level_requests.erase(0, false);
      m_log_level_requests.unlock();

      if (req.blockRef == 0) {
        req.blockRef = _ownReference;
        if (setEventReportingLevelImpl(0, req)) {
          failed_log_level_requests.push_back(req);
        }
      }
      m_log_level_requests.lock();
    }
    m_log_level_requests.unlock();

    if (!ERROR_INSERTED(10000)) m_event_listner.check_listeners();

    Uint32 sleeptime = _logLevelThreadSleep;
    if (failed_started_nodes.size()) {
      m_started_nodes.lock();
      for (Uint32 i = 0; i < failed_started_nodes.size(); i++)
        m_started_nodes.push_back(failed_started_nodes[i], false);
      m_started_nodes.unlock();
      failed_started_nodes.clear();
      sleeptime = 100;
    }

    if (failed_log_level_requests.size()) {
      m_log_level_requests.lock();
      for (Uint32 i = 0; i < failed_log_level_requests.size(); i++)
        m_log_level_requests.push_back(failed_log_level_requests[i], false);
      m_log_level_requests.unlock();
      failed_log_level_requests.clear();
      sleeptime = 100;
    }

    NdbSleep_MilliSleep(sleeptime);
  }
}

static int translateStopRef(Uint32 errCode) {
  switch (errCode) {
    case StopRef::NodeShutdownInProgress:
      return NODE_SHUTDOWN_IN_PROGESS;
      break;
    case StopRef::SystemShutdownInProgress:
      return SYSTEM_SHUTDOWN_IN_PROGRESS;
      break;
    case StopRef::NodeShutdownWouldCauseSystemCrash:
      return NODE_SHUTDOWN_WOULD_CAUSE_SYSTEM_CRASH;
      break;
    case StopRef::UnsupportedNodeShutdown:
      return UNSUPPORTED_NODE_SHUTDOWN;
      break;
    case StopRef::NodeShutdownPermissionTimeout:
      return NODE_SHUTDOWN_PERMISSION_TIMEOUT;
      break;
  }
  return 4999;
}

/*
 * Upper bound on concurrent MGM API sessions.  Each accepted connection
 * gets a dedicated session thread + fd; without a bound, a reconnect
 * storm against a slow or wedged mgmd grows both without limit (>31k
 * threads / 10 GB RSS observed in the field).  When the cap is reached
 * the accept loop simply defers accepting (SocketServer::doRun sleeps
 * and retries), so clients see a delayed connect rather than a dead
 * mgmd.  The value is sized generously: the widest supported clusters
 * use ~2k node ids, and MGM sessions (nodeid allocation, config fetch,
 * transporter handoff, mgm clients) are short-lived.
 */
static constexpr unsigned MAX_MGM_API_SESSIONS = 4096;

/*
 * Upper bound on how long sendSTOP_REQ() waits for the data nodes to
 * confirm a stop.  It is a backstop, not the normal bound: a data node
 * gives up a graceful stop it cannot get permission for within
 * GracefulShutdownTimeout and answers STOP_REF, so this only fires when
 * a node stops answering altogether.  Without it the MgmApiSession
 * thread waits forever, never returns to its command loop and so never
 * notices the client hanging up -- the session is never reaped and
 * every later stop or restart command blocks behind it.
 *
 * Sized above any legitimate wait (the call waits for the node to
 * actually go down, which includes its LCP/GCP work) but below the MGM
 * client's own 300 s budget for stop and restart commands, so the
 * client gets a real error rather than its own timeout.
 */
static constexpr Uint32 MAX_STOP_REQ_WAIT_MS = 240000;

MgmtSrvr::MgmtSrvr(const MgmtOpts &opts)
    : m_opts(opts),
      _blockNumber(0),
      _ownNodeId(0),
      m_port(0),
      m_socket_server(MAX_MGM_API_SESSIONS),
      m_local_config(NULL),
      _ownReference(0),
      m_config_manager(NULL),
      m_tls_search_path(opts.tls_search_path),
      m_client_tls_req(opts.mgm_tls),
      m_need_restart(false),
      theFacade(NULL),
      _isStopThread(false),
      _logLevelThreadSleep(500),
      m_event_listner(this),
      m_master_node(0),
      _logLevelThread(NULL),
      m_version_string(ndbGetOwnVersionString()) {
  DBUG_ENTER("MgmtSrvr::MgmtSrvr");

  m_local_config_mutex = NdbMutex_Create();
  m_reserved_nodes_mutex = NdbMutex_Create();
  m_activate_switch_mutex = NdbMutex_Create();
  if (!m_local_config_mutex || !m_reserved_nodes_mutex ||
      !m_activate_switch_mutex) {
    g_eventLogger->error("Failed to create MgmtSrvr mutexes");
    require(false);
  }

  /* Init node arrays */
  for (Uint32 i = 0; i < ABS_MAX_NODES; i++) {
    nodeTypes[i] = (enum ndb_mgm_node_type) - 1;
    clear_connect_address_cache(i);
  }

  /* Setup clusterlog as client[0] in m_event_listner */
  {
    Ndb_mgmd_event_service::Event_listener se;
    for (size_t t = 0; t < LogLevel::LOGLEVEL_CATEGORIES; t++) {
      se.m_logLevel.setLogLevel((LogLevel::EventCategory)t, 7);
    }
    se.m_logLevel.setLogLevel(LogLevel::llError, 15);
    se.m_logLevel.setLogLevel(LogLevel::llConnection, 8);
    se.m_logLevel.setLogLevel(LogLevel::llBackup, 15);
    m_event_listner.m_clients.push_back(se);
    m_event_listner.m_logLevel = se.m_logLevel;
  }

  DBUG_VOID_RETURN;
}

/*
  check_configdir

  Make sure configdir exist and try to create it if not

*/

const char *MgmtSrvr::check_configdir() const {
  if (m_opts.configdir && strcmp(m_opts.configdir, MYSQLCLUSTERDIR) != 0) {
    // Specified on command line
    if (access(m_opts.configdir, F_OK)) {
      g_eventLogger->error(
          "Directory '%s' specified with --configdir "
          "does not exist. Either create it or pass "
          "the path to an already existing directory.",
          m_opts.configdir);
      return NULL;
    }
    return m_opts.configdir;
  } else {
    // Compiled in path MYSQLCLUSTERDIR
    if (access(MYSQLCLUSTERDIR, F_OK)) {
      g_eventLogger->info(
          "The default config directory '%s' "
          "does not exist. Trying to create it...",
          MYSQLCLUSTERDIR);

      if (!NdbDir::create(MYSQLCLUSTERDIR) || access(MYSQLCLUSTERDIR, F_OK)) {
        g_eventLogger->error(
            "Could not create directory '%s'. "
            "Either create it manually or "
            "specify a different directory with "
            "--configdir=<path>",
            MYSQLCLUSTERDIR);
        return NULL;
      }

      g_eventLogger->info("Sucessfully created config directory");
    }
    return MYSQLCLUSTERDIR;
  }
}

bool MgmtSrvr::init() {
  DBUG_ENTER("MgmtSrvr::init");

  const char *configdir;

  if (!m_opts.config_cache) {
    g_eventLogger->info(
        "Skipping check of config directory since "
        "config cache is disabled.");
    configdir = NULL;
  } else {
    if (!(configdir = check_configdir())) DBUG_RETURN(false);
  }

  if (!(m_config_manager = new ConfigManager(m_opts, configdir))) {
    g_eventLogger->error("Failed to create ConfigManager");
    DBUG_RETURN(false);
  }

  if (m_config_manager->add_config_change_subscriber(this) < 0) {
    g_eventLogger->error("Failed to add MgmtSrvr as config change subscriber");
    DBUG_RETURN(false);
  }

  if (!m_config_manager->init()) {
    DBUG_RETURN(false);
  }

  /* 'config_changed' should have been called from 'init' */
  require(m_local_config != 0);

  if (m_opts.print_full_config) {
    print_config();
    DBUG_RETURN(false);
  }

  assert(_ownNodeId);

  if (!is_node_active())
  {
    g_eventLogger->error("Failed to start MgmtSrvr as node is deactivated");
    DBUG_RETURN(false);
  }

  theFacade = new TransporterFacade(0, nullptr);
  if (theFacade == 0) {
    g_eventLogger->error("Could not create TransporterFacade.");
    DBUG_RETURN(false);
  }

  DBUG_RETURN(true);
}

bool
MgmtSrvr::is_node_active()
{
  ConfigIter iter(m_local_config, CFG_SECTION_NODE);
  require(iter.find(CFG_NODE_ID, _ownNodeId) == 0);

  unsigned is_active = 1;
  iter.get(CFG_NODE_ACTIVE, &is_active);
  return (bool)is_active;
}

bool MgmtSrvr::wait_until_arbitrator() {
  DBUG_ENTER("MgmtSrvr::wait_until_arbitrator");

  /* This mgmd's own ArbitrationRank: 0 means it cannot be arbitrator. */
  unsigned rank = 0;
  {
    ConfigIter iter(m_local_config, CFG_SECTION_NODE);
    require(iter.find(CFG_NODE_ID, _ownNodeId) == 0);
    iter.get(CFG_NODE_ARBIT_RANK, &rank);
  }
  if (rank == 0) {
    DBUG_RETURN(true);
  }

  /*
   * DB-section parameters (cluster-wide).  Read from the first DB
   * section found; all DB sections carry the same values.
   */
  unsigned arbitMethod = ARBIT_METHOD_DEFAULT;
  unsigned rankWait = 60000;
  {
    ConfigIter iter(m_local_config, CFG_SECTION_NODE);
    for (iter.first(); iter.valid(); iter.next()) {
      unsigned type = 0;
      if (iter.get(CFG_TYPE_OF_SECTION, &type) != 0) continue;
      if (type != NODE_TYPE_DB) continue;
      iter.get(CFG_DB_ARBIT_METHOD, &arbitMethod);
      iter.get(CFG_DB_ARBIT_RANK_WAIT, &rankWait);
      break;
    }
  }

  if (arbitMethod != ARBIT_METHOD_DEFAULT) {
    /* Disabled / WaitExternal: no arbit thread to wait for. */
    DBUG_RETURN(true);
  }
  if (rankWait == 0) {
    /* Feature disabled by config. */
    DBUG_RETURN(true);
  }

  g_eventLogger->info(
      "Waiting up to %u ms to become arbitrator before opening MGM client "
      "port",
      rankWait);

  /*
   * Single wait loop with two early-exit paths:
   *
   *   - Cold-start detection: if no data node has connected within
   *     kColdStartMs there is nothing to wait for; this happens when
   *     the mgmd is started before any ndbd process, e.g. in the
   *     k8s/helm boot sequence.  Skipping avoids the long pointless
   *     wait the user reported.
   *
   *   - Upgrade short-wait: if a connected data node lacks the
   *     ArbitrationRankWait code path, it will pick a rank-2
   *     arbitrator immediately regardless of the new wait, so cap
   *     the wait at kUpgradeWait ms.
   *
   *   - Success path: ArbitMgr entered the started state and sent
   *     ARBIT_STARTCONF back to Qmgr.
   *
   *   - Timeout fallback: open the MGM client port after rankWait ms
   *     even if nothing else happened.  Logged as a warning.
   *
   * kColdStartMs is generous enough that the transporter has time
   * to re-establish to existing data nodes on a warm restart (where
   * a "Shutdown complete" message is typically followed within ~1 s
   * by reconnection attempts from the data nodes).
   */
  const Uint32 kColdStartMs = 3000;
  const Uint32 kUpgradeWait = 2000;
  Uint32 effectiveWait = rankWait;
  bool upgrade_logged = false;
  bool db_seen = false;

  const NDB_TICKS start = NdbTick_getCurrentTicks();
  while (true) {
    if (theFacade != nullptr && theFacade->ext_isArbitratorActive()) {
      g_eventLogger->info("Became arbitrator, opening MGM client port");
      DBUG_RETURN(true);
    }
    if (!db_seen && theFacade != nullptr &&
        theFacade->ext_hasConnectedDbNode()) {
      db_seen = true;
    }
    if (!upgrade_logged && effectiveWait > kUpgradeWait &&
        theFacade != nullptr && theFacade->ext_hasUnsupportedDbNode()) {
      effectiveWait = kUpgradeWait;
      upgrade_logged = true;
      g_eventLogger->info(
          "Detected data node without ArbitrationRankWait support, "
          "shortening arbitrator wait to %u ms",
          kUpgradeWait);
    }
    const NDB_TICKS now = NdbTick_getCurrentTicks();
    const Uint64 elapsed = NdbTick_Elapsed(start, now).milliSec();
    if (!db_seen && elapsed >= kColdStartMs) {
      g_eventLogger->info(
          "No data nodes connected within %u ms, treating as cold start "
          "and skipping arbitrator wait",
          kColdStartMs);
      DBUG_RETURN(true);
    }
    if (elapsed >= effectiveWait) {
      g_eventLogger->warning(
          "Did not become arbitrator within %u ms, opening MGM client port "
          "anyway",
          effectiveWait);
      DBUG_RETURN(true);
    }
    NdbSleep_MilliSleep(100);
  }
}

bool MgmtSrvr::start_transporter(const Config *config) {
  DBUG_ENTER("MgmtSrvr::start_transporter");

  assert(_blockNumber == 0);  // Blocknumber shouldn't been allocated yet

  /*
    Register ourself at TransporterFacade to be able to receive signals
    and to be notified when a database process has died.
  */
  Uint32 res;
  if ((res = open(theFacade)) == 0) {
    g_eventLogger->error("Failed to open block in TransporterFacade");
    theFacade->stop_instance();
    delete theFacade;
    theFacade = 0;
    DBUG_RETURN(false);
  }
  _blockNumber = refToBlock(res);
  assert(_blockNumber > 0);

  /**
   * Need to call ->open() prior to actually starting TF
   */
  m_config_manager->set_facade(theFacade);

  int r = theFacade->start_instance(_ownNodeId, config->m_configuration,
                                    require_cert());
  if (r < 0) {
    require(r != -2); /* TLS certificate required but not found */
    g_eventLogger->error("Failed to start transporter");
    delete theFacade;
    theFacade = 0;
    DBUG_RETURN(false);
  }

  _ownReference = numberToRef(_blockNumber, _ownNodeId);

  /*
    set api reg req frequency quite high:

    100 ms interval to make sure we have fairly up-to-date
    info from the nodes.  This to make sure that this info
    is not dependent on heartbeat settings in the
    configuration
  */
  theFacade->ext_set_max_api_reg_req_interval(100);

  DBUG_RETURN(true);
}

bool MgmtSrvr::get_connection_config(const Config *config) {
  DBUG_ENTER("MgmtSrvr::get_connection_config");

  assert(m_port == 0);
  {
    // Find the portnumber to use for mgm service
    ConfigIter iter(config, CFG_SECTION_NODE);

    if (iter.find(CFG_NODE_ID, _ownNodeId) != 0) {
      g_eventLogger->error("Could not find node %d in config", _ownNodeId);
      DBUG_RETURN(false);
    }

    unsigned type;
    if (iter.get(CFG_TYPE_OF_SECTION, &type) != 0 || type != NODE_TYPE_MGM) {
      g_eventLogger->error("Node %d is not defined as management server",
                           _ownNodeId);
      DBUG_RETURN(false);
    }

    if (iter.get(CFG_MGM_PORT, &m_port) != 0) {
      g_eventLogger->error("PortNumber not defined for node %d", _ownNodeId);
      DBUG_RETURN(false);
    }

    // Find the TLS requirement level
    Uint32 requireCert = 0;
    Uint32 requireTls = 0;

    iter.get(CFG_MGM_REQUIRE_TLS, &requireTls);
    iter.get(CFG_NODE_REQUIRE_CERT, &requireCert);

    if ((requireTls || requireCert) && !openssl_version_ok) {
      g_eventLogger->error(
          "Unsupported OpenSSL 1.0.x. This server does not support TLS.");
      DBUG_RETURN(false);
    }
    m_require_tls = requireTls;
    m_require_cert = requireCert;
  }
  DBUG_RETURN(true);
}

bool MgmtSrvr::start_mgm_service(const Config *config) {
  DBUG_ENTER("MgmtSrvr::start_mgm_service");

  unsigned short port = m_port;
  DBUG_PRINT("info", ("Using port %d", port));
  if (port == 0) {
    g_eventLogger->error(
        "Could not find out which port to use"
        " for management service");
    DBUG_RETURN(false);
  }

  char buf[512];
  char *sockaddr_string =
      Ndb_combine_address_port(buf, sizeof(buf), m_opts.bind_address, port);
  {
    int count = 5;  // no of retries for tryBind

    ndb_sockaddr addr;
    while (Ndb_getAddr(&addr, m_opts.bind_address) == 0) {
      addr.set_port(port);
      if (m_socket_server.tryBind(addr)) break;
      if (--count > 0) {
        NdbSleep_SecSleep(1);
        continue;
      }
      g_eventLogger->error(
          "Unable to bind management service to address %s!\n"
          "Please check if the port is already used,\n"
          "(perhaps a ndb_mgmd is already running),\n"
          "and if you are executing on the correct computer",
          sockaddr_string);
      DBUG_RETURN(false);
    }
  }

  {
    MgmApiService *mapi = new MgmApiService(*this);
    if (mapi == NULL) {
      g_eventLogger->error("Could not allocate MgmApiService");
      DBUG_RETURN(false);
    }

    ndb_sockaddr addr;
    if (m_opts.bind_address && Ndb_getAddr(&addr, m_opts.bind_address)) {
      delete mapi;  // Will be deleted by SocketServer in all other cases
      g_eventLogger->error(
          "Unable to resolve management service address: %s!\n",
          m_opts.bind_address);
      DBUG_RETURN(false);
    }
    addr.set_port(port);
    if (!m_socket_server.setup(mapi, &addr)) {
      delete mapi;  // Will be deleted by SocketServer in all other cases
      g_eventLogger->error(
          "Unable to setup management service port: %s!\n"
          "Please check if the port is already used,\n"
          "(perhaps a ndb_mgmd is already running),\n"
          "and if you are executing on the correct computer",
          sockaddr_string);
      DBUG_RETURN(false);
    }
    port = addr.get_port();

    if (port != m_port) {
      g_eventLogger->error(
          "Couldn't start management service on the "
          "requested port: %d. Got port: %d instead",
          m_port, port);
      DBUG_RETURN(false);
    }
  }
  setOwnProcessInfoPort(port);

  m_socket_server.startServer();

  g_eventLogger->info("Id: %d, Command port: %s", _ownNodeId, sockaddr_string);
  DBUG_RETURN(true);
}

bool MgmtSrvr::start() {
  DBUG_ENTER("MgmtSrvr::start");

  /* Configure TlsKeyManager */
  require(m_tls_search_path);
  theFacade->mgm_configure_tls(m_tls_search_path, m_client_tls_req);

  if (!get_connection_config(m_local_config)) {
    g_eventLogger->error("Shutting down. Failed read config.");
    DBUG_RETURN(false);
  }

  /* Check for required certificate */
  if (require_cert()) {
    TlsKeyManager stubKeyManager;
    stubKeyManager.init(m_tls_search_path, 0, NODE_TYPE_MGM);
    if (!stubKeyManager.ctx()) {
      g_eventLogger->error(
          openssl_version_ok
              ? "This node does not have a valid TLS certificate."
              : "This version of OpenSSL is not supported.");
      DBUG_RETURN(false);
    }
  }

  /* Start transporter */
  if (!start_transporter(m_local_config)) {
    g_eventLogger->error("Failed to start transporter!");
    DBUG_RETURN(false);
  }

  /*
   * Open the MGM service before the arbitrator gate so data nodes can
   * allocate node ids, fetch config, and establish transporter connections.
   * While this flag is set, MgmApiSession rejects ordinary MGM client
   * commands so readiness probes such as `ndb_mgm -e show` still fail until
   * arbitration has settled.
   */
  m_arbitrator_startup_gate_enabled.store(true);

  /* Start mgm service */
  if (!start_mgm_service(m_local_config))
  {
    m_arbitrator_startup_gate_enabled.store(false);
    g_eventLogger->error("Failed to start management service!");
    DBUG_RETURN(false);
  }

  g_eventLogger->info(
      require_tls() ? "This server will require all MGM clients to use TLS"
                    : "Not requiring TLS");

  /* Use local MGM port for TransporterRegistry */
  if (!connect_to_self()) {
    m_arbitrator_startup_gate_enabled.store(false);
    g_eventLogger->error("Failed to connect to ourself!");
    DBUG_RETURN(false);
  }

  /* Start config manager */
  if (!m_config_manager->start()) {
    m_arbitrator_startup_gate_enabled.store(false);
    g_eventLogger->error("Failed to start ConfigManager");
    DBUG_RETURN(false);
  }

  /*
   * Keep ordinary MGM clients gated until the kernel has assigned this mgmd
   * the arbitrator role, or ArbitrationRankWait expires.
   * Keeps `ndb_mgm -e show` (the Helm readiness probe) failing until
   * arbitration is settled, so data nodes that wait on the probe do
   * not race ahead and pick a rank-2 fallback arbitrator.  Always
   * returns true: a timeout here is logged but does not fail startup.
   */
  (void)wait_until_arbitrator();
  m_arbitrator_startup_gate_enabled.store(false);

  /* Loglevel thread */
  assert(_isStopThread == false);
  _logLevelThread = NdbThread_Create(logLevelThread_C, (void **)this,
                                     0,  // default stack size
                                     "MgmtSrvr_Loglevel", NDB_THREAD_PRIO_LOW);

  DBUG_RETURN(true);
}

void MgmtSrvr::configure_eventlogger(const BaseString &logdestination) const {
  // Close old log handlers before creating the new
  g_eventLogger->close();

  Vector<BaseString> logdestinations;
  logdestination.split(logdestinations, ";");

  for (unsigned i = 0; i < logdestinations.size(); i++) {
    // Extract type(everything left of colon)
    Vector<BaseString> v_type_params;
    logdestinations[i].split(v_type_params, ":", 2);
    BaseString type(v_type_params[0]);

    // Extract params(everything right of colon)
    BaseString params;
    if (v_type_params.size() >= 2) params = v_type_params[1];

    LogHandler *handler = nullptr;
    if (type == "FILE") {
      char *default_file_name = NdbConfig_ClusterLogFileName(_ownNodeId);
      handler = new FileLogHandler(default_file_name);
      free(default_file_name);
    } else if (type == "CONSOLE") {
      handler = new ConsoleLogHandler();
    }
#ifndef _WIN32
    else if (type == "SYSLOG") {
      handler = new SysLogHandler();
    }
#endif
    if (handler == NULL) {
      ndbout_c("INTERNAL ERROR: Could not create log handler for: '%s'",
               logdestinations[i].c_str());
      continue;
    }

    if (!handler->parseParams(params)) {
      ndbout_c(
          "Failed to parse parameters for log handler: '%s', error: %d '%s'",
          logdestinations[i].c_str(), handler->getErrorCode(),
          handler->getErrorStr());
      delete handler;
      continue;
    }

    if (!g_eventLogger->addHandler(handler)) {
      ndbout_c("INTERNAL ERROR: Could not add %s log handler",
               handler->handler_type());
      g_eventLogger->error("INTERNAL ERROR: Could not add %s log handler",
                           handler->handler_type());
      delete handler;
      continue;
    }
  }
  g_eventLogger->startAsync();
}

void MgmtSrvr::setClusterLog(const Config *config) {
  assert(_ownNodeId);

  ConfigIter iter(config, CFG_SECTION_NODE);
  require(iter.find(CFG_NODE_ID, _ownNodeId) == 0);

  // Update DataDir from config
  const char *datadir;
  require(iter.get(CFG_NODE_DATADIR, &datadir) == 0);
  NdbConfig_SetPath(datadir);

  const char *pidfile_dir = nullptr;
  if (iter.get(CFG_NODE_PIDFILE_DIR, &pidfile_dir) == 0)
  {
    NdbConfig_SetPidfilePath(pidfile_dir);
    g_eventLogger->debug("Using Directory: %s for pid file", pidfile_dir);
  }

  errno = 0;
  if (NdbDir::chdir(NdbConfig_get_path(NULL)) != 0)
  {
    g_eventLogger->warning("Cannot change directory to '%s', error: %d",
                           NdbConfig_get_path(NULL), errno);
    // Ignore error
  }

  // Get log destination from config
  BaseString logdest;
  const char *value;
  if (iter.get(CFG_LOG_DESTINATION, &value) == 0) {
    logdest.assign(value);
  }

  bool logdest_configured = true;
  if (logdest.length() == 0 || logdest == "") {
    // No LogDestination set, use default settings
    char *clusterLog = NdbConfig_ClusterLogFileName(_ownNodeId);
    logdest.assfmt("FILE:filename=%s,maxsize=1000000,maxfiles=6", clusterLog);
    free(clusterLog);
    logdest_configured = false;
  }

  configure_eventlogger(logdest);

  if (logdest_configured == false && m_opts.non_interactive) {
    g_eventLogger->createConsoleHandler();
  }

#ifdef _WIN32
  /* Output to Windows event log */
  g_eventLogger->createEventLogHandler("RonDB Management Server");
#endif

  if (m_opts.verbose) g_eventLogger->enable(Logger::LL_DEBUG);
}

void MgmtSrvr::config_changed(NodeId node_id, const Config *new_config) {
  DBUG_ENTER("MgmtSrvr::config_changed");

  {
    Guard g(m_local_config_mutex);

    // Don't allow nodeid to change, once it's been set
    require(_ownNodeId == 0 || _ownNodeId == node_id);

    _ownNodeId = node_id;

    if (m_local_config) delete m_local_config;

    m_local_config = new Config(new_config);  // Copy
    require(m_local_config != 0);

    /* Rebuild node arrays */
    ConfigIter iter(m_local_config, CFG_SECTION_NODE);
    for (Uint32 i = 0; i < ABS_MAX_NODES; i++) {
      clear_connect_address_cache(i);

      if (iter.first()) continue;

      if (iter.find(CFG_NODE_ID, i) == 0) {
        unsigned type;
        require(iter.get(CFG_TYPE_OF_SECTION, &type) == 0);

        switch (type) {
          case NODE_TYPE_DB:
            nodeTypes[i] = NDB_MGM_NODE_TYPE_NDB;
            break;
          case NODE_TYPE_API:
            nodeTypes[i] = NDB_MGM_NODE_TYPE_API;
            break;
          case NODE_TYPE_MGM:
            nodeTypes[i] = NDB_MGM_NODE_TYPE_MGM;
            break;
          default:
            break;
        }
      } else {
        nodeTypes[i] = (enum ndb_mgm_node_type) - 1;
      }
    }

    // Setup cluster log
    setClusterLog(m_local_config);
  }

  /**
   * Reconfigure the transporters and ClusterMgr without holding
   * m_local_config_mutex. TransporterFacade::configure() takes the
   * ClusterMgr lock (a trp_client lock); change_config() and
   * alloc_node_id_req() take m_local_config_mutex while holding a
   * SignalSender lock, and the poll owner delivering to ClusterMgr may
   * for_each() a signal to every client. Holding m_local_config_mutex
   * here would close that cycle. The new configuration is owned by the
   * ConfigManager, which holds its own mutex for the duration of this
   * call, so it can be used directly.
   */
  if (theFacade) {
    if (!theFacade->configure(node_id, new_config->m_configuration)) {
      g_eventLogger->warning(
          "Could not reconfigure everything online, "
          "this node need a restart");
      m_need_restart = true;
    }
  }

  DBUG_VOID_RETURN;
}

bool MgmtSrvr::get_packed_config(ndb_mgm_node_type node_type, BaseString &buf64,
                                 BaseString &error, bool v2, Uint32 node_id) {
  return m_config_manager->get_packed_config(node_type, &buf64, error, v2,
                                             node_id);
}

bool MgmtSrvr::get_packed_config_from_node(NodeId nodeId, BaseString &buf64,
                                           BaseString &error,
                                           bool v2_requester) {
  DBUG_ENTER("get_packed_config_from_node");

  if (nodeId >= ABS_MAX_NODES) {
    error.assfmt("Nodeid %d is greater than max nodeid %d. ", nodeId,
                 ABS_MAX_NODES);
    DBUG_RETURN(false);
  }

  if (getNodeType(nodeId) == NDB_MGM_NODE_TYPE_UNKNOWN) {
    error.assfmt("Nodeid %d does not exist. ", nodeId);
    DBUG_RETURN(false);
  }

  if (getNodeType(nodeId) != NDB_MGM_NODE_TYPE_NDB) {
    error.assfmt("Node %d is not a data node. ", nodeId);
    DBUG_RETURN(false);
  }

  trp_node node = getNodeInfo(nodeId);

  if (!node.m_alive) {
    error.assfmt("Data node %d is not alive. ", nodeId);
    DBUG_RETURN(false);
  }

  const Uint32 version = node.m_info.m_version;
  bool v2_data_node = ndb_config_version_v2(version);
  INIT_SIGNAL_SENDER(ss, nodeId);

  SimpleSignal ssig;
  GetConfigReq *req = CAST_PTR(GetConfigReq, ssig.getDataPtrSend());
  req->senderRef = ss.getOwnRef();
  req->nodeId = nodeId;

  g_eventLogger->debug("Sending GET_CONFIG_REQ to %d", nodeId);

  ssig.set(ss, TestOrd::TraceAPI, CMVMI, GSN_GET_CONFIG_REQ,
           GetConfigReq::SignalLength);
  if ((ss.sendSignal(nodeId, &ssig)) != SEND_OK) {
    DBUG_RETURN(false);
  }

  Defragger defragger;
  while (true) {
    SimpleSignal *signal = ss.waitFor();
    int gsn = signal->readSignalNumber();

    switch (gsn) {
      case GSN_GET_CONFIG_CONF: {
        if (refToNode(signal->header.theSendersBlockRef) != nodeId) {
          error.assfmt(
              "Internal Error: Reply from wrong node %d, expected from %d. ",
              refToNode(signal->header.theSendersBlockRef), nodeId);
          DBUG_RETURN(false);
        }

        const GetConfigConf *const conf =
            CAST_CONSTPTR(GetConfigConf, signal->getDataPtr());

        if (signal->header.m_noOfSections != 1) {
          error.assfmt(
              "Internal Error: Wrong number of sections %d received, expected "
              "%d. ",
              signal->header.m_noOfSections, 1);
          DBUG_RETURN(false);
        }

        if (defragger.defragment(signal)) {
          ConfigValuesFactory cf;
          if (v2_data_node)
            require(cf.unpack_v2(signal->ptr[0].p, conf->configLength));
          else
            require(cf.unpack_v1(signal->ptr[0].p, conf->configLength));

          Config received_config(cf.getConfigValues());
          bool ret;
          if (v2_requester)
            ret = received_config.pack64_v2(buf64);
          else
            ret = received_config.pack64_v1(buf64);
          if (!ret) {
            error.assign("Failed to pack64");
            DBUG_RETURN(false);
          }
          DBUG_RETURN(true);
        }
        // wait until all fragments are received
        continue;
      }

      case GSN_GET_CONFIG_REF: {
        if (refToNode(ssig.header.theSendersBlockRef) != nodeId) {
          error.assfmt(
              "Internal Error: Reply from wrong node %d, expected from %d. ",
              refToNode(signal->header.theSendersBlockRef), nodeId);
          DBUG_RETURN(false);
        }
        const GetConfigRef *const ref =
            CAST_CONSTPTR(GetConfigRef, signal->getDataPtr());
        error.assfmt(
            "Error in retrieving config from node %d: Internal error: %d",
            nodeId, ref->error);

        DBUG_RETURN(false);
      }

      case GSN_NF_COMPLETEREP: {
        const NFCompleteRep *rep =
            CAST_CONSTPTR(NFCompleteRep, signal->getDataPtr());
        if (rep->failedNodeId == nodeId) {
          error.assfmt("Node %d is not available", nodeId);
          DBUG_RETURN(false);
        }
        continue;
      }

      case GSN_NODE_FAILREP: {
        // Wait until GSN_NF_COMPLETEREP is received.
        continue;
      }

      case GSN_API_REGCONF:
      case GSN_TAKE_OVERTCCONF:
      case GSN_CONNECT_REP:
        // Ignore
        continue;

      default:
        report_unknown_signal(signal);
        DBUG_RETURN(false);
    }
  }
  // Should never come here
  require(false);
  DBUG_RETURN(false);
}

NodeId MgmtSrvr::get_max_node_id() {
  return m_config_manager->get_max_node_id();
}
MgmtSrvr::~MgmtSrvr() {
  /* Stop log level thread */
  void *res = 0;
  _isStopThread = true;

  if (_logLevelThread != NULL) {
    NdbThread_WaitFor(_logLevelThread, &res);
    NdbThread_Destroy(&_logLevelThread);
  }

  /* Stop mgm service, don't allow new connections */
  m_socket_server.stopServer();

  /* Stop all active session */
  if (!m_socket_server.stopSessions(true, 2 * MgmApiSession::SOCKET_TIMEOUT)) {
    g_eventLogger->error(
        "Failed to wait for all sessions to stop, "
        "continuing with shutdown anyway.");
  }

  /* Stop config manager */
  if (m_config_manager != 0) {
    m_config_manager->stop();
    delete m_config_manager;
    m_config_manager = 0;
  }
  /* Stop async log thread */
  g_eventLogger->stopAsync();

  this->close();  // close trp_client before stopping TransporterFacade

  // Stop transporter
  if (theFacade != 0) {
    theFacade->stop_instance();
    delete theFacade;
    theFacade = 0;
  }

  delete m_local_config;

  NdbMutex_Destroy(m_local_config_mutex);
  NdbMutex_Destroy(m_reserved_nodes_mutex);
  NdbMutex_Destroy(m_activate_switch_mutex);
}

//****************************************************************************
//****************************************************************************

int MgmtSrvr::okToSendTo(NodeId nodeId, bool unCond) 
{
  if (nodeId == 0 || getNodeType(nodeId) != NDB_MGM_NODE_TYPE_NDB)
  {
    return WRONG_PROCESS_TYPE;
  }
  // Check if we have contact with it
  if(unCond)
  {
    if (getNodeInfo(nodeId).is_confirmed())
    {
      DEBUG_FPRINTF((stderr, "okSendTo:is_confirmed(%u)", nodeId));
      return 0;
    }
  }
  else if (getNodeInfo(nodeId).m_alive == true)
  {
    return 0;
  }
  return NO_CONTACT_WITH_PROCESS;
}

void MgmtSrvr::report_unknown_signal(SimpleSignal *signal) {
  signal->print();
  g_eventLogger->error(
      "Unknown signal received. SignalNumber: "
      "%i from (%d, 0x%x)",
      signal->readSignalNumber(), refToNode(signal->header.theSendersBlockRef),
      refToBlock(signal->header.theSendersBlockRef));
  assert(false);
}

/*****************************************************************************
 * Starting and stopping database nodes
 ****************************************************************************/

int 
MgmtSrvr::sendSTART_ORD(int nodeId)
{
  INIT_SIGNAL_SENDER(ss,nodeId);

  g_eventLogger->info("Send START_ORD to node %u", nodeId);
  SimpleSignal ssig;
  StartOrd *const startOrd = CAST_PTR(StartOrd, ssig.getDataPtrSend());
  ssig.set(ss, TestOrd::TraceAPI, CMVMI, GSN_START_ORD, StartOrd::SignalLength);
  startOrd->restartInfo = 0;

  return ss.sendSignal(nodeId, &ssig) == SEND_OK ? 0 : SEND_OR_RECEIVE_FAILED;
}

/*****************************************************************************
 * Version handling
 *****************************************************************************/

void MgmtSrvr::status_api(int nodeId, ndb_mgm_node_status &node_status,
                          Uint32 &version, Uint32 &mysql_version,
                          const char **address, char *addr_buf,
                          size_t addr_buf_size, bool &is_single_user) {
  assert(getNodeType(nodeId) == NDB_MGM_NODE_TYPE_API);
  assert(version == 0 && mysql_version == 0);

  if (sendVersionReq(nodeId, version, mysql_version, address, addr_buf,
                     addr_buf_size, is_single_user) != 0) {
    // Couldn't get version from any NDB node.
    assert(version == 0);
    node_status = NDB_MGM_NODE_STATUS_UNKNOWN;
    return;
  }

  if (version) {
    assert(mysql_version);
    node_status = NDB_MGM_NODE_STATUS_CONNECTED;
  } else {
    assert(mysql_version == 0);
    node_status = NDB_MGM_NODE_STATUS_NO_CONTACT;
  }
  return;
}

int MgmtSrvr::sendVersionReq(int v_nodeId, Uint32 &version,
                             Uint32 &mysql_version, const char **address,
                             char *addr_buf, size_t addr_buf_size,
                             bool &is_single_user) {
  SignalSender ss(theFacade);
  ss.lock();

  SimpleSignal ssig;
  ApiVersionReq *req = CAST_PTR(ApiVersionReq, ssig.getDataPtrSend());
  req->senderRef = ss.getOwnRef();
  req->nodeId = v_nodeId;
  ssig.set(ss, TestOrd::TraceAPI, QMGR, GSN_API_VERSION_REQ,
           ApiVersionReq::SignalLength);

  NodeId nodeId = 0;
  bool do_send = true;
  while (true) {
    if (do_send) {
      nodeId = ss.get_an_alive_node();
      if (nodeId == 0) {
        return NO_CONTACT_WITH_DB_NODES;
      }

      if (ss.sendSignal(nodeId, &ssig) != SEND_OK) {
        return SEND_OR_RECEIVE_FAILED;
      }

      do_send = false;
    }

    SimpleSignal *signal = ss.waitFor();

    switch (signal->readSignalNumber()) {
      case GSN_API_VERSION_CONF: {
        const ApiVersionConf *const conf =
            CAST_CONSTPTR(ApiVersionConf, signal->getDataPtr());

        assert((int)conf->nodeId == v_nodeId);

        version = conf->version;
        mysql_version = conf->mysql_version;
        if (signal->getLength() <= ApiVersionConf::SignalLengthIPv4) {
          ndb_sockaddr in((const in_addr *)&conf->m_inet_addr, 0);
          *address = Ndb_inet_ntop(&in, addr_buf, addr_buf_size);
        } else {
          ndb_sockaddr in((const in6_addr *)&conf->m_inet6_addr, 0);
          *address = Ndb_inet_ntop(&in, addr_buf, addr_buf_size);
        }
        is_single_user = false;
        if (signal->getLength() >
            ApiVersionConf::SignalLengthWithoutSingleUser) {
          // New nodes will return info about single user
          is_single_user = conf->isSingleUser;
        }
        return 0;
      }

      case GSN_NF_COMPLETEREP: {
        const NFCompleteRep *const rep =
            CAST_CONSTPTR(NFCompleteRep, signal->getDataPtr());
        if (rep->failedNodeId == nodeId)
          do_send = true;  // retry with other node
        continue;
      }

      case GSN_NODE_FAILREP: {
        if (node_failrep_has_node(signal, nodeId)) {
          do_send = true;  // retry with other node
        }
        continue;
      }
      case GSN_API_REGCONF:
      case GSN_TAKE_OVERTCCONF:
      case GSN_CONNECT_REP:
        // Ignore
        continue;
      default:
        report_unknown_signal(signal);
        return SEND_OR_RECEIVE_FAILED;
    }
  }

  // Should never come here
  require(false);
  return -1;
}


int MgmtSrvr::sendStopMgmd(NodeId nodeId,
			   bool abort,
			   bool stop,
			   bool restart,
			   bool nostart,
			   bool initialStart,
                           bool isShutdown)
{
  const char* hostname;
  Uint32 port;
  BaseString connect_string;

  {
    Guard g(m_local_config_mutex);
    {
      if (isShutdown)
      {
        NodeBitmask active_nodes;
        m_local_config->get_nodemask(active_nodes);
        if (!active_nodes.get(nodeId))
        {
          /* The node is deactivated, no need to shut it down */
          return 0;
        }
      }
      ConfigIter iter(m_local_config, CFG_SECTION_NODE);

      if (iter.first()) return SEND_OR_RECEIVE_FAILED;
      if (iter.find(CFG_NODE_ID, nodeId)) return SEND_OR_RECEIVE_FAILED;
      if (iter.get(CFG_NODE_HOST, &hostname)) return SEND_OR_RECEIVE_FAILED;
    }
    {
      ConfigIter iter(m_local_config, CFG_SECTION_NODE);

      if (iter.first()) return SEND_OR_RECEIVE_FAILED;
      if (iter.find(CFG_NODE_ID, nodeId)) return SEND_OR_RECEIVE_FAILED;
      if (iter.get(CFG_MGM_PORT, &port)) return SEND_OR_RECEIVE_FAILED;
    }
    if (strlen(hostname) == 0) return SEND_OR_RECEIVE_FAILED;
  }
  connect_string.assfmt("%s %u", hostname, port);

  DBUG_PRINT("info", ("connect string: %s", connect_string.c_str()));

  NdbMgmHandle h = ndb_mgm_create_handle();
  if (h && connect_string.length() > 0) {
    ndb_mgm_set_connectstring(h, connect_string.c_str());
    ndb_mgm_set_ssl_ctx(h, tlsKeyManager()->ctx());
    if (ndb_mgm_connect_tls(h, 1, 0, 0, m_client_tls_req)) {
      DBUG_PRINT("info", ("failed ndb_mgm_connect"));
      ndb_mgm_destroy_handle(&h);
      return SEND_OR_RECEIVE_FAILED;
    }
    if (!restart) {
      int nodes[1];
      nodes[0] = (int)nodeId;
      if (ndb_mgm_stop(h, 1, nodes) < 0) {
        ndb_mgm_destroy_handle(&h);
        return SEND_OR_RECEIVE_FAILED;
      }
    } else {
      int nodes[1];
      nodes[0] = (int)nodeId;
      if (ndb_mgm_restart2(h, 1, nodes, initialStart, nostart, abort) < 0) {
        ndb_mgm_destroy_handle(&h);
        return SEND_OR_RECEIVE_FAILED;
      }
    }
  }
  ndb_mgm_destroy_handle(&h);

  return 0;
}

int
MgmtSrvr::set_location_domain_id_request(
  int changeNodeId,
  const int new_location_domain_id)
{
  DBUG_ENTER("MgmtSrvr::set_location_domain_id_request");
  DBUG_PRINT("enter", ("Set location domain id:  %u for node %d",
             new_location_domain_id, changeNodeId));

  SignalSender ss(theFacade);
  SimpleSignal ssig;
  ss.lock(); // lock will be released on exit
  SetDomainIdReq* const setDomainIdReq = CAST_PTR(SetDomainIdReq,
                                                  ssig.getDataPtrSend());
  ssig.set(ss,
           TestOrd::TraceAPI,
           CMVMI,
           GSN_SET_DOMAIN_ID_REQ,
           SetDomainIdReq::SignalLength);
  setDomainIdReq->senderId = 0;
  setDomainIdReq->senderRef = ss.getOwnRef();
  setDomainIdReq->changeNodeId = Uint32(changeNodeId);
  setDomainIdReq->locationDomainId = Uint32(new_location_domain_id);

  if (!check_node_support_set_location_domain_id())
  {
    DBUG_RETURN(FAILED_SET_DOMAIN_ID_REQUEST);
  }
  // send the signals
  int failed = 0;
  NodeBitmask nodes;
  {
    NodeId nodeId = 0;
    while(getNextNodeId(&nodeId, NDB_MGM_NODE_TYPE_NDB))
    {
      if (okToSendTo(nodeId, true) == 0)
      {
        SendStatus result = ss.sendSignal(nodeId, &ssig);
        if (result == SEND_OK)
          nodes.set(nodeId);
        else
          failed++;
      }
    }
  }
  if (nodes.isclear() && failed > 0)
  {
    DBUG_RETURN(SEND_OR_RECEIVE_FAILED);
  }
  int error_code = 0;
  while (!nodes.isclear())
  {
    SimpleSignal *signal = ss.waitFor();
    int gsn = signal->readSignalNumber();
    switch (gsn) {
    case GSN_SET_DOMAIN_ID_REF:
    {
      const SetDomainIdRef* setDomainIdRef =
        CAST_CONSTPTR(SetDomainIdRef, signal->getDataPtr());
      assert(setDomainIdRef->changeNodeId == Uint32(changeNodeId));
      assert(setDomainIdRef->senderId <= nodes.max_size());
      NodeId senderNodeId = refToNode(setDomainIdRef->senderRef);
      nodes.clear(senderNodeId);
      error_code = FAILED_SET_DOMAIN_ID_REQUEST;
      break;
    }
    case GSN_SET_DOMAIN_ID_CONF:
    {
      const SetDomainIdConf* setDomainIdConf =
        CAST_CONSTPTR(SetDomainIdConf, signal->getDataPtr());
      assert(setDomainIdConf->changeNodeId == Uint32(changeNodeId));
      assert(setDomainIdConf->senderId <= nodes.max_size());
      NodeId senderNodeId = refToNode(setDomainIdConf->senderRef);
      nodes.clear(senderNodeId);
      break;
    }
    case GSN_NF_COMPLETEREP:
    {
      const NFCompleteRep * rep = CAST_CONSTPTR(NFCompleteRep,
                                                signal->getDataPtr());
      if (rep->failedNodeId <= nodes.max_size())
        nodes.clear(rep->failedNodeId); // clear the failed node
      break;
    }
    case GSN_NODE_FAILREP:
    {
      NodeBitmask mask;
      node_failrep_get_mask(signal, mask);
      nodes.bitANDC(mask);
      break;
    }
    case GSN_API_REGCONF:
    case GSN_TAKE_OVERTCCONF:
    case GSN_CONNECT_REP:
      continue;
    default:
      report_unknown_signal(signal);
      DBUG_RETURN(SEND_OR_RECEIVE_FAILED);
    }
  }
  DBUG_RETURN(error_code);
}

int
MgmtSrvr::set_config_param_request(
  int nodeId,
  Uint32 configKey,
  Uint64 configValue)
{
  DBUG_ENTER("MgmtSrvr::set_config_param_request");
  DBUG_PRINT("enter", ("Set config param: key=%u value=%llu for node %d",
             configKey, configValue, nodeId));

  SignalSender ss(theFacade);
  SimpleSignal ssig;
  ss.lock(); // lock will be released on exit
  SetConfigParamReq* const req = CAST_PTR(SetConfigParamReq,
                                          ssig.getDataPtrSend());
  ssig.set(ss,
           TestOrd::TraceAPI,
           CMVMI,
           GSN_SET_CONFIG_PARAM_REQ,
           SetConfigParamReq::SignalLength);
  req->senderRef = ss.getOwnRef();
  req->configParamKey = configKey;
  req->configParamValueHigh = Uint32(configValue >> 32);
  req->configParamValueLow = Uint32(configValue & 0xFFFFFFFF);

  // send the signals
  int failed = 0;
  NodeBitmask nodes;
  {
    NodeId targetNodeId = 0;
    while(getNextNodeId(&targetNodeId, NDB_MGM_NODE_TYPE_NDB))
    {
      if (nodeId != 0 && (int)targetNodeId != nodeId)
      {
        // Skip nodes that don't match the target
        continue;
      }
      if (okToSendTo(targetNodeId, true) == 0)
      {
        SendStatus result = ss.sendSignal(targetNodeId, &ssig);
        if (result == SEND_OK)
          nodes.set(targetNodeId);
        else
          failed++;
      }
    }
  }
  if (nodes.isclear() && failed > 0)
  {
    DBUG_RETURN(SEND_OR_RECEIVE_FAILED);
  }
  int error_code = 0;
  while (!nodes.isclear())
  {
    SimpleSignal *signal = ss.waitFor();
    int gsn = signal->readSignalNumber();
    switch (gsn) {
    case GSN_SET_CONFIG_PARAM_REF:
    {
      const SetConfigParamRef* ref =
        CAST_CONSTPTR(SetConfigParamRef, signal->getDataPtr());
      NodeId senderNodeId = refToNode(ref->senderRef);
      nodes.clear(senderNodeId);
      error_code = FAILED_SET_CONFIG_PARAM_REQUEST;
      break;
    }
    case GSN_SET_CONFIG_PARAM_CONF:
    {
      const SetConfigParamConf* conf =
        CAST_CONSTPTR(SetConfigParamConf, signal->getDataPtr());
      NodeId senderNodeId = refToNode(conf->senderRef);
      nodes.clear(senderNodeId);
      break;
    }
    case GSN_NF_COMPLETEREP:
    {
      const NFCompleteRep * rep = CAST_CONSTPTR(NFCompleteRep,
                                                signal->getDataPtr());
      if (rep->failedNodeId <= nodes.max_size())
        nodes.clear(rep->failedNodeId); // clear the failed node
      break;
    }
    case GSN_NODE_FAILREP:
    {
      NodeBitmask mask;
      node_failrep_get_mask(signal, mask);
      nodes.bitANDC(mask);
      break;
    }
    case GSN_API_REGCONF:
    case GSN_TAKE_OVERTCCONF:
    case GSN_CONNECT_REP:
      continue;
    default:
      report_unknown_signal(signal);
      DBUG_RETURN(SEND_OR_RECEIVE_FAILED);
    }
  }
  DBUG_RETURN(error_code);
}

/**
 * The switches that "set rate limits active" and "set quotas active" set.
 * missing is the value of a data node section without the key, as in a
 * configuration saved by an mgmd older than ActivateQuotas: the default of
 * the parameter, which the data node takes then.
 */
static const struct ActivateSwitch {
  Uint32 key;
  const char *name;
  Uint32 missing;
  bool (*supported)(Uint32 version);
} activate_switches[] = {
    {CFG_DB_ACTIVATE_RATE_LIMITS, "ActivateRateLimits", 0,
     ndbd_support_rate_limits_active},
    {CFG_DB_ACTIVATE_QUOTAS, "ActivateQuotas", 1, ndbd_support_quotas_active},
};

static const ActivateSwitch &find_activate_switch(Uint32 key) {
  for (const ActivateSwitch &sw : activate_switches) {
    if (sw.key == key) return sw;
  }
  require(false);
  return activate_switches[0];
}

int MgmtSrvr::set_activate_switch(Uint32 key, Uint32 active, bool &saved,
                                  BaseString &msg) {
  Guard switch_guard(m_activate_switch_mutex);
  saved = false;
  Config *new_config;
  {
    Guard g(m_local_config_mutex);
    new_config = new Config(m_local_config);
    ConfigIter iter(new_config, CFG_SECTION_NODE);
    for (; iter.valid(); iter.next()) {
      Uint32 type;
      require(iter.get(CFG_TYPE_OF_SECTION, &type) == 0);
      if (type != NODE_TYPE_DB) continue;
      ConfigValues::Iterator i2(new_config->m_configuration->m_config_values,
                                iter.m_config);
      // Adds the key to a section that lacks it.
      require(i2.set(key, active));
    }
  }
  // Not under m_local_config_mutex: change_config takes the SignalSender
  // lock and then that mutex.
  const bool changed = change_config(*new_config, msg);
  delete new_config;
  if (!changed) {
    msg.trim();
    return CONFIG_CHANGE_FAILED;
  }
  saved = true;
  if (ERROR_INSERTED(10008)) {
    /* Test (ndb_rate_limits_active_restart): another set arrives between
     * this set's save and its apply. Cleared, so it delays one set. */
    g_errorInsert = 0;
    NdbSleep_SecSleep(3);
  }
  NodeBitmask not_applied;
  const int error = apply_activate_switch(key, 0, active, not_applied);
  if (error != 0) {
    msg.assfmt("Not applied on data node(s) %s",
               BaseString::getPrettyText(not_applied).c_str());
  }
  return error;
}

int MgmtSrvr::apply_activate_switch(Uint32 key, NodeId only_node,
                                    Uint32 active, NodeBitmask &not_applied) {
  const ActivateSwitch &sw = find_activate_switch(key);
  SignalSender ss(theFacade);
  SimpleSignal ssig;
  ss.lock();  // released on exit
  SetConfigParamReq *const req =
      CAST_PTR(SetConfigParamReq, ssig.getDataPtrSend());
  ssig.set(ss, TestOrd::TraceAPI, CMVMI, GSN_SET_CONFIG_PARAM_REQ,
           SetConfigParamReq::SignalLength);
  req->senderRef = ss.getOwnRef();
  req->configParamKey = key;
  req->configParamValueHigh = 0;
  req->configParamValueLow = active;

  NodeBitmask waiting;
  NodeId nodeId = 0;
  while (getNextNodeId(&nodeId, NDB_MGM_NODE_TYPE_NDB)) {
    if (only_node != 0 && nodeId != only_node) continue;
    const trp_node node = ss.getNodeInfo(nodeId);
    if (!node.is_connected()) continue;
    if (!node.is_confirmed() || !sw.supported(node.m_info.m_version) ||
        ss.sendSignal(nodeId, &ssig) != SEND_OK) {
      not_applied.set(nodeId);
      continue;
    }
    waiting.set(nodeId);
  }
  while (!waiting.isclear()) {
    SimpleSignal *signal = ss.waitFor();
    switch (signal->readSignalNumber()) {
      case GSN_SET_CONFIG_PARAM_CONF: {
        const SetConfigParamConf *conf =
            CAST_CONSTPTR(SetConfigParamConf, signal->getDataPtr());
        waiting.clear(refToNode(conf->senderRef));
        break;
      }
      case GSN_SET_CONFIG_PARAM_REF: {
        const SetConfigParamRef *ref =
            CAST_CONSTPTR(SetConfigParamRef, signal->getDataPtr());
        const NodeId refusing = refToNode(ref->senderRef);
        waiting.clear(refusing);
        not_applied.set(refusing);
        break;
      }
      case GSN_NF_COMPLETEREP: {
        const NFCompleteRep *rep =
            CAST_CONSTPTR(NFCompleteRep, signal->getDataPtr());
        const NodeId failed = rep->failedNodeId;
        if (failed < waiting.max_size() && waiting.get(failed)) {
          waiting.clear(failed);
          not_applied.set(failed);
        }
        break;
      }
      case GSN_NODE_FAILREP: {
        NodeBitmask failed;
        node_failrep_get_mask(signal, failed);
        failed.bitAND(waiting);
        not_applied.bitOR(failed);
        waiting.bitANDC(failed);
        break;
      }
      case GSN_API_REGCONF:
      case GSN_TAKE_OVERTCCONF:
      case GSN_CONNECT_REP:
        break;
      default:
        report_unknown_signal(signal);
        not_applied.bitOR(waiting);
        return FAILED_SET_CONFIG_PARAM_REQUEST;
    }
  }
  return not_applied.isclear() ? 0 : FAILED_SET_CONFIG_PARAM_REQUEST;
}

int MgmtSrvr::push_activate_switches(NodeId nodeId) {
  Guard switch_guard(m_activate_switch_mutex);
  const trp_node node = getNodeInfo(nodeId);
  /* A started data node reconnects when an mgmd restarts; it keeps the
   * values it runs with until a set or its own restart. */
  if (node.m_state.startLevel >= NodeState::SL_STARTED) {
    return 0;
  }
  for (const ActivateSwitch &sw : activate_switches) {
    if (!sw.supported(node.m_info.m_version)) continue;
    Uint32 active = sw.missing;
    {
      Guard g(m_local_config_mutex);
      ConfigIter iter(m_local_config, CFG_SECTION_NODE);
      if (iter.find(CFG_NODE_ID, nodeId) != 0) return 0;
      iter.get(sw.key, &active);
    }
    NodeBitmask not_applied;
    if (apply_activate_switch(sw.key, nodeId, active, not_applied) != 0) {
      return -1;
    }
    g_eventLogger->info("Sent %s=%u to data node %u, which is starting",
                        sw.name, active, nodeId);
  }
  return 0;
}

Uint32 MgmtSrvr::get_activate_switch(Uint32 key) {
  const ActivateSwitch &sw = find_activate_switch(key);
  Guard g(m_local_config_mutex);
  ConfigIter iter(m_local_config, CFG_SECTION_NODE);
  for (; iter.valid(); iter.next()) {
    Uint32 type;
    require(iter.get(CFG_TYPE_OF_SECTION, &type) == 0);
    if (type != NODE_TYPE_DB) continue;
    Uint32 active = sw.missing;
    iter.get(key, &active);
    if (active) return 1;
  }
  return 0;
}

int
MgmtSrvr::set_hostname_request(int nodeId, const char *new_hostname)
{
  DBUG_ENTER("MgmtSrvr::set_hostname_request");
  DBUG_PRINT("enter", ("set_hostname node %d", nodeId));

  SignalSender ss(theFacade);
  SimpleSignal ssig;
  ss.lock(); // lock will be released on exit
  SetHostnameReq* const setHostnameReq = CAST_PTR(SetHostnameReq,
                                            ssig.getDataPtrSend());
  union
  {
    char hostname_buf[256];
    Uint32 hostname_buf32[64];
  };
  memset(&hostname_buf[0], 0, 256);
  strncpy(hostname_buf, new_hostname, 255);
  Uint32 hostname_len = strlen(&hostname_buf[0]);

  ssig.ptr[0].p = &hostname_buf32[0];
  ssig.ptr[0].sz = (hostname_len + 3) / 4;
  ssig.header.m_noOfSections = 1;

  setHostnameReq->senderRef = ss.getOwnRef();
  setHostnameReq->changeNodeId = Uint32(nodeId);

  if (!check_node_support_activate())
  {
    DBUG_RETURN(FAILED_SET_HOSTNAME_REQUEST);
  }
  theFacade->set_hostname(nodeId, &hostname_buf[0]);
  g_eventLogger->info("SET HOSTNAME of Node %u to %s",
                      nodeId,
                      &hostname_buf[0]);
  // send the signals
  int failed = 0;
  NodeBitmask nodes;
  {
    NodeId nodeId = 0;
    while(getNextNodeId(&nodeId, NDB_MGM_NODE_TYPE_NDB))
    {
      if (okToSendTo(nodeId, true) == 0)
      {
        int result = ss.sendFragmentedSignal(nodeId,
                                             ssig,
                                             CMVMI,
                                             GSN_SET_HOSTNAME_REQ,
                                             SetHostnameReq::SignalLength);
        if (result == SEND_OK)
          nodes.set(nodeId);
        else
          failed++;
      }
    }
  }
  if (nodes.isclear() && failed > 0)
  {
    DBUG_RETURN(SEND_OR_RECEIVE_FAILED);
  }
  int error_code = 0;
  while (!nodes.isclear())
  {
    SimpleSignal *signal = ss.waitFor();
    int gsn = signal->readSignalNumber();
    switch (gsn) {
    case GSN_SET_HOSTNAME_REF:
    {
      const SetHostnameRef* setHostnameRef = CAST_CONSTPTR(SetHostnameRef,
                                                       signal->getDataPtr());
      assert(setHostnameRef->changeNodeId == Uint32(nodeId));
      assert(setHostnameRef->senderNodeId <= nodes.max_size());
      nodes.clear(setHostnameRef->senderNodeId);
      error_code = FAILED_SET_HOSTNAME_REQUEST;
      break;
    }
    case GSN_SET_HOSTNAME_CONF:
    {
      const SetHostnameConf* setHostnameConf = CAST_CONSTPTR(SetHostnameConf,
                                                       signal->getDataPtr());
      assert(setHostnameConf->changeNodeId == Uint32(nodeId));
      assert(setHostnameConf->senderNodeId <= nodes.max_size());
      nodes.clear(setHostnameConf->senderNodeId);
      break;
    }
    case GSN_NF_COMPLETEREP:
    {
      const NFCompleteRep * rep = CAST_CONSTPTR(NFCompleteRep,
                                                signal->getDataPtr());
      if (rep->failedNodeId <= nodes.max_size())
        nodes.clear(rep->failedNodeId); // clear the failed node
      break;
    }
    case GSN_NODE_FAILREP:
    {
      NodeBitmask mask;
      node_failrep_get_mask(signal, mask);
      nodes.bitANDC(mask);
      break;
    }
    case GSN_API_REGCONF:
    case GSN_TAKE_OVERTCCONF:
    case GSN_CONNECT_REP:
      continue;
    default:
      report_unknown_signal(signal);
      DBUG_RETURN(SEND_OR_RECEIVE_FAILED);
    }
  }
  DBUG_RETURN(error_code);
}

NodeId
MgmtSrvr::get_mgm_nodeid_request()
{
  DBUG_ENTER("MgmtSrvr::get_mgm_nodeid_request");
  SignalSender ss(theFacade);
  BlockReference ref = ss.getOwnRef();
  NodeId node_id = refToNode(ref);
  DBUG_RETURN(node_id);
}

bool
MgmtSrvr::check_node_support_activate()
{
  NodeId nodeId = 0;
  while(getNextNodeId(&nodeId, NDB_MGM_NODE_TYPE_NDB))
  {
    if (okToSendTo(nodeId, true) == 0)
    {
      Uint32 version = getNodeInfo(nodeId).m_info.m_version;
      if (!ndbd_support_activate(version))
      {
        return false;
      }
    }
  }
  return true;
}

bool
MgmtSrvr::check_node_support_set_location_domain_id()
{
  NodeId nodeId = 0;
  while(getNextNodeId(&nodeId, NDB_MGM_NODE_TYPE_NDB))
  {
    if (okToSendTo(nodeId, true) == 0)
    {
      Uint32 version = getNodeInfo(nodeId).m_info.m_version;
      if (!ndbd_support_set_location_domain_id(version))
      {
        return false;
      }
    }
  }
  return true;
}

int
MgmtSrvr::activate_request(int activateNodeId)
{
  DBUG_ENTER("MgmtSrvr::activate_request");
  DBUG_PRINT("enter", ("activate node %d", activateNodeId));

  SignalSender ss(theFacade);
  SimpleSignal ssig;
  ss.lock(); // lock will be released on exit
  ActivateReq* const activateReq = CAST_PTR(ActivateReq,
                                            ssig.getDataPtrSend());
  ssig.set(ss,
           TestOrd::TraceAPI,
           CMVMI,
           GSN_ACTIVATE_REQ,
           ActivateReq::SignalLength);
  activateReq->senderRef = ss.getOwnRef();
  activateReq->activateNodeId = Uint32(activateNodeId);

  if (!check_node_support_activate())
  {
    DBUG_RETURN(FAILED_ACTIVATE_REQUEST);
  }
  // send the signals
  int failed = 0;
  NodeBitmask nodes;
  {
    NodeId nodeId = 0;
    while(getNextNodeId(&nodeId, NDB_MGM_NODE_TYPE_NDB))
    {
      if (okToSendTo(nodeId, true) == 0)
      {
        SendStatus result = ss.sendSignal(nodeId, &ssig);
        if (result == SEND_OK)
          nodes.set(nodeId);
        else
          failed++;
      }
    }
  }
  if (nodes.isclear() && failed > 0)
  {
    DBUG_RETURN(SEND_OR_RECEIVE_FAILED);
  }
  int error_code = 0;
  while (!nodes.isclear())
  {
    SimpleSignal *signal = ss.waitFor();
    int gsn = signal->readSignalNumber();
    switch (gsn) {
    case GSN_ACTIVATE_REF:
    {
      const ActivateRef* activateRef = CAST_CONSTPTR(ActivateRef,
                                                     signal->getDataPtr());
      assert(activateRef->activateNodeId == Uint32(activateNodeId));
      assert(activateRef->senderNodeId <= nodes.max_size());
      nodes.clear(activateRef->senderNodeId);
      error_code = FAILED_ACTIVATE_REQUEST;
      break;
    }
    case GSN_ACTIVATE_CONF:
    {
      const ActivateConf* activateConf = CAST_CONSTPTR(ActivateConf,
                                                       signal->getDataPtr());
      assert(activateConf->activateNodeId == Uint32(activateNodeId));
      assert(activateConf->senderNodeId <= nodes.max_size());
      nodes.clear(activateConf->senderNodeId);
      break;
    }
    case GSN_NF_COMPLETEREP:
    {
      const NFCompleteRep * rep = CAST_CONSTPTR(NFCompleteRep,
                                                signal->getDataPtr());
      if (rep->failedNodeId <= nodes.max_size())
        nodes.clear(rep->failedNodeId); // clear the failed node
      break;
    }
    case GSN_NODE_FAILREP:
    {
      NodeBitmask mask;
      node_failrep_get_mask(signal, mask);
      nodes.bitANDC(mask);
      break;
    }
    case GSN_API_REGCONF:
    case GSN_TAKE_OVERTCCONF:
    case GSN_CONNECT_REP:
      continue;
    default:
      report_unknown_signal(signal);
      DBUG_RETURN(SEND_OR_RECEIVE_FAILED);
    }
  }
  DBUG_RETURN(error_code);
}

int
MgmtSrvr::deactivate_request(int deactivateNodeId)
{
  DBUG_ENTER("MgmtSrvr::deactivate_request");
  DBUG_PRINT("enter", ("deactivate node %d", deactivateNodeId));

  SignalSender ss(theFacade);
  SimpleSignal ssig;
  ss.lock(); // lock will be released on exit
  DeactivateReq* const deactivateReq = CAST_PTR(DeactivateReq,
                                                ssig.getDataPtrSend());
  ssig.set(ss,
           TestOrd::TraceAPI,
           CMVMI,
           GSN_DEACTIVATE_REQ,
           DeactivateReq::SignalLength);
  deactivateReq->senderRef = ss.getOwnRef();
  deactivateReq->deactivateNodeId = Uint32(deactivateNodeId);

  m_config_manager->set_node_failed(deactivateNodeId);

  if (!check_node_support_activate())
  {
    DBUG_RETURN(FAILED_DEACTIVATE_REQUEST);
  }
  // send the signals
  int failed = 0;
  NodeBitmask nodes;
  {
    NodeId nodeId = 0;
    while(getNextNodeId(&nodeId, NDB_MGM_NODE_TYPE_NDB))
    {
      if (okToSendTo(nodeId, true) == 0)
      {
        SendStatus result = ss.sendSignal(nodeId, &ssig);
        if (result == SEND_OK)
          nodes.set(nodeId);
        else
          failed++;
      }
    }
  }
  if (nodes.isclear() && failed > 0)
  {
    DBUG_RETURN(SEND_OR_RECEIVE_FAILED);
  }
  int error_code = 0;
  while (!nodes.isclear())
  {
    SimpleSignal *signal = ss.waitFor();
    int gsn = signal->readSignalNumber();
    switch (gsn) {
    case GSN_DEACTIVATE_REF:
    {
      const DeactivateRef* deactivateRef = CAST_CONSTPTR(DeactivateRef,
                                                         signal->getDataPtr());
      assert(deactivateRef->deactivateNodeId == Uint32(deactivateNodeId));
      assert(deactivateRef->senderNodeId <= nodes.max_size());
      nodes.clear(deactivateRef->senderNodeId);
      error_code = FAILED_DEACTIVATE_REQUEST;
      break;
    }
    case GSN_DEACTIVATE_CONF:
    {
      const DeactivateConf* deactivateConf = CAST_CONSTPTR(DeactivateConf,
                                                       signal->getDataPtr());
      assert(deactivateConf->deactivateNodeId == Uint32(deactivateNodeId));
      assert(deactivateConf->senderNodeId <= nodes.max_size());
      nodes.clear(deactivateConf->senderNodeId);
      break;
    }
    case GSN_NF_COMPLETEREP:
    {
      const NFCompleteRep * rep = CAST_CONSTPTR(NFCompleteRep,
                                                signal->getDataPtr());
      if (rep->failedNodeId <= nodes.max_size())
        nodes.clear(rep->failedNodeId); // clear the failed node
      break;
    }
    case GSN_NODE_FAILREP:
    {
      NodeBitmask mask;
      node_failrep_get_mask(signal, mask);
      nodes.bitANDC(mask);
      break;
    }
    case GSN_API_REGCONF:
    case GSN_TAKE_OVERTCCONF:
    case GSN_CONNECT_REP:
      continue;
    default:
      report_unknown_signal(signal);
      DBUG_RETURN(SEND_OR_RECEIVE_FAILED);
    }
  }
  DBUG_RETURN(error_code);
}

/**
 * send STOP_REQ to all DB-nodes
 *   and wait for them to stop or refuse
 *
 */
int MgmtSrvr::sendall_STOP_REQ(NodeBitmask &stoppedNodes, bool abort, bool stop,
                               bool restart, bool nostart, bool initialStart) {
  int error = 0;
  DBUG_ENTER("MgmtSrvr::sendall_STOP_REQ");
  DBUG_PRINT("enter", ("abort: %d  stop: %d  restart: %d  "
                       "nostart: %d  initialStart: %d",
                       abort, stop, restart, nostart, initialStart));

  if (ERROR_INSERTED(10006)) {
    /*
     * This error insert is for Bug #11757421. Error
     * 10006 is used to skip the STOP_REQ call sent by
     * the restart command thus ensuring that the nodes
     * do not start the shut down process.
     */
    DBUG_RETURN(error);
  }

  stoppedNodes.clear();

  SignalSender ss(theFacade);
  ss.lock();  // lock will be released on exit

  SimpleSignal ssig;
  StopReq* const stopReq = CAST_PTR(StopReq, ssig.getDataPtrSend());
  ssig.set(ss, TestOrd::TraceAPI, NDBCNTR, GSN_STOP_REQ,StopReq::SignalLength);

  stopReq->requestInfo = 0;
  stopReq->apiTimeout = 5000;
  stopReq->transactionTimeout = 1000;
  stopReq->readOperationTimeout = 1000;
  stopReq->operationTimeout = 1000;
  stopReq->senderData = 12;
  stopReq->senderRef = ss.getOwnRef();
  stopReq->singleuser = 0;
  StopReq::setSystemStop(stopReq->requestInfo, stop);
  StopReq::setPerformRestart(stopReq->requestInfo, restart);
  StopReq::setStopAbort(stopReq->requestInfo, abort);
  StopReq::setNoStart(stopReq->requestInfo, nostart);
  StopReq::setInitialStart(stopReq->requestInfo, initialStart);

  if (ERROR_INSERTED(10007)) {
    /*
     * This error insert is for Bug #11757421. Error
     * 10007 is used to hard code a value of false to
     * the nostart flag in the signal. This ensures
     * that the nodes do not reach NOT_STARTED state.
     */
    StopReq::setNoStart(stopReq->requestInfo, false);
  }

  // send the signals
  int failed = 0;
  NodeBitmask nodes;
  {
    NodeId nodeId = 0;
    while (getNextNodeId(&nodeId, NDB_MGM_NODE_TYPE_NDB)) {
      if (okToSendTo(nodeId, true) == 0) {
        SendStatus result = ss.sendSignal(nodeId, &ssig);
        if (result == SEND_OK)
          nodes.set(nodeId);
        else
          failed++;
      }
    }
  }

  if (nodes.isclear() && failed > 0) {
    DBUG_RETURN(SEND_OR_RECEIVE_FAILED);
  }

  // now wait for the replies
  while (!nodes.isclear()) {
    SimpleSignal *signal = ss.waitFor();
    int gsn = signal->readSignalNumber();
    switch (gsn) {
      case GSN_STOP_REF: {
        const StopRef *const ref = CAST_CONSTPTR(StopRef, signal->getDataPtr());
        const NodeId nodeId = refToNode(signal->header.theSendersBlockRef);
#ifdef VM_TRACE
        ndbout_c("Node %d refused stop", nodeId);
#endif
        assert(nodes.get(nodeId));
        nodes.clear(nodeId);
        error = translateStopRef(ref->errorCode);
        break;
      }
      case GSN_STOP_CONF: {
        const NodeId nodeId = refToNode(signal->header.theSendersBlockRef);
        assert(nodes.get(nodeId));
        nodes.clear(nodeId);
        break;
      }
      case GSN_NF_COMPLETEREP: {
        const NFCompleteRep *rep =
            CAST_CONSTPTR(NFCompleteRep, signal->getDataPtr());
        if (rep->failedNodeId <= nodes.max_size())
          nodes.clear(rep->failedNodeId);  // clear the failed node

        if (rep->failedNodeId <= stoppedNodes.max_size())
          stoppedNodes.set(rep->failedNodeId);
        break;
      }
      case GSN_NODE_FAILREP: {
        NodeBitmask mask;
        node_failrep_get_mask(signal, mask);
        nodes.bitANDC(mask);
        stoppedNodes.bitOR(mask);
        break;
      }
      case GSN_API_REGCONF:
      case GSN_TAKE_OVERTCCONF:
      case GSN_CONNECT_REP:
        continue;
      default:
        report_unknown_signal(signal);
        DBUG_RETURN(SEND_OR_RECEIVE_FAILED);
    }
  }

  DBUG_RETURN(error);
}

int MgmtSrvr::guess_master_node(SignalSender &ss) {
  NodeId guess = m_master_node;
  /**
   * First check if m_master_node is started
   */
  if (guess != 0) {
    trp_node node = ss.getNodeInfo(guess);
    if (node.m_state.startLevel == NodeState::SL_STARTED) return guess;
  }

  /**
   * Check started nodes based on dynamicId
   */
  Uint32 min = UINT32_MAX;
  NodeId node_id = 0;
  while (getNextNodeId(&node_id, NDB_MGM_NODE_TYPE_NDB)) {
    trp_node node = ss.getNodeInfo(node_id);
    if (node.m_state.dynamicId < min) {
      if (node.m_state.startLevel == NodeState::SL_STARTED) {
        min = node.m_state.dynamicId;
        guess = node_id;
      }
    }
  }
  // found
  if (min < UINT32_MAX) return guess;

  /**
   * Check confirmed nodes based on dynamicId
   */
  node_id = 0;
  while (getNextNodeId(&node_id, NDB_MGM_NODE_TYPE_NDB)) {
    trp_node node = ss.getNodeInfo(node_id);
    if (node.m_state.dynamicId < min) {
      if (node.is_confirmed()) {
        min = node.m_state.dynamicId;
        guess = node_id;
      }
    }
  }
  // found
  if (min < UINT32_MAX) return guess;

  /**
   * Check any connected node
   */
  node_id = 0;
  while (getNextNodeId(&node_id, NDB_MGM_NODE_TYPE_NDB)) {
    trp_node node = ss.getNodeInfo(node_id);
    if (node.is_connected()) {
      return node_id;
    }
  }

  return 0;  // give up
}

/*
 * Common method for handling all STOP_REQ signalling that
 * is used by Stopping, Restarting and Single user commands
 *
 * In the event that we need to stop a mgmd, we create a mgm
 * client connection to that mgmd and stop it that way.
 * This allows us to stop mgm servers when there isn't any real
 * distributed communication up.
 *
 * node_ids.size()==0 means to stop all DB nodes.
 *                    MGM nodes will *NOT* be stopped.
 *
 * If we work out we should be stopping or restarting ourselves,
 * we return <0 in stopSelf for restart, >0 for stop
 * and 0 for do nothing.
 */

int MgmtSrvr::sendSTOP_REQ(const Vector<NodeId> &node_ids,
                           NodeBitmask &stoppedNodes, bool abort, bool stop,
                           bool restart, bool nostart, bool initialStart,
                           int *stopSelf) {
  int error = 0;
  DBUG_ENTER("MgmtSrvr::sendSTOP_REQ");
  DBUG_PRINT("enter",
             ("no of nodes: %d "
              "abort: %d  stop: %d  restart: %d  "
              "nostart: %d  initialStart: %d",
              node_ids.size(), abort, stop, restart, nostart, initialStart));

  if (ERROR_INSERTED(10006)) {
    /*
     * This error insert is for Bug #11757421. Error
     * 10006 is used to skip the STOP_REQ call sent by
     * the restart command thus ensuring that the node
     * does not start the shut down process.
     */
    DBUG_RETURN(error);
  }

  stoppedNodes.clear();
  *stopSelf = 0;

  NodeBitmask ndb_nodes_to_stop;
  NodeBitmask mgm_nodes_to_stop;

  SignalSender ss(theFacade);
  ss.lock();  // lock will be released on exit

  /**
   * First verify arguments
   */
  for (unsigned i = 0; i < node_ids.size(); i++) {
    switch (getNodeType(node_ids[i])) {
      case NDB_MGM_NODE_TYPE_MGM:
        mgm_nodes_to_stop.set(node_ids[i]);
        break;
      case NDB_MGM_NODE_TYPE_NDB:
        ndb_nodes_to_stop.set(node_ids[i]);
        break;
      default:
        DBUG_RETURN(WRONG_PROCESS_TYPE);
    }
  }

  /**
   * Process ndb_mgmd
   */
  for (Uint32 i = mgm_nodes_to_stop.find(0);
       i != mgm_nodes_to_stop.NotFound;
       i = mgm_nodes_to_stop.find(i + 1))
  {
    if (i != getOwnNodeId())
    {
      error= sendStopMgmd(i, abort, stop, restart,
                          nostart, initialStart, false);
      if (error == 0)
      {
        stoppedNodes.set(i);
      }
    } else {
      g_eventLogger->info("Stopping this node");
      *stopSelf = (restart) ? -1 : 1;
      stoppedNodes.set(i);
    }
  }

  /**
   * Process ndbd
   */
  SimpleSignal ssig;
  StopReq *const stopReq = CAST_PTR(StopReq, ssig.getDataPtrSend());
  ssig.set(ss, TestOrd::TraceAPI, NDBCNTR, GSN_STOP_REQ,
           StopReq::SignalLength_v1);

  stopReq->requestInfo = 0;
  stopReq->apiTimeout = 5000;
  stopReq->transactionTimeout = 1000;
  stopReq->readOperationTimeout = 1000;
  stopReq->operationTimeout = 1000;
  stopReq->senderData = 12;
  stopReq->senderRef = ss.getOwnRef();
  stopReq->singleuser = 0;
  StopReq::setSystemStop(stopReq->requestInfo, stop);
  StopReq::setPerformRestart(stopReq->requestInfo, restart);
  StopReq::setStopAbort(stopReq->requestInfo, abort);
  StopReq::setNoStart(stopReq->requestInfo, nostart);
  StopReq::setInitialStart(stopReq->requestInfo, initialStart);

  if (ERROR_INSERTED(10007)) {
    /*
     * This error insert is for Bug #11757421. Error
     * 10007 is used to hard code a value of false to
     * the nostart flag in the signal. This ensures
     * that the node does not reach NOT_STARTED state.
     */
    StopReq::setNoStart(stopReq->requestInfo, false);
  }

  int use_master_node = 0;
  int do_send = 0;
  Uint32 packed_length = 0;
  if (ndb_nodes_to_stop.count() > 1) {
    do_send = 1;
    use_master_node = 1;
    ndb_nodes_to_stop.copyto(NdbNodeBitmask::Size, stopReq->nodes);
    packed_length = ndb_nodes_to_stop.getPackedLengthInWords();
    StopReq::setStopNodes(stopReq->requestInfo, 1);
  } else if (ndb_nodes_to_stop.count() == 1) {
    Uint32 nodeId = ndb_nodes_to_stop.find(0);
    if (okToSendTo(nodeId, true) == 0) {
      if (ndbd_send_node_bitmask_in_section(
              getNodeInfo(nodeId).m_info.m_version)) {
        ssig.ptr[0].p = stopReq->nodes;
        ssig.ptr[0].sz = packed_length;
        ssig.header.m_noOfSections = 1;
        ssig.header.theLength = StopReq::SignalLength;
      } else {
        assert(packed_length <= NdbNodeBitmask48::Size);
        ssig.header.m_noOfSections = 0;
        ssig.header.theLength = StopReq::SignalLength_v1;
      }

      SendStatus result = ss.sendSignal(nodeId, &ssig);
      if (result != SEND_OK) {
        DBUG_RETURN(SEND_OR_RECEIVE_FAILED);
      }
    } else {
      DBUG_RETURN(SEND_OR_RECEIVE_FAILED);
    }
  }

  // now wait for the replies
  Uint32 sendNodeId = ndb_nodes_to_stop.find(0);
  const NDB_TICKS stop_req_start = NdbTick_getCurrentTicks();
  while (!stoppedNodes.contains(ndb_nodes_to_stop)) {
    if (NdbTick_Elapsed(stop_req_start, NdbTick_getCurrentTicks()).milliSec() >
        MAX_STOP_REQ_WAIT_MS) {
      g_eventLogger->warning(
          "Stop of node(s) %s abandoned after %u ms without a conclusive "
          "answer from the data nodes",
          BaseString::getPrettyText(ndb_nodes_to_stop).c_str(),
          MAX_STOP_REQ_WAIT_MS);
      DBUG_RETURN(SEND_OR_RECEIVE_FAILED);
    }

    if (do_send) {
      assert(use_master_node);
      sendNodeId = guess_master_node(ss);
      if (okToSendTo(sendNodeId, true) != 0) {
        DBUG_RETURN(SEND_OR_RECEIVE_FAILED);
      }

      if (ndbd_send_node_bitmask_in_section(
              getNodeInfo(sendNodeId).m_info.m_version)) {
        ssig.ptr[0].p = stopReq->nodes;
        ssig.ptr[0].sz = packed_length;
        ssig.header.m_noOfSections = 1;
        ssig.header.theLength = StopReq::SignalLength;
      } else {
        assert(packed_length <= NdbNodeBitmask48::Size);
        ssig.header.m_noOfSections = 0;
        ssig.header.theLength = StopReq::SignalLength_v1;
      }

      if (ss.sendSignal(sendNodeId, &ssig) != SEND_OK) {
        DBUG_RETURN(SEND_OR_RECEIVE_FAILED);
      }
      do_send = 0;
    }

    /* Wait bounded so the deadline above is always re-checked; nullptr
     * means no signal arrived within this poll window. */
    SimpleSignal *signal = ss.waitFor(1000);
    if (signal == nullptr) continue;

    int gsn = signal->readSignalNumber();
    switch (gsn) {
      case GSN_STOP_REF: {
        const StopRef *const ref = CAST_CONSTPTR(StopRef, signal->getDataPtr());
        const NodeId nodeId = refToNode(signal->header.theSendersBlockRef);
        require(nodeId == sendNodeId);
        if (ref->errorCode == StopRef::MultiNodeShutdownNotMaster) {
          assert(use_master_node);
          m_master_node = ref->masterNodeId;
          do_send = 1;
          continue;
        }
        DBUG_RETURN(translateStopRef(ref->errorCode));
        break;
      }
      case GSN_STOP_CONF: {
#ifdef NOT_USED
        const StopConf *const ref =
            CAST_CONSTPTR(StopConf, signal->getDataPtr());
#endif
        const NodeId nodeId = refToNode(signal->header.theSendersBlockRef);
        require(nodeId == sendNodeId);
        stoppedNodes.bitOR(ndb_nodes_to_stop);
        break;
      }
      case GSN_NF_COMPLETEREP: {
        const NFCompleteRep *const rep =
            CAST_CONSTPTR(NFCompleteRep, signal->getDataPtr());
        if (rep->failedNodeId <= stoppedNodes.max_size())
          stoppedNodes.set(rep->failedNodeId);
        break;
      }
      case GSN_NODE_FAILREP: {
        NodeBitmask mask;
        node_failrep_get_mask(signal, mask);
        stoppedNodes.bitOR(mask);
        break;
      }
      case GSN_API_REGCONF:
      case GSN_TAKE_OVERTCCONF:
      case GSN_CONNECT_REP:
        continue;
      default:
        report_unknown_signal(signal);
        DBUG_RETURN(SEND_OR_RECEIVE_FAILED);
    }
  }
  if (error && *stopSelf) {
    *stopSelf = 0;
  }
  DBUG_RETURN(error);
}

/*
 * Stop one nodes
 */

int MgmtSrvr::stopNodes(const Vector<NodeId> &node_ids, int *stopCount,
                        bool abort, bool force, int *stopSelf) {
  if (force || abort)
    ;  // Skip node state checks
  else if (is_any_node_starting()) {
    /* Refuse to stop since some node(s) are starting */
    return OPERATION_NOT_ALLOWED_START_STOP;
  }

  NodeBitmask nodes;
  int ret = 0;
  if (node_ids.size() > 0) {
    ret = sendSTOP_REQ(node_ids, nodes, abort, false, false, false, false,
                       stopSelf);
  } else {
    ret = sendall_STOP_REQ(nodes, abort, false, false, false, false);
  }

  if (stopCount) *stopCount = nodes.count();
  return ret;
}

int MgmtSrvr::shutdownMGM(int *stopCount, bool abort, int *stopSelf) {
  NodeId nodeId = 0;
  int error;

  while(getNextNodeId(&nodeId, NDB_MGM_NODE_TYPE_MGM))
  {
    if(nodeId==getOwnNodeId())
      continue;
    error= sendStopMgmd(nodeId, abort, true, false,
                        false, false, true);
    if (error == 0)
      (*stopCount)++;
  }

  *stopSelf = 1;
  (*stopCount)++;

  return 0;
}

/*
 * Perform DB nodes shutdown.
 * MGM servers are left in their current state
 */

int MgmtSrvr::shutdownDB(int *stopCount, bool abort) {
  NodeBitmask nodes;

  int ret = sendall_STOP_REQ(nodes, abort, true, false, false, false);

  if (stopCount) *stopCount = nodes.count();
  return ret;
}

/*
 * Enter single user mode on all live nodes
 */

int MgmtSrvr::enterSingleUser(int *stopCount, Uint32 apiNodeId) {
  if (getNodeType(apiNodeId) != NDB_MGM_NODE_TYPE_API) return NODE_NOT_API_NODE;

  // Init
  if (stopCount) {
    *stopCount = 0;
  }

  SignalSender ss(theFacade);
  ss.lock();  // lock will be released on exit

  SimpleSignal ssig;
  StopReq *const stopReq = CAST_PTR(StopReq, ssig.getDataPtrSend());
  ssig.set(ss, TestOrd::TraceAPI, NDBCNTR, GSN_STOP_REQ, StopReq::SignalLength);

  stopReq->requestInfo = 0;
  stopReq->apiTimeout = 5000;
  stopReq->transactionTimeout = 1000;
  stopReq->readOperationTimeout = 1000;
  stopReq->operationTimeout = 1000;
  stopReq->senderData = 12;
  stopReq->senderRef = ss.getOwnRef();
  stopReq->singleuser = 1;
  stopReq->singleUserApi = apiNodeId;
  StopReq::setSystemStop(stopReq->requestInfo, false);
  StopReq::setPerformRestart(stopReq->requestInfo, false);
  StopReq::setStopAbort(stopReq->requestInfo, false);

  NodeBitmask nodes;
  {
    NodeId nodeId = 0;
    Uint32 failed = 0;
    while (getNextNodeId(&nodeId, NDB_MGM_NODE_TYPE_NDB)) {
      if (okToSendTo(nodeId, true) == 0) {
        SendStatus result = ss.sendSignal(nodeId, &ssig);
        if (result == SEND_OK)
          nodes.set(nodeId);
        else
          failed++;
      } else {
        failed++;
      }
    }
    if (nodes.isclear()) {
      if (failed) {
        return SEND_OR_RECEIVE_FAILED;
      }
      return NO_CONTACT_WITH_DB_NODES;
    }
  }

  int error = 0;
  int ok = 0;
  while (!nodes.isclear()) {
    SimpleSignal *signal = ss.waitFor();
    int gsn = signal->readSignalNumber();
    switch (gsn) {
      case GSN_STOP_REF: {
        const StopRef *const ref = CAST_CONSTPTR(StopRef, signal->getDataPtr());
        nodes.clear(refToNode(signal->header.theSendersBlockRef));
        error = translateStopRef(ref->errorCode);
        break;
      }
      case GSN_STOP_CONF: {
        ok++;
        nodes.clear(refToNode(signal->header.theSendersBlockRef));
        break;
      }
      case GSN_NF_COMPLETEREP: {
        const NFCompleteRep *rep =
            CAST_CONSTPTR(NFCompleteRep, signal->getDataPtr());
        if (rep->failedNodeId <= nodes.max_size())
          nodes.clear(rep->failedNodeId);
        break;
      }

      case GSN_NODE_FAILREP: {
        NodeBitmask mask;
        node_failrep_get_mask(signal, mask);
        nodes.bitANDC(mask);
        break;
      }
      case GSN_API_REGCONF:
      case GSN_TAKE_OVERTCCONF:
      case GSN_CONNECT_REP:
        continue;

      default:
        report_unknown_signal(signal);
        return SEND_OR_RECEIVE_FAILED;
    }
  }

  if (stopCount) {
    *stopCount = ok;
  }

  return error;
}

/*
 * Perform node restart
 */

bool MgmtSrvr::is_any_node_stopping() {
  NodeId nodeId = 0;
  trp_node node;
  while (getNextNodeId(&nodeId, NDB_MGM_NODE_TYPE_NDB)) {
    node = getNodeInfo(nodeId);
    if ((node.m_state.startLevel == NodeState::SL_STOPPING_1) ||
        (node.m_state.startLevel == NodeState::SL_STOPPING_2) ||
        (node.m_state.startLevel == NodeState::SL_STOPPING_3) ||
        (node.m_state.startLevel == NodeState::SL_STOPPING_4))
      return true;  // At least one node was stopping
  }
  return false;  // No node was stopping
}

bool MgmtSrvr::is_any_node_starting() {
  NodeId nodeId = 0;
  trp_node node;
  while (getNextNodeId(&nodeId, NDB_MGM_NODE_TYPE_NDB)) {
    node = getNodeInfo(nodeId);
    if (node.m_state.startLevel == NodeState::SL_STARTING)
      return true;  // At least one node was starting
  }
  return false;  // No node was starting
}

bool MgmtSrvr::is_any_node_alive() {
  NodeId nodeId = 0;
  while (getNextNodeId(&nodeId, NDB_MGM_NODE_TYPE_NDB)) {
    if (getNodeInfo(nodeId).m_alive == true)
      return true;  // At least one node in alive state
  }
  return false;  // No node in alive state
}

bool MgmtSrvr::is_any_node_in_started_state() {
  NodeId nodeId = 0;
  trp_node node;
  while (getNextNodeId(&nodeId, NDB_MGM_NODE_TYPE_NDB)) {
    node = getNodeInfo(nodeId);
    if (node.m_state.startLevel == NodeState::SL_STARTED)
      return true;  // At least one node is in started state
  }
  return false;  // No node is in started state
}

bool MgmtSrvr::are_all_nodes_in_cmvmi_state() {
  NodeId nodeId = 0;
  trp_node node;
  while (getNextNodeId(&nodeId, NDB_MGM_NODE_TYPE_NDB)) {
    node = getNodeInfo(nodeId);
    if (node.m_state.startLevel != NodeState::SL_CMVMI)
      return false;  // At least one node is not in CMVMI state
  }
  return true;  // All nodes are in CMVMI state
}

bool MgmtSrvr::isTimeUp(const NDB_TICKS startTime, const Uint64 delay,
                        const Uint64 sleepInterval) {
  if (NdbTick_Elapsed(startTime, NdbTick_getCurrentTicks()).milliSec() <
      delay) {
    NdbSleep_MilliSleep(sleepInterval);
    return false;
  }
  return true;
}

bool MgmtSrvr::is_cluster_single_user() {
  NodeId nodeId = 0;
  trp_node node;
  while (getNextNodeId(&nodeId, NDB_MGM_NODE_TYPE_NDB)) {
    node = getNodeInfo(nodeId);
    if (node.m_state.startLevel == NodeState::SL_SINGLEUSER)
      return true;  // Cluster is in single user modes
  }
  return false;  // Cluster is not in single user mode
}

int MgmtSrvr::restartNodes(const Vector<NodeId> &node_ids, int *stopCount,
                           bool nostart, bool initialStart, bool abort,
                           bool force, int *stopSelf,
                           unsigned int num_secs_to_wait_for_node) {
  if (is_cluster_single_user()) {
    /*
      Refuse to restart since cluster is in single user mode
      and when the node is restarting it would not be allowed to
      join cluster, see BUG#31056
    */
    return OPERATION_NOT_ALLOWED_START_STOP;
  }

  if (force || abort)
    ;  // Skip node state checks
  else if (is_any_node_starting()) {
    /* Refuse to restart since some node(s) are starting */
    return OPERATION_NOT_ALLOWED_START_STOP;
  }

  NodeBitmask nodes;
  int ret = 0;
  if (node_ids.size() > 0) {
    ret = sendSTOP_REQ(node_ids, nodes, abort, false, true, true, initialStart,
                       stopSelf);
  } else {
    ret = sendall_STOP_REQ(nodes, abort, false, true, true, initialStart);
  }

  if (ret) return ret;

  if (stopCount) *stopCount = nodes.count();

  // start up the nodes again

  /*
   * The wait for all nodes to reach NOT_STARTED state is
   * split into 2 separate checks:
   * 1. Wait for ndbd to start shutting down
   * 2. Wait for ndbd to shutdown and reach NOT_STARTED
   *    state
   *
   * Wait 1: Wait for ndbd to start shutting down. A short
   * wait duration of 12 seconds is being used.
   *
   * During shutdown the nodes traverse the 4 stopping
   * levels namely, SL_STOPPING_1 through SL_STOPPING_4.
   *
   * Thus, waiting for all the nodes to enter one of these
   * levels would be the obvious and intuitive approach for
   * this wait. However, the nodes pass these levels in
   * exec_STOP_REQ before the flow of execution reaches
   * here. An alternate approach adopted here is to check if
   * the nodes leave the SL_STARTED state in the first place.
   * A failure to leave this state would indicate that for
   * some reason the shutdown process failed to start and
   * can be considered the equivalent of checking if the
   * nodes have transitioned to any of the stopping levels.
   *
   * The immediate question that arises is how can one be sure
   * that the nodes have not gone from STARTED -> STOPPED ->
   * STARTED. This scenario is not an issue since we are waiting
   * for NOT_STARTED state and only once that state is reached is
   * the START_ORD fired which makes the node transition from
   * SL_NOTHING to further states.
   *
   * To summarize, the first of the two waits will wait a short
   * (12s) time to check if the shutdown process has been initiated
   * and exit in case any of the nodes have not left the
   * SL_STARTED state.
   */
  Uint64 waitTime = 12000;
  NDB_TICKS startTime = NdbTick_getCurrentTicks();
  bool any_node_in_started_state;
  do {
    /*
     * Check if any of the data nodes are still
     * stuck in STARTED state
     */
    any_node_in_started_state = false;
    for (unsigned i = 0; i < node_ids.size(); i++) {
      NodeId nodeId = node_ids[i];
      /*
       * Check performed only for data nodes
       */
      if (getNodeType(nodeId) == NDB_MGM_NODE_TYPE_NDB) {
        trp_node node = getNodeInfo(nodeId);
        any_node_in_started_state |=
            (node.m_state.startLevel == NodeState::SL_STARTED);
      }
    }
  } while (any_node_in_started_state && !isTimeUp(startTime, waitTime, 100));

  if (any_node_in_started_state) {
    return WAIT_FOR_NDBD_TO_START_SHUTDOWN_FAILED;
  }

  /*
   * Wait 2: Wait for ndbd to shutdown and reach NOT_STARTED state
   *
   * Having confirmed that the shutdown is on its way, the
   * second wait involves simply waiting for the shutdown to complete
   * and the nodes to enter the NOT_STARTED state.
   *
   * Once the nodes reach the NOT_STARTED state, they are ready for the
   * START_ORD signal. It must be noted that while NOT_STARTED state has
   * been mentioned throughout the comments since it is better known from
   * a user's perspective, since we are dealing with data nodes, it is
   * quicker and more efficient to check if the state is SL_CMVMI which is
   * the equivalent of the MGMAPI state of NOT_STARTED.
   *
   * The wait time in this case is the value of num_secs_to_wait_for_node
   */

  startTime = NdbTick_getCurrentTicks();
  waitTime = num_secs_to_wait_for_node * 1000;
  bool all_nodes_in_cmvmi_state;
  do {
    /*
     * Check if all the data nodes are in
     * SL_CMVMI state
     */
    all_nodes_in_cmvmi_state = true;
    for (unsigned i = 0; i < node_ids.size(); i++) {
      NodeId nodeId = node_ids[i];
      if (getNodeType(nodeId) == NDB_MGM_NODE_TYPE_NDB) {
        trp_node node = getNodeInfo(nodeId);
        all_nodes_in_cmvmi_state &=
            (node.m_state.startLevel == NodeState::SL_CMVMI);
      }
    }
  } while (!all_nodes_in_cmvmi_state && !isTimeUp(startTime, waitTime, 1000));

  if (!all_nodes_in_cmvmi_state) {
    return WAIT_FOR_NDBD_SHUTDOWN_FAILED;
  }

  if (nostart) return 0;

  /*
    verify that no nodes are stopping before starting as this would cause
    the starting node to shutdown
  */
  int retry = 600 * 10;
  for (; is_any_node_stopping();) {
    if (--retry) break;
    NdbSleep_MilliSleep(100);
  }

  /*
    start the nodes
  */
  for (unsigned i = 0; i < node_ids.size(); i++) {
    unsigned int loop_count = 0;
    do {
      int result = sendSTART_ORD(node_ids[i]);
      if (result == SEND_OR_RECEIVE_FAILED ||
          result == NO_CONTACT_WITH_PROCESS) {
        if (loop_count >= num_secs_to_wait_for_node) break;
        loop_count++;
        NdbSleep_MilliSleep(1000);
      } else {
        break;
      }
    } while (1);
  }
  return 0;
}

/*
 * Perform restart of all DB nodes
 */

int MgmtSrvr::restartDB(bool nostart, bool initialStart, bool abort,
                        int *stopCount,
                        unsigned int num_secs_to_wait_for_node) {
  NodeBitmask nodes;

  /*
   * Restart cannot be performed without any data nodes being started.
   */
  if (!is_any_node_alive()) {
    return 0;
  }

  int ret = sendall_STOP_REQ(nodes, abort, true, true, true, initialStart);

  if (ret) return ret;

  if (stopCount) *stopCount = nodes.count();

#ifdef VM_TRACE
  ndbout_c("Stopped %d nodes", nodes.count());
#endif

  /*
   * The wait for all nodes to reach NOT_STARTED state is
   * split into 2 separate checks:
   * 1. Wait for ndbd to start shutting down
   * 2. Wait for ndbd to shutdown and reach NOT_STARTED
   *    state
   *
   * Wait 1: Wait for ndbd to start shutting down. A short
   * wait duration of 12 seconds is being used.
   *
   * During shutdown the nodes traverse the 4 stopping
   * levels namely, SL_STOPPING_1 through SL_STOPPING_4.
   *
   * Thus, waiting for all the nodes to enter one of these
   * levels would be the obvious and intuitive approach for
   * this wait. However, the nodes pass these levels in
   * exec_STOP_REQ before the flow of execution reaches
   * here. An alternate approach adopted here is to check if
   * the nodes leave the SL_STARTED state in the first place.
   * A failure to leave this state would indicate that for
   * some reason the shutdown process failed to start and
   * can be considered the equivalent of checking if the
   * nodes have transitioned to any of the stopping levels.
   *
   * The immediate question that arises is how can one be sure
   * that the nodes have not gone from STARTED -> STOPPED ->
   * STARTED. This scenario is not an issue since we are waiting
   * for NOT_STARTED state and only once that state is reached is
   * the START_ORD fired which makes the node transition from
   * SL_NOTHING to further states.
   *
   * To summarize, the first of the two waits will wait a short
   * (12s) time to check if the shutdown process has been initiated
   * and exit in case any of the nodes have not left the
   * SL_STARTED state.
   */
  Uint64 waitTime = 12000;
  NDB_TICKS startTime = NdbTick_getCurrentTicks();

  /*
   * Check if any of the data nodes are still
   * stuck in STARTED state
   */
  while (is_any_node_in_started_state() && !isTimeUp(startTime, waitTime, 100))
    ;

  if (is_any_node_in_started_state()) {
    return WAIT_FOR_NDBD_TO_START_SHUTDOWN_FAILED;
  }

  /*
   * Wait 2: Wait for ndbd to shutdown and reach NOT_STARTED state
   *
   * Having confirmed that the shutdown is on its way, the
   * second wait involves simply waiting for the shutdown to complete
   * and the nodes to enter the NOT_STARTED state.
   *
   * Once the nodes reach the NOT_STARTED state, they are ready for the
   * START_ORD signal. It must be noted that while NOT_STARTED state has
   * been mentioned throughout the comments since it is better known from
   * a user's perspective, since we are dealing with data nodes, it is
   * quicker and more efficient to check if the state is SL_CMVMI which is
   * the equivalent of the MGMAPI state of NOT_STARTED.
   *
   * The wait time in this case is the value of num_secs_to_wait_for_node
   */
  startTime = NdbTick_getCurrentTicks();
  waitTime = num_secs_to_wait_for_node * 1000;
  while (!are_all_nodes_in_cmvmi_state() &&
         !isTimeUp(startTime, waitTime, 1000))
    ;

  if (!are_all_nodes_in_cmvmi_state()) {
    return WAIT_FOR_NDBD_SHUTDOWN_FAILED;
  }

  if (nostart) return 0;

  /**
   * Now we start all database nodes (i.e. we make them non-idle)
   * We ignore the result we get from the start command.
   */
  NodeId nodeId = 0;
  while (getNextNodeId(&nodeId, NDB_MGM_NODE_TYPE_NDB)) {
    if (!nodes.get(nodeId)) continue;
    int result;
    unsigned int loop_count = 0;
    do {
      result = sendSTART_ORD(nodeId);
      if (result != SEND_OR_RECEIVE_FAILED && result != NO_CONTACT_WITH_PROCESS)
        break;
      if (loop_count >= num_secs_to_wait_for_node) break;
      NdbSleep_MilliSleep(1000);
      loop_count++;
    } while (1);
    g_eventLogger->debug("Started node %d with result %d", nodeId, result);
    /**
     * Errors from this call are deliberately ignored.
     * Maybe the user only wanted to restart a subset of the nodes.
     * It is also easy for the user to check which nodes have
     * started and which nodes have not.
     */
  }

  return 0;
}

int MgmtSrvr::exitSingleUser(int *stopCount, bool abort) {
  NodeId nodeId = 0;
  int count = 0;

  SignalSender ss(theFacade);
  ss.lock();  // lock will be released on exit

  SimpleSignal ssig;
  ResumeReq *const resumeReq = CAST_PTR(ResumeReq, ssig.getDataPtrSend());

  ssig.set(ss, TestOrd::TraceAPI, NDBCNTR, GSN_RESUME_REQ,
           ResumeReq::SignalLength);
  resumeReq->senderData = 12;
  resumeReq->senderRef = ss.getOwnRef();

  while (getNextNodeId(&nodeId, NDB_MGM_NODE_TYPE_NDB)) {
    if (okToSendTo(nodeId, true) == 0) {
      SendStatus result = ss.sendSignal(nodeId, &ssig);
      if (result == SEND_OK) count++;
    }
  }

  if (stopCount != 0) *stopCount = count;

  return 0;
}

/*****************************************************************************
 * Status
 ****************************************************************************/

void MgmtSrvr::status_mgmd(NodeId node_id, ndb_mgm_node_status &node_status,
                           Uint32 &version, Uint32 &mysql_version,
                           const char **address, char *addr_buf,
                           size_t addr_buf_size, bool &is_single_user) {
  assert(getNodeType(node_id) == NDB_MGM_NODE_TYPE_MGM);

  if (node_id == getOwnNodeId()) {
    /*
      Special case to get version of own node
      - version and mysql_version is hardcoded
      - address should be the address seen from ndbd(if it's connected)
        else use HostName from config
    */
    Uint32 tmp_version = 0, tmp_mysql_version = 0;
    sendVersionReq(node_id, tmp_version, tmp_mysql_version, address, addr_buf,
                   addr_buf_size, is_single_user);
    // Check that the version returned is equal to compiled in version
    assert(tmp_version == 0 || (tmp_version == NDB_VERSION &&
                                tmp_mysql_version == NDB_MYSQL_VERSION_D));

    version = NDB_VERSION;
    mysql_version = NDB_MYSQL_VERSION_D;
    if (!*address) {
      // No address returned from ndbd -> get HostName from config
      Guard g(m_local_config_mutex);
      ConfigIter iter(m_local_config, CFG_SECTION_NODE);
      require(iter.find(CFG_NODE_ID, node_id) == 0);
      require(iter.get(CFG_NODE_HOST, address) == 0);

      /*
        Try to convert HostName to numerical ip address
        (to get same output as if ndbd had replied)
      */
      ndb_sockaddr addr;
      if (Ndb_getAddr(&addr, *address) == 0) {
        *address = Ndb_inet_ntop(&addr, addr_buf, addr_buf_size);
      }
    }

    node_status = NDB_MGM_NODE_STATUS_CONNECTED;
    return;
  }

  /*
    MGM nodes are connected directly to all other MGM
    node(s), return status as seen by ClusterMgr
  */
  const trp_node node = getNodeInfo(node_id);
  if (node.is_connected()) {
    version = node.m_info.m_version;
    mysql_version = node.m_info.m_mysql_version;
    node_status = NDB_MGM_NODE_STATUS_CONNECTED;
    *address = get_connect_address(node_id, addr_buf, addr_buf_size);
  } else {
    version = 0;
    mysql_version = 0;
    node_status = NDB_MGM_NODE_STATUS_NO_CONTACT;
  }

  return;
}

int MgmtSrvr::status(int nodeId, ndb_mgm_node_status *_status, Uint32 *version,
                     Uint32 *mysql_version, Uint32 *_phase, bool *_system,
                     Uint32 *dynamic, Uint32 *nodegroup, Uint32 *connectCount,
                     const char **address, char *addr_buf, size_t addr_buf_size,
                     bool *is_single_user) {
  switch (getNodeType(nodeId)) {
    case NDB_MGM_NODE_TYPE_API:
      status_api(nodeId, *_status, *version, *mysql_version, address, addr_buf,
                 addr_buf_size, *is_single_user);
      return 0;
      break;

    case NDB_MGM_NODE_TYPE_MGM:
      status_mgmd(nodeId, *_status, *version, *mysql_version, address, addr_buf,
                  addr_buf_size, *is_single_user);
      return 0;
      break;

    case NDB_MGM_NODE_TYPE_NDB:
      break;

    default:
      abort();
      break;
  }

  const trp_node node = getNodeInfo(nodeId);
  assert(getNodeType(nodeId) == NDB_MGM_NODE_TYPE_NDB &&
         node.m_info.getType() == NodeInfo::DB);

  if (!node.is_connected()) {
    *_status = NDB_MGM_NODE_STATUS_NO_CONTACT;
    return 0;
  }

  *version = node.m_info.m_version;
  *mysql_version = node.m_info.m_mysql_version;

  *address = get_connect_address(nodeId, addr_buf, addr_buf_size);

  *dynamic = node.m_state.dynamicId;
  *nodegroup = node.m_state.nodeGroup;
  *connectCount = node.m_info.m_connectCount;

  switch (node.m_state.startLevel) {
    case NodeState::SL_CMVMI:
      *_status = NDB_MGM_NODE_STATUS_NOT_STARTED;
      *_phase = 0;
      return 0;
      break;
    case NodeState::SL_STARTING:
      *_status = NDB_MGM_NODE_STATUS_STARTING;
      *_phase = node.m_state.starting.startPhase;
      return 0;
      break;
    case NodeState::SL_STARTED:
      *_status = NDB_MGM_NODE_STATUS_STARTED;
      *_phase = 0;
      return 0;
      break;
    case NodeState::SL_STOPPING_1:
      *_status = NDB_MGM_NODE_STATUS_SHUTTING_DOWN;
      *_phase = 1;
      *_system = node.m_state.stopping.systemShutdown != 0;
      return 0;
      break;
    case NodeState::SL_STOPPING_2:
      *_status = NDB_MGM_NODE_STATUS_SHUTTING_DOWN;
      *_phase = 2;
      *_system = node.m_state.stopping.systemShutdown != 0;
      return 0;
      break;
    case NodeState::SL_STOPPING_3:
      *_status = NDB_MGM_NODE_STATUS_SHUTTING_DOWN;
      *_phase = 3;
      *_system = node.m_state.stopping.systemShutdown != 0;
      return 0;
      break;
    case NodeState::SL_STOPPING_4:
      *_status = NDB_MGM_NODE_STATUS_SHUTTING_DOWN;
      *_phase = 4;
      *_system = node.m_state.stopping.systemShutdown != 0;
      return 0;
      break;
    case NodeState::SL_SINGLEUSER:
      *_status = NDB_MGM_NODE_STATUS_SINGLEUSER;
      *_phase = 0;
      return 0;
      break;
    default:
      *_status = NDB_MGM_NODE_STATUS_UNKNOWN;
      *_phase = 0;
      return 0;
  }

  return -1;
}

int MgmtSrvr::setEventReportingLevelImpl(int nodeId_arg,
                                         const EventSubscribeReq &ll) {
  SignalSender ss(theFacade);
  NdbNodeBitmask nodes;
  nodes.clear();
  while (1) {
    Uint32 nodeId, max;
    ss.lock();
    SimpleSignal ssig;
    EventSubscribeReq *dst = CAST_PTR(EventSubscribeReq, ssig.getDataPtrSend());
    ssig.set(ss, TestOrd::TraceAPI, CMVMI, GSN_EVENT_SUBSCRIBE_REQ,
             EventSubscribeReq::SignalLength);
    *dst = ll;

    if (nodeId_arg == 0) {
      // all nodes
      nodeId = 1;
      max = ABS_MAX_NDB_NODES;
    } else {
      // only one node
      max = nodeId = nodeId_arg;
    }
    // first make sure nodes are sendable
    for (; nodeId <= max; nodeId++) {
      if (nodeTypes[nodeId] != NODE_TYPE_DB) continue;
      if (okToSendTo(nodeId, true)) {
        if (getNodeInfo(nodeId).is_connected() == false) {
          // node not connected we can safely skip this one
          continue;
        }
        // api_reg_conf not received yet, need to retry
        return SEND_OR_RECEIVE_FAILED;
      }
    }

    if (nodeId_arg == 0) {
      // all nodes
      nodeId = 1;
      max = ABS_MAX_NDB_NODES;
    } else {
      // only one node
      max = nodeId = nodeId_arg;
    }
    // now send to all sendable nodes nodes
    // note, lock is held, so states have not changed
    for (; (Uint32)nodeId <= max; nodeId++) {
      if (nodeTypes[nodeId] != NODE_TYPE_DB) continue;
      if (getNodeInfo(nodeId).is_connected() == false)
        continue;  // node is not connected, skip
      if (ss.sendSignal(nodeId, &ssig) == SEND_OK)
        nodes.set(nodeId);
      else if (max == nodeId) {
        return SEND_OR_RECEIVE_FAILED;
      }
    }
    break;
  }

  if (nodes.isclear()) {
    return SEND_OR_RECEIVE_FAILED;
  }

  int error = 0;
  while (!nodes.isclear()) {
    Uint32 nodeId;
    SimpleSignal *signal = ss.waitFor();
    int gsn = signal->readSignalNumber();
    nodeId = refToNode(signal->header.theSendersBlockRef);
    switch (gsn) {
      case GSN_EVENT_SUBSCRIBE_CONF: {
        nodes.clear(nodeId);
        break;
      }
      case GSN_EVENT_SUBSCRIBE_REF: {
        nodes.clear(nodeId);
        error = 1;
        break;
      }
        // Since sending okToSend(true),
        // there is no guarantee that NF_COMPLETEREP will come
        // i.e listen also to NODE_FAILREP
      case GSN_NODE_FAILREP: {
        // only care about data nodes: ids beyond NdbNodeBitmask are dropped
        NdbNodeBitmask mask;
        node_failrep_get_mask(signal, mask);
        nodes.bitANDC(mask);
        break;
      }

      case GSN_NF_COMPLETEREP: {
        const NFCompleteRep *const rep =
            CAST_CONSTPTR(NFCompleteRep, signal->getDataPtr());
        if (rep->failedNodeId <= nodes.max_size())
          nodes.clear(rep->failedNodeId);
        break;
      }
      case GSN_API_REGCONF:
      case GSN_TAKE_OVERTCCONF:
      case GSN_CONNECT_REP:
        continue;
      default:
        report_unknown_signal(signal);
        return SEND_OR_RECEIVE_FAILED;
    }
  }
  if (error) return SEND_OR_RECEIVE_FAILED;
  return 0;
}

//****************************************************************************
//****************************************************************************

int MgmtSrvr::insertError(int nodeId, int errorNo, Uint32 *extra) {
  BlockNumber block;

  if (errorNo < 0) {
    return INVALID_ERROR_NUMBER;
  }

  SignalSender ss(theFacade);
  ss.lock(); /* lock will be released on exit */

  if (getNodeType(nodeId) == NDB_MGM_NODE_TYPE_NDB) {
    /**
     * As in INIT_SIGNAL_SENDER: a data node that has just connected, e.g.
     * after a restart, takes no signal but API_REGREQ until it has
     * confirmed the connection.
     */
    const int result = okToSendTo(nodeId, true);
    if (result != 0) {
      return result;
    }
    block = CMVMI;
  } else if (nodeId == _ownNodeId) {
    g_errorInsert = errorNo;
    return 0;
  } else if (getNodeType(nodeId) == NDB_MGM_NODE_TYPE_MGM)
    block = _blockNumber;
  else
    return WRONG_PROCESS_TYPE;

  SimpleSignal ssig;
  ssig.set(ss, TestOrd::TraceAPI, block, GSN_TAMPER_ORD,
           TamperOrd::SignalLength);
  TamperOrd *const tamperOrd = CAST_PTR(TamperOrd, ssig.getDataPtrSend());
  tamperOrd->errorNo = errorNo;

  if (extra) {
    ssig.getDataPtrSend()[1] = *extra;
    ssig.header.theLength++;
  }

  int res =
      ss.sendSignal(nodeId, &ssig) == SEND_OK ? 0 : SEND_OR_RECEIVE_FAILED;

  if (res == 0) {
    /**
     * In order to make NDB_TAMPER (almost) synchronous,
     *   make a synchronous request *after* the NDB_TAMPER
     * Add a small sleep as well to raise probability a bit more
     */
    make_sync_req(ss, Uint32(nodeId));
    NdbSleep_MilliSleep(20);
  }

  return res;
}

/**
 * Wait roughly millis milliseconds while still draining signals for ss.
 * Used to back off between retries of a request that the kernel answered
 * with a "busy, try again" reference.
 */
static void wait_for_backoff(SignalSender &ss, Uint32 millis) {
  const NDB_TICKS start = NdbTick_getCurrentTicks();
  Uint64 elapsed = 0;
  do {
    /* Discards whatever arrives; the request is re-sent by the caller */
    ss.waitFor((Uint32)(millis - elapsed));
    elapsed = NdbTick_Elapsed(start, NdbTick_getCurrentTicks()).milliSec();
  } while (elapsed < millis);
}

int MgmtSrvr::startSchemaTrans(SignalSender &ss, NodeId &out_nodeId,
                               Uint32 transId, Uint32 &out_transKey) {
  SimpleSignal ssig;

  ssig.set(ss, 0, DBDICT, GSN_SCHEMA_TRANS_BEGIN_REQ,
           SchemaTransBeginReq::SignalLength);

  SchemaTransBeginReq *req =
      CAST_PTR(SchemaTransBeginReq, ssig.getDataPtrSend());

  req->clientRef = ss.getOwnRef();
  req->transId = transId;
  req->requestInfo = 0;

  NodeId nodeId = ss.get_an_alive_node();

  /**
   * Only one schema transaction can be ongoing at a time, so a client
   * that arrives while another one is running is told to retry
   * (SchemaTransBeginRef::Busy). Retrying immediately makes the
   * management server spin against DBDICT at signal speed (tens of
   * thousands of SCHEMA_TRANS_BEGIN_REQ per second), which starves the
   * very DICT block that is executing the transaction we are waiting
   * for; with DictTrace on it also floods the cluster log. Back off
   * between the retries instead and give up after a bounded time.
   */
  const Uint32 backoffMillis = 100;
  const Uint64 maxBusyWaitMillis = 120000;
  const NDB_TICKS startTicks = NdbTick_getCurrentTicks();

retry:
  if (ss.get_node_alive(nodeId) == false) {
    nodeId = ss.get_an_alive_node();
  }

  if (ss.sendSignal(nodeId, &ssig) != SEND_OK) {
    return SEND_OR_RECEIVE_FAILED;
  }

  while (true) {
    SimpleSignal *signal = ss.waitFor();
    int gsn = signal->readSignalNumber();
    switch (gsn) {
      case GSN_SCHEMA_TRANS_BEGIN_CONF: {
        const SchemaTransBeginConf *conf =
            CAST_CONSTPTR(SchemaTransBeginConf, signal->getDataPtr());
        out_transKey = conf->transKey;
        out_nodeId = nodeId;
        return 0;
      }
      case GSN_SCHEMA_TRANS_BEGIN_REF: {
        const SchemaTransBeginRef *ref =
            CAST_CONSTPTR(SchemaTransBeginRef, signal->getDataPtr());

        switch (ref->errorCode) {
          case SchemaTransBeginRef::NotMaster:
            nodeId = ref->masterNodeId;
            goto retry;
          case SchemaTransBeginRef::Busy:
          case SchemaTransBeginRef::BusyWithNR: {
            const NDB_TICKS now = NdbTick_getCurrentTicks();
            if (NdbTick_Elapsed(startTicks, now).milliSec() >
                maxBusyWaitMillis) {
              return ref->errorCode;
            }
            /* Back off before retrying, see comment above 'retry:' */
            wait_for_backoff(ss, backoffMillis);
            goto retry;
          }
          default:
            return ref->errorCode;
        }
      }
      case GSN_NF_COMPLETEREP:
        // ignore
        break;
      case GSN_NODE_FAILREP: {
        if (node_failrep_has_node(signal, nodeId)) {
          nodeId++;
          goto retry;
        }
        break;
      }
      case GSN_API_REGCONF:
      case GSN_TAKE_OVERTCCONF:
      case GSN_CONNECT_REP:
        break;
      default:
        report_unknown_signal(signal);
        return SEND_OR_RECEIVE_FAILED;
    }
  }
}

int MgmtSrvr::endSchemaTrans(SignalSender &ss, NodeId nodeId, Uint32 transId,
                             Uint32 transKey, Uint32 flags) {
  SimpleSignal ssig;

  ssig.set(ss, 0, DBDICT, GSN_SCHEMA_TRANS_END_REQ,
           SchemaTransEndReq::SignalLength);

  SchemaTransEndReq *req = CAST_PTR(SchemaTransEndReq, ssig.getDataPtrSend());

  req->clientRef = ss.getOwnRef();
  req->transId = transId;
  req->requestInfo = 0;
  req->transKey = transKey;
  req->flags = flags;

  if (ss.sendSignal(nodeId, &ssig) != SEND_OK) {
    return SEND_OR_RECEIVE_FAILED;
  }

  while (true) {
    SimpleSignal *signal = ss.waitFor();
    int gsn = signal->readSignalNumber();
    switch (gsn) {
      case GSN_SCHEMA_TRANS_END_CONF: {
        return 0;
      }
      case GSN_SCHEMA_TRANS_END_REF: {
        const SchemaTransEndRef *ref =
            CAST_CONSTPTR(SchemaTransEndRef, signal->getDataPtr());
        return ref->errorCode;
      }
      case GSN_NF_COMPLETEREP:
        // ignore
        break;
      case GSN_NODE_FAILREP: {
        if (node_failrep_has_node(signal, nodeId)) {
          return -1;
        }
        break;
      }
      case GSN_API_REGCONF:
      case GSN_TAKE_OVERTCCONF:
      case GSN_CONNECT_REP:
        break;
      default:
        report_unknown_signal(signal);
        return SEND_OR_RECEIVE_FAILED;
    }
  }
}

int MgmtSrvr::createNodegroup(int *nodes, int count, int *ng) {
  int res;
  SignalSender ss(theFacade);
  ss.lock();

  Uint32 transId = rand();
  Uint32 transKey;
  NodeId nodeId;

  if ((res = startSchemaTrans(ss, nodeId, transId, transKey))) {
    return res;
  }

  SimpleSignal ssig;
  ssig.set(ss, 0, DBDICT, GSN_CREATE_NODEGROUP_REQ,
           CreateNodegroupReq::SignalLength);

  CreateNodegroupReq *req = CAST_PTR(CreateNodegroupReq, ssig.getDataPtrSend());

  req->transId = transId;
  req->transKey = transKey;
  req->nodegroupId = RNIL;
  req->senderData = 77;
  req->senderRef = ss.getOwnRef();
  std::memset(req->nodes, 0, sizeof(req->nodes));

  if (ng) {
    if (*ng != -1) {
      req->nodegroupId = *ng;
    }
  }
  for (int i = 0; i < count && i < (int)NDB_ARRAY_SIZE(req->nodes); i++) {
    req->nodes[i] = nodes[i];
  }

  if (ss.sendSignal(nodeId, &ssig) != SEND_OK) {
    return SEND_OR_RECEIVE_FAILED;
  }

  bool wait = true;
  while (wait) {
    SimpleSignal *signal = ss.waitFor();
    int gsn = signal->readSignalNumber();
    switch (gsn) {
      case GSN_CREATE_NODEGROUP_CONF: {
        const CreateNodegroupConf *conf =
            CAST_CONSTPTR(CreateNodegroupConf, signal->getDataPtr());

        if (ng) {
          *ng = conf->nodegroupId;
        }

        wait = false;
        break;
      }
      case GSN_CREATE_NODEGROUP_REF: {
        const CreateNodegroupRef *ref =
            CAST_CONSTPTR(CreateNodegroupRef, signal->getDataPtr());
        Uint32 err = ref->errorCode;
        endSchemaTrans(ss, nodeId, transId, transKey,
                       SchemaTransEndReq::SchemaTransAbort);
        return err;
      }
      case GSN_NF_COMPLETEREP:
        // ignore
        break;
      case GSN_NODE_FAILREP: {
        if (node_failrep_has_node(signal, nodeId)) {
          return SchemaTransBeginRef::Nodefailure;
        }
        break;
      }
      case GSN_API_REGCONF:
      case GSN_TAKE_OVERTCCONF:
      case GSN_CONNECT_REP:
        break;
      default:
        report_unknown_signal(signal);
        return SEND_OR_RECEIVE_FAILED;
    }
  }

  return endSchemaTrans(ss, nodeId, transId, transKey, 0);
}

int MgmtSrvr::dropNodegroup(unsigned ng) {
  int res;
  SignalSender ss(theFacade);
  ss.lock();

  Uint32 transId = rand();
  Uint32 transKey;
  NodeId nodeId;

  if ((res = startSchemaTrans(ss, nodeId, transId, transKey))) {
    return res;
  }

  SimpleSignal ssig;
  ssig.set(ss, 0, DBDICT, GSN_DROP_NODEGROUP_REQ,
           DropNodegroupReq::SignalLength);

  DropNodegroupReq *req = CAST_PTR(DropNodegroupReq, ssig.getDataPtrSend());

  req->transId = transId;
  req->transKey = transKey;
  req->nodegroupId = ng;
  req->senderData = 77;
  req->senderRef = ss.getOwnRef();

  if (ss.sendSignal(nodeId, &ssig) != SEND_OK) {
    return SEND_OR_RECEIVE_FAILED;
  }

  bool wait = true;
  while (wait) {
    SimpleSignal *signal = ss.waitFor();
    int gsn = signal->readSignalNumber();
    switch (gsn) {
      case GSN_DROP_NODEGROUP_CONF: {
        wait = false;
        break;
      }
      case GSN_DROP_NODEGROUP_REF: {
        const DropNodegroupRef *ref =
            CAST_CONSTPTR(DropNodegroupRef, signal->getDataPtr());
        endSchemaTrans(ss, nodeId, transId, transKey,
                       SchemaTransEndReq::SchemaTransAbort);
        return ref->errorCode;
      }
      case GSN_NF_COMPLETEREP:
        // ignore
        break;
      case GSN_NODE_FAILREP: {
        if (node_failrep_has_node(signal, nodeId)) {
          return SchemaTransBeginRef::Nodefailure;
        }
        break;
      }
      case GSN_API_REGCONF:
      case GSN_TAKE_OVERTCCONF:
      case GSN_CONNECT_REP:
        break;
      default:
        report_unknown_signal(signal);
        return SEND_OR_RECEIVE_FAILED;
    }
  }

  int ret = endSchemaTrans(ss, nodeId, transId, transKey, 0);
  if (ret == 0) {
    // Check whether nodegroup is dropped using the current cached node states
    bool ng_is_empty = true;
    NodeId node_id = 0;
    while (getNextNodeId(&node_id, NDB_MGM_NODE_TYPE_NDB)) {
      const trp_node &node = getNodeInfo(node_id);
      if (node.is_connected() && node.m_state.nodeGroup == ng) {
        ng_is_empty = false;
        break;
      }
    }
    if (!ng_is_empty) {
      /*
       * Some node is still reported to belong to dropped nodegroup.
       * Wait for 4 heartbeats, when either the heartbeat with new nodegroup
       * information should have arrived, or node should been declared failed.
       */
      NdbSleep_MilliSleep(4 * 100);
    }
  }
  return ret;
}

//****************************************************************************
//****************************************************************************

int MgmtSrvr::setTraceNo(int nodeId, int traceNo) {
  if (traceNo < 0) {
    return INVALID_TRACE_NUMBER;
  }

  INIT_SIGNAL_SENDER(ss, nodeId);

  SimpleSignal ssig;
  ssig.set(ss, TestOrd::TraceAPI, CMVMI, GSN_TEST_ORD, TestOrd::SignalLength);
  TestOrd *const testOrd = CAST_PTR(TestOrd, ssig.getDataPtrSend());
  testOrd->clear();
  // Assume TRACE command causes toggling. Not really defined... ? TODO
  testOrd->setTraceCommand(TestOrd::Toggle,
                           (TestOrd::TraceSpecification)traceNo);

  return ss.sendSignal(nodeId, &ssig) == SEND_OK ? 0 : SEND_OR_RECEIVE_FAILED;
}

//****************************************************************************
//****************************************************************************

int MgmtSrvr::setSignalLoggingMode(int nodeId, LogMode mode,
                                   const Vector<BaseString> &blocks) {
  INIT_SIGNAL_SENDER(ss, nodeId);

  // Convert from MgmtSrvr format...

  TestOrd::Command command;
  if (mode == Off) {
    command = TestOrd::Off;
  } else {
    command = TestOrd::On;
  }

  TestOrd::SignalLoggerSpecification logSpec;
  switch (mode) {
    case In:
      logSpec = TestOrd::InputSignals;
      break;
    case Out:
      logSpec = TestOrd::OutputSignals;
      break;
    case InOut:
      logSpec = TestOrd::InputOutputSignals;
      break;
    case Off:
      // In MgmtSrvr interface it's just possible to switch off all logging,
      // both "in" and "out" (this should probably be changed).
      logSpec = TestOrd::InputOutputSignals;
      break;
    default:
      ndbout_c("Unexpected value %d, MgmtSrvr::setSignalLoggingMode, line %d",
               (unsigned)mode, __LINE__);
      assert(false);
      return -1;
  }

  SimpleSignal ssig;
  ssig.set(ss, TestOrd::TraceAPI, CMVMI, GSN_TEST_ORD, TestOrd::SignalLength);

  TestOrd *const testOrd = CAST_PTR(TestOrd, ssig.getDataPtrSend());
  testOrd->clear();

  if (blocks.size() == 0 || blocks[0] == "ALL") {
    // Logg command for all blocks
    testOrd->addSignalLoggerCommand(command, logSpec);
  } else {
    for (unsigned i = 0; i < blocks.size(); i++) {
      BlockNumber blockNumber = getBlockNo(blocks[i].c_str());
      if (blockNumber == 0) return INVALID_BLOCK_NAME;
      testOrd->addSignalLoggerCommand(blockNumber, command, logSpec);
    }
  }

  return ss.sendSignal(nodeId, &ssig) == SEND_OK ? 0 : SEND_OR_RECEIVE_FAILED;
}

/*****************************************************************************
 * Signal tracing
 *****************************************************************************/
int MgmtSrvr::startSignalTracing(int nodeId) {
  INIT_SIGNAL_SENDER(ss, nodeId);

  SimpleSignal ssig;
  ssig.set(ss, TestOrd::TraceAPI, CMVMI, GSN_TEST_ORD, TestOrd::SignalLength);

  TestOrd *const testOrd = CAST_PTR(TestOrd, ssig.getDataPtrSend());
  testOrd->clear();
  testOrd->setTestCommand(TestOrd::On);

  return ss.sendSignal(nodeId, &ssig) == SEND_OK ? 0 : SEND_OR_RECEIVE_FAILED;
}

int MgmtSrvr::stopSignalTracing(int nodeId) {
  INIT_SIGNAL_SENDER(ss, nodeId);

  SimpleSignal ssig;
  ssig.set(ss, TestOrd::TraceAPI, CMVMI, GSN_TEST_ORD, TestOrd::SignalLength);
  TestOrd *const testOrd = CAST_PTR(TestOrd, ssig.getDataPtrSend());
  testOrd->clear();
  testOrd->setTestCommand(TestOrd::Off);

  return ss.sendSignal(nodeId, &ssig) == SEND_OK ? 0 : SEND_OR_RECEIVE_FAILED;
}

/*****************************************************************************
 * Dump state
 *****************************************************************************/

int MgmtSrvr::dumpState(int nodeId, const char *args) {
  // Convert the space separated args
  // string to an int array
  Uint32 args_array[25];
  Uint32 numArgs = 0;

  const int BufSz = 12; /* 32 bit signed = 10 digits + sign + trailing \0 */
  char buf[BufSz];
  int b = 0;
  std::memset(buf, 0, BufSz);
  for (size_t i = 0; i <= strlen(args); i++) {
    if (b == NDB_ARRAY_SIZE(buf)) {
      return -1;
    }
    if (numArgs == NDB_ARRAY_SIZE(args_array)) {
      return -1;
    }
    if (args[i] == ' ' || args[i] == 0) {
      assert(buf[b] == 0);
      args_array[numArgs] = atoi(buf);
      numArgs++;
      std::memset(buf, 0, BufSz);
      b = 0;
    } else {
      buf[b] = args[i];
      b++;
    }
  }

  return dumpState(nodeId, args_array, numArgs);
}

int MgmtSrvr::dumpState(int nodeId, const Uint32 args[], Uint32 no) {
  if (nodeId == _ownNodeId) {
    return dumpStateSelf(args, no);
  }

  INIT_SIGNAL_SENDER(ss, nodeId);

  const Uint32 len = no > 25 ? 25 : no;

  SimpleSignal ssig;
  DumpStateOrd *const dumpOrd = CAST_PTR(DumpStateOrd, ssig.getDataPtrSend());
  ssig.set(ss, TestOrd::TraceAPI, CMVMI, GSN_DUMP_STATE_ORD, len);
  for (Uint32 i = 0; i < 25; i++) {
    if (i < len)
      dumpOrd->args[i] = args[i];
    else
      dumpOrd->args[i] = 0;
  }

  int res =
      ss.sendSignal(nodeId, &ssig) == SEND_OK ? 0 : SEND_OR_RECEIVE_FAILED;

  if (res == 0) {
    /**
     * In order to make DUMP (almost) synchronous,
     *   make a synchronous request *after* the NDB_TAMPER
     */
    make_sync_req(ss, Uint32(nodeId));
  }

  return res;
}

int MgmtSrvr::dumpStateSelf(const Uint32 args[], Uint32 no) {
  if (no < 1) return -1;

#ifdef ERROR_INSERT
  switch (args[0]) {
    case 9994: {
      /* Transporter send blocking */
      if (no >= 2) {
        Uint32 nodeId = args[1];
        ndbout_c("Blocking send to node %u", nodeId);
        TransporterRegistry *tr = theFacade->get_registry();
        TrpId trpId;
        Uint32 num_ids;
        tr->get_trps_for_node(nodeId, &trpId, num_ids, 1);
        require(num_ids == 1);
        tr->blockSend(*theFacade, trpId);
      }
      break;
    }
    case 9995: {
      /* Transporter send unblocking */
      if (no >= 2) {
        Uint32 nodeId = args[1];
        ndbout_c("Unblocking send to node %u", nodeId);
        TransporterRegistry *tr = theFacade->get_registry();
        TrpId trpId;
        Uint32 num_ids;
        tr->get_trps_for_node(nodeId, &trpId, num_ids, 1);
        require(num_ids == 1);
        tr->unblockSend(*theFacade, trpId);
      }
      break;
    }

    case 9996: {
      /* Sendbuffer consumption */
      if (no >= 2) {
        Uint64 remain_bytes = args[1];
        ndbout_c("Consuming sendbuffer except for %llu bytes", remain_bytes);
        theFacade->consume_sendbuffer(remain_bytes);
      }
      break;
    }
    case 9997: {
      /* Sendbuffer release */
      ndbout_c("Releasing consumed sendbuffer");
      theFacade->release_consumed_sendbuffer();
      break;
    }
    default:;
  }
#endif

  return 0;
}

//****************************************************************************
//****************************************************************************

const char *MgmtSrvr::getErrorText(int errorCode, char *buf, int buf_sz) {
  ndb_error_string(errorCode, buf, buf_sz);
  buf[buf_sz - 1] = 0;
  return buf;
}

void MgmtSrvr::trp_deliver_signal(const NdbApiSignal *signal,
                                  const LinearSectionPtr ptr[3]) {
  int gsn = signal->readSignalNumber();

  switch (gsn) {
    case GSN_EVENT_REP: {
      /**
       * This EVENT_REP receives all infoEvent and eventLog messages that
       * are NOT generated through a DUMP command.
       */
      const Uint32 *data = signal->getDataPtr();
      Uint32 sz = signal->getLength();
      if (signal->getNoOfSections() > 0) {
        /**
         * Data comes in segmented part.
         */
        data = ptr[0].p;
        sz = ptr[0].sz;
      }
      eventReport(signal->getDataPtr(), sz, data);
      break;
    }

    case GSN_NF_COMPLETEREP: {
      const NFCompleteRep *rep =
          CAST_CONSTPTR(NFCompleteRep, signal->getDataPtr());
      /* Clear local nodeid reservation(if any) */
      release_failed_nodeid_reservation(rep->failedNodeId);

      clear_connect_address_cache(rep->failedNodeId);
      break;
    }
    case GSN_TAMPER_ORD:
      ndbout << "TAMPER ORD" << endl;
      break;
    case GSN_API_REGCONF:
    case GSN_TAKE_OVERTCCONF:
      break;
    case GSN_CONNECT_REP: {
      const Uint32 nodeId = signal->getDataPtr()[0];

      /*
        Clear local nodeid reservation since nodeid is
        now reserved by a connected transporter
      */
      release_local_nodeid_reservation(nodeId);

      /*
        Clear connect address cache in case there
        is some stale address there
      */
      clear_connect_address_cache(nodeId);

      union {
        Uint32 theData[25];
        EventReport repData;
      };
      EventReport *rep = &repData;
      theData[1] = nodeId;
      rep->setEventType(NDB_LE_Connected);

      if (nodeTypes[nodeId] == NODE_TYPE_DB) {
        m_started_nodes.push_back(nodeId);
      }
      rep->setEventType(NDB_LE_Connected);
      rep->setNodeId(_ownNodeId);
      eventReport(theData, 1, theData);
      return;
    }
    case GSN_NODE_FAILREP: {
      union {
        Uint32 theData[25];
        EventReport repData;
      };
      std::memset(theData, 0, sizeof(theData));
      EventReport *event = &repData;
      event->setEventType(NDB_LE_Disconnected);
      event->setNodeId(_ownNodeId);

      Uint32 len;
      const Uint32 *nbm = node_failrep_mask(*signal, ptr, len);

      for (Uint32 i = BitmaskImpl::find_first(len, nbm);
           i != BitmaskImpl::NotFound;
           i = BitmaskImpl::find_next(len, nbm, i + 1)) {
        theData[1] = i;
        eventReport(theData, 1, theData);
        g_eventLogger->debug("NODE_FAILREP for node: %u", i);
        m_config_manager->set_node_failed(i);

        /* Clear local nodeid reservation(if any) */
        release_failed_nodeid_reservation(i);
        clear_connect_address_cache(i);

        /* Clear m_master_node when master disconnects */
        if (i == m_master_node) {
          m_master_node = 0;
        }
      }
      return;
    }
    case GSN_CLOSE_COMREQ: {
      theFacade->perform_close_clnt(this);
      break;
    }
    default:
      g_eventLogger->error(
          "Unknown signal received. SignalNumber: "
          "%i from (%d, 0x%x)",
          gsn, refToNode(signal->theSendersBlockRef),
          refToBlock(signal->theSendersBlockRef));
      assert(false);
  }
}

void MgmtSrvr::trp_node_status(Uint32 nodeId, Uint32 _event) {}

enum ndb_mgm_node_type MgmtSrvr::getNodeType(NodeId nodeId) const {
  if (nodeId >= ABS_MAX_NODES) return (enum ndb_mgm_node_type) - 1;

  return nodeTypes[nodeId];
}

const char *MgmtSrvr::get_connect_address(NodeId node_id, char *addr_buf,
                                          size_t addr_buf_size) {
  assert(node_id < NDB_ARRAY_SIZE(m_connect_address));

  if (m_connect_address[node_id].is_unspecified()) {
    // No cached connect address available
    const trp_node &node = getNodeInfo(node_id);
    if (node.is_connected()) {
      // Cache the connect address, it's valid until
      // node disconnects
      m_connect_address[node_id] = theFacade->ext_get_connect_address(node_id);
    }
  }

  // Return the cached connect address
  return Ndb_inet_ntop(&m_connect_address[node_id], addr_buf, addr_buf_size);
}

void MgmtSrvr::clear_connect_address_cache(NodeId nodeid) {
  assert(nodeid < NDB_ARRAY_SIZE(m_connect_address));
  if (nodeid < NDB_ARRAY_SIZE(m_connect_address)) {
    m_connect_address[nodeid] = ndb_sockaddr();
  }
}

/***************************************************************************
 * Alloc nodeid
 ***************************************************************************/

MgmtSrvr::NodeIdReservations::NodeIdReservations()
    : m_reservations()  // zero fill using value initialization
{}

void MgmtSrvr::NodeIdReservations::check_array(NodeId n) const {
  assert(n < NDB_ARRAY_SIZE(m_reservations));
}

bool MgmtSrvr::NodeIdReservations::get(NodeId n) const {
  check_array(n);

  return (m_reservations[n].m_timeout != 0);
}

void MgmtSrvr::NodeIdReservations::set(NodeId n, unsigned timeout) {
  check_array(n);

  Reservation &r = m_reservations[n];
  // Don't allow double set
  assert(r.m_timeout == 0 && !NdbTick_IsValid(r.m_start));

  r.m_timeout = timeout;
  r.m_start = NdbTick_getCurrentTicks();
}

/* Set the reservation, or set it once more, with its timeout from now */
void MgmtSrvr::NodeIdReservations::restart(NodeId n, unsigned timeout) {
  check_array(n);

  Reservation &r = m_reservations[n];
  r.m_timeout = timeout;
  r.m_start = NdbTick_getCurrentTicks();
}

BaseString MgmtSrvr::NodeIdReservations::pretty_str() const {
  const char *sep = "";
  BaseString str;
  for (size_t i = 0; i < NDB_ARRAY_SIZE(m_reservations); i++) {
    const Reservation &r = m_reservations[i];
    if (r.m_timeout) {
      str.appfmt("%s%u", sep, (unsigned)i);
      sep = ",";
    }
  }
  return str;
}

void MgmtSrvr::NodeIdReservations::clear(NodeId n) {
  check_array(n);

  Reservation &r = m_reservations[n];
  // Don't allow double clear
  assert(r.m_timeout != 0 && NdbTick_IsValid(r.m_start));

  r.m_timeout = 0;
  NdbTick_Invalidate(&r.m_start);
}

bool MgmtSrvr::NodeIdReservations::has_timedout(NodeId n, NDB_TICKS now) const {
  check_array(n);

  const Reservation &r = m_reservations[n];
  if (r.m_timeout && NdbTick_Elapsed(r.m_start, now).milliSec() > r.m_timeout)
    return true;
  return false;
}

bool MgmtSrvr::NodeIdReservations::is_checking(NodeId n) const {
  check_array(n);

  return (m_reservations[n].m_timeout == NoTimeout);
}

void MgmtSrvr::release_local_nodeid_reservation(NodeId nodeid) {
  NdbMutex_Lock(m_reserved_nodes_mutex);
  if (m_reserved_nodes.get(nodeid)) {
    g_eventLogger->debug("Releasing local reservation for nodeid %d", nodeid);
    m_reserved_nodes.clear(nodeid);
  }
  NdbMutex_Unlock(m_reserved_nodes_mutex);
}

/*
  Release the reservation of a failed node, but not one that a request
  holds while it checks in the data nodes if the nodeid can be allocated
  again. That reservation is for the next start of the node, the failure
  is of the start before. The request ends it, see try_alloc_from_list().
*/
void MgmtSrvr::release_failed_nodeid_reservation(NodeId nodeid) {
  NdbMutex_Lock(m_reserved_nodes_mutex);
  if (m_reserved_nodes.get(nodeid) && !m_reserved_nodes.is_checking(nodeid)) {
    g_eventLogger->debug("Releasing local reservation for failed nodeid %d",
                         nodeid);
    m_reserved_nodes.clear(nodeid);
  }
  NdbMutex_Unlock(m_reserved_nodes_mutex);
}

int MgmtSrvr::alloc_node_id_req(NodeId free_node_id,
                                enum ndb_mgm_node_type type,
                                Uint32 timeout_ms) {
  bool first_attempt = true;
  SignalSender ss(theFacade);
  ss.lock();  // lock will be released on exit

  SimpleSignal ssig;
  AllocNodeIdReq *req = CAST_PTR(AllocNodeIdReq, ssig.getDataPtrSend());
  ssig.set(ss, TestOrd::TraceAPI, QMGR, GSN_ALLOC_NODEID_REQ,
           AllocNodeIdReq::SignalLength);

  req->senderRef = ss.getOwnRef();
  req->senderData = 19;
  req->nodeId = free_node_id;
  req->nodeType = type;
  req->timeout = timeout_ms;

  int do_send = 1;
  NodeId nodeId = 0;
  /*
   * Bound the retry loop.  It used to run unbounded: 'timeout_ms' was
   * only carried inside the request payload for the data node's
   * benefit, and ss.waitFor() was called without a timeout.  When data
   * nodes keep answering ALLOC_NODE_ID_REF (e.g. a NotMaster ping-pong
   * while no president is elected), the loop spun at network
   * round-trip rate (observed in the field: "Sending ALLOC_NODE_ID_REQ
   * to node N" repeated ~17k times within 3 seconds, sustained for
   * over an hour) and the MgmApiSession thread driving it never
   * returned to its command loop, so it could not observe the client
   * hanging up.  Such sessions are never reaped, leaking one thread
   * and one fd per registration attempt (>31k leaked threads / 10 GB
   * RSS observed) until the mgmd stops answering entirely.
   *
   * On deadline expiry report NO_CONTACT_WITH_DB_NODES, which callers
   * already handle: data nodes fall back to a local node id
   * reservation (same as the existing leaderless NotMaster-0xFFFF
   * path) and API allocation returns a bounded retry/error.
   */
  const NDB_TICKS alloc_start = NdbTick_getCurrentTicks();
  const Uint32 alloc_deadline_ms = (timeout_ms != 0) ? timeout_ms : 20000;
  Uint32 consecutive_not_master = 0;
  Uint32 consecutive_busy = 0;
  while (1)
  {
    if (NdbTick_Elapsed(alloc_start, NdbTick_getCurrentTicks()).milliSec() >
        alloc_deadline_ms)
    {
      g_eventLogger->info(
          "Alloc node id %u abandoned after %u ms without a conclusive "
          "answer from the data nodes",
          free_node_id, alloc_deadline_ms);
      return NO_CONTACT_WITH_DB_NODES;
    }
    NodeBitmask active_nodes;
    {
      Guard g(m_local_config_mutex);
      m_local_config->get_nodemask(active_nodes);
    }
    if (nodeId == 0)
    {
      bool next;
      while ((next = getNextNodeId(&nodeId, NDB_MGM_NODE_TYPE_NDB)) == true &&
             getNodeInfo(nodeId).is_confirmed() == false)
        ;
      if (!next) return NO_CONTACT_WITH_DB_NODES;
      do_send = 1;
    }
    if (free_node_id != 0)
    {
      if (!active_nodes.get(free_node_id))
      {
        g_eventLogger->info("Node %u is currently deactivated", free_node_id);
        return NODE_CURRENTLY_DEACTIVATED;
      }
    }
    if (do_send)
    {
      g_eventLogger->info("Sending ALLOC_NODE_ID_REQ to node %u", nodeId);
      if (ss.sendSignal(nodeId, &ssig) != SEND_OK)
        return SEND_OR_RECEIVE_FAILED;
      do_send = 0;
    }

    /* Wait bounded so the deadline above is always re-checked; nullptr
     * means no signal arrived within this poll window. */
    SimpleSignal *signal = ss.waitFor(1000);
    if (signal == nullptr) continue;

    int gsn = signal->readSignalNumber();
    switch (gsn) {
      case GSN_ALLOC_NODEID_CONF: {
#ifdef NOT_USED
        const AllocNodeIdConf *const conf =
            CAST_CONSTPTR(AllocNodeIdConf, signal->getDataPtr());
#endif
        g_eventLogger->info("Alloc node id %u succeeded", free_node_id);
        return 0;
      }
      case GSN_ALLOC_NODEID_REF: {
        const AllocNodeIdRef *const ref =
            CAST_CONSTPTR(AllocNodeIdRef, signal->getDataPtr());
        if (ref->errorCode == AllocNodeIdRef::NotMaster &&
            refToNode(ref->masterRef) == 0xFFFF) {
          /*
            This data node is not aware of who is the president (yet)
            and thus cannot allocate nodeids.
            If all data nodes are in the same state, then there's
            effectively 'no contact'.
            However, some other data nodes might be 'up' (node(s) in
            NOT_STARTED state).
          */
          bool next;
          while ((next = getNextNodeId(&nodeId, NDB_MGM_NODE_TYPE_NDB)) ==
                     true &&
                 getNodeInfo(nodeId).is_confirmed() == false)
            ;
          if (!next) {
            /* No viable node(s) */
            g_eventLogger->info(
                "Alloc node id %u rejected, no new president yet",
                free_node_id);
            return NO_CONTACT_WITH_DB_NODES;
          }

          /* Found another node, try to allocate a nodeid from it */
          do_send = 1;
          continue;
        }

        if (ref->errorCode == AllocNodeIdRef::NotReady) {
          g_eventLogger->info(
              "Alloc node id %u request rejected, cluster not ready yet",
              free_node_id);
          return NO_CONTACT_WITH_DB_NODES;
        }

        const bool refFromMaster = (refToNode(ref->masterRef) == nodeId);
        if (ref->errorCode == AllocNodeIdRef::NotMaster)
          consecutive_not_master++;
        else
          consecutive_not_master = 0;
        if (ref->errorCode == AllocNodeIdRef::Busy)
          consecutive_busy++;
        else
          consecutive_busy = 0;
        if (ref->errorCode == AllocNodeIdRef::NotMaster ||
            ref->errorCode == AllocNodeIdRef::Busy ||
            ref->errorCode == AllocNodeIdRef::NodeFailureHandlingNotCompleted) {
          do_send = 1;
          nodeId = refToNode(ref->masterRef);
          if (!getNodeInfo(nodeId).is_confirmed()) nodeId = 0;
          if (first_attempt && (ref->errorCode != AllocNodeIdRef::NotMaster)) {
            first_attempt = false;
            const char *reason =
                (ref->errorCode == AllocNodeIdRef::Busy
                     ? "System busy with another nodeid allocation"
                     : "Node id not yet ready for use");
            g_eventLogger->info(
                "Alloc node id %u rejected due to %s (%u), will retry",
                free_node_id, reason, ref->errorCode);
          }
          /* sleep for a while before retrying */
          ss.unlock();
          if (ref->errorCode == AllocNodeIdRef::Busy) {
            /**
             * The master processes one node id allocation at a time (a
             * single operation record in Qmgr) and answers Busy to all
             * concurrent requests. The previous fixed 100 ms retry delay
             * added ~50 ms average pickup latency per allocation even
             * when the slot freed up immediately, which serialized mass
             * API (re)connects at ~10-20 allocations/s cluster wide.
             * Retry quickly at first so an uncontended slot is picked up
             * with low latency, and back off exponentially towards the
             * previous fixed delay while Busy answers keep coming
             * (heavily contended master). The jitter breaks lock-step
             * retries from sessions all rejected in the same round.
             *
             * consecutive_busy >= 1 here (incremented above), giving
             * sleep ranges 2, 3-4, 5-8, 9-16, ... capped at 65-128 ms.
             */
            const Uint32 shift =
                (consecutive_busy < 7) ? (consecutive_busy - 1) : 6;
            const Uint32 max_ms = Uint32(2) << shift; /* 2, 4, ... 128 */
            const Uint32 min_ms = (max_ms / 2) + 1;
            const Uint64 now_ns = NdbTick_getCurrentTicks().getUint64();
            const Uint32 jitter_ms =
                Uint32(now_ns % Uint64(max_ms - min_ms + 1));
            NdbSleep_MilliSleep(min_ms + jitter_ms);
          } else if (ref->errorCode == AllocNodeIdRef::NotMaster) {
            if (refFromMaster) {
              /* AllocNodeIdReq sent to master node, but master not ready
               * to alloc node ID. Sleep before retrying. */
              NdbSleep_SecSleep(1);
            } else {
              /* AllocNodeIdReq sent to non-master node, retry by sending
               * AllocNodeIdReq to ref->masterRef.  The first redirect is
               * immediate (the normal one-hop case); if the master is
               * unknown/unconfirmed or the nodes keep bouncing us between
               * each other (each denying being master), back off so the
               * retry runs at ~10 req/s instead of network round-trip
               * rate. */
              if (nodeId == 0 || consecutive_not_master > 1) {
                NdbSleep_MilliSleep(100);
              }
            }
          } else /* AllocNodeIdRef::NodeFailureHandlingNotCompleted */
          {
            NdbSleep_SecSleep(1);
          }
          ss.lock();
          continue;
        }
        return ref->errorCode;
      }
      case GSN_NF_COMPLETEREP: {
        continue;
      }
      case GSN_NODE_FAILREP: {
        /**
         * ok to trap using NODE_FAILREP
         *   as we don't really wait on anything interesting
         */
        Uint32 len;
        const Uint32 *nbm =
            node_failrep_mask(signal->header, signal->ptr, len);

        if (BitmaskImpl::safe_get(len, nbm, nodeId)) {
          do_send = 1;
          nodeId = 0;
        }
        continue;
      }
      case GSN_API_REGCONF:
      case GSN_TAKE_OVERTCCONF:
      case GSN_CONNECT_REP:
        continue;
      default:
        report_unknown_signal(signal);
        return SEND_OR_RECEIVE_FAILED;
    }
  }
  return 0;
}

enum class HostnameMatch {
  no_match,        // failure: hostname does not match socket address
  ok_exact_match,  // success: exact match
  ok_wildcard,     // success: match not required
};

static HostnameMatch match_hostname(const ndb_sockaddr *client_addr,
                                    const char *config_hostname) {
  if (config_hostname == nullptr || config_hostname[0] == 0) {
    return HostnameMatch::ok_wildcard;
  }

  // Check if the configured hostname can be resolved.
  // NOTE! Without this step it's not possible to:
  // - try to bind() the socket (since that requires resolve)
  // - compare the resolved address with the clients.
  ndb_sockaddr resolved_addr;
  if (Ndb_getAddr(&resolved_addr, config_hostname) != 0)
    return HostnameMatch::no_match;

  // Special case for client connecting on loopback address, check if it
  // can use this hostname by trying to bind the configured hostname. If this
  // process can bind it also means the client can use it (is on same machine).
  if (client_addr->is_loopback()) {
    if (SocketServer::tryBind(resolved_addr)) {
      // Match clients connecting on loopback address by trying to bind the
      // configured hostname, if it binds the client could use it as well.
      return HostnameMatch::ok_exact_match;
    }
    return HostnameMatch::no_match;
  }

  // Bitwise comparison of the two IPv6 addresses
  if (!client_addr->has_same_addr(resolved_addr))
    return HostnameMatch::no_match;

  return HostnameMatch::ok_exact_match;
}

/**
   @brief Build list of nodes in configuration

   @param node_id 0 for any, otherwise a specific node id
   @param type  Type of nodes to list (MGM/DATA/API)
   @param config_nodes List of nodes
   @param error_code Error code
   @param error_string Error string
   @return true if list was filled properly, false otherwise
 */
bool MgmtSrvr::build_node_type_list_from_config(
    NodeId node_id, ndb_mgm_node_type type, Vector<ConfigNode> &config_nodes,
    int &error_code, BaseString &error_string) const {
  Guard g(m_local_config_mutex);

  ConfigIter iter(m_local_config, CFG_SECTION_NODE);
  for (iter.first(); iter.valid(); iter.next()) {
    // Check current nodeid, the caller either asks to find any
    // nodeid (nodeid=0) or a specific node (nodeid=x)
    unsigned current_node_id;
    require(iter.get(CFG_NODE_ID, &current_node_id) == 0);
    if (node_id && node_id != current_node_id) continue;

    // Check the optional Dedicated setting
    unsigned dedicated_node = 0;
    iter.get(CFG_NODE_DEDICATED, &dedicated_node);
    if (dedicated_node && current_node_id != node_id) {
      // This node id is only handed out if explicitly requested.
      continue;
    }

    // Check type of node, the caller will ask for API, MGM or NDB
    unsigned current_node_type;
    require(iter.get(CFG_TYPE_OF_SECTION, &current_node_type) == 0);
    if (current_node_type != (unsigned)type) {
      if (node_id) {
        // Caller asked for this exact nodeid, but it is not the correct type.
        BaseString type_string, current_type_string;
        const char *alias, *str = nullptr;
        alias = ndb_mgm_get_node_type_alias_string(type, &str);
        type_string.assfmt("%s(%s)", alias, str);
        alias = ndb_mgm_get_node_type_alias_string(
            (enum ndb_mgm_node_type)current_node_type, &str);
        current_type_string.assfmt("%s(%s)", alias, str);
        error_string.appfmt("Id %d configured as %s, connect attempted as %s.",
                            node_id, current_type_string.c_str(),
                            type_string.c_str());
        error_code = NDB_MGM_ALLOCID_CONFIG_MISMATCH;
        return false;
      }
      continue;
    }

    // Get configured HostName of this node
    const char *config_hostname;
    require(iter.get(CFG_NODE_HOST, &config_hostname) == 0);

    if (config_nodes.push_back({current_node_id, config_hostname}) != 0) {
      error_string.assfmt("Failed to build config_nodes list");
      error_code = NDB_MGM_ALLOCID_ERROR;
      return false;
    }
  }
  return true;
}

/**
   Given a list of nodes from config, find all that match the
   supplied client address and (optional) node id

   @param node_id If non zero then specifies required nodeid.  Can only be
                  one match.
                  If zero then any nodeid matches, return all.
   @param type Type of node being matched (DB|MGMD|API)
   @param client_addr Address client is connecting from
   @param config_nodes List of nodes matching type from config
   @param node_matches Output list of nodes matching client address
 */
void MgmtSrvr::match_client_addr_to_config_nodes(
    NodeId node_id, ndb_mgm_node_type type, const ndb_sockaddr *client_addr,
    const Vector<ConfigNode> &config_nodes,
    Vector<PossibleNode> &node_matches) {
  /**
   * Examine every candidate node from config to see if it can
   * be a match for the connecting client's address.
   *
   * If node_id is specified then we return the first match.
   * If node_id is not specified then all matches are returned
   *
   * Types of config vs client address match :
   *   Wildcard match : Config has no address - matches anything
   *   Exact match    : Config has address which matches client's when
   *                    resolved (can also be loopback)
   *   No match       : Config has address which does not match client's
   *                    when resolved.
   *
   * The resulting vector of matching nodes can be length :
   *   0  No config nodes match client address
   *   1  One config node matches client address
   *  >1  Multiple config nodes match client address
   *      Exact matches are placed first in the Vector
   */

  for (unsigned i = 0; i < config_nodes.size(); i++) {
    const ConfigNode &node = config_nodes[i];

    // Get current nodeid
    const unsigned current_node_id = node.nodeid;

    // Get configured HostName of this node
    const char *config_hostname = node.hostname.c_str();

    // Check if the connecting clients address matches the configured hostname
    const HostnameMatch matchType =
        match_hostname(client_addr, config_hostname);
    switch (matchType) {
      case HostnameMatch::no_match:
        /* Config address not resolvable or resolvable and
         * - Client address is loopback but we cannot bind the config address
         * - Client address and resolved config are not IPv6 equal
         */
        DEBUG_FPRINTF((stderr, "nodeid: %u, no match\n", id));
        break;

      case HostnameMatch::ok_wildcard:
        /* Config hostname is null or empty */
        node_matches.push_back({current_node_id, "", false});
        break;

      case HostnameMatch::ok_exact_match: {
        /* Config address resolvable
         * - Client address is loopback and we can bind the config address
         * - Client address and resolved config are IPv6 equal
         */
        unsigned int pos = 0;
        DEBUG_FPRINTF((stderr, "nodeid: %u, match\n", id));
        // Insert this node into the list ahead of the non-exact matches
        for (; pos < node_matches.size() && node_matches[pos].exact_match;
             pos++)
          ;
        node_matches.push({current_node_id, config_hostname, true}, pos);
        break;
      }
    }

    if (node_id) break; /* Found the only match */
  }
}

int MgmtSrvr::try_alloc(NodeId id, ndb_mgm_node_type type, Uint32 timeout_ms,
                        int &error_code, BaseString &error_string) {
  assert(type == NDB_MGM_NODE_TYPE_NDB || type == NDB_MGM_NODE_TYPE_API);

  const NDB_TICKS start = NdbTick_getCurrentTicks();
  while (true) {
    int res = alloc_node_id_req(id, type, timeout_ms);
    if (res == 0) {
      /* Node id allocation succeeded */
      g_eventLogger->debug("Allocated nodeid %u in cluster", id);
      assert(id > 0);
      return id;
    }
    if (res == NO_CONTACT_WITH_DB_NODES &&
        type == NDB_MGM_NODE_TYPE_API)
    {
      const Uint64 retry_timeout = 3000; // milliseconds
      const NDB_TICKS now = NdbTick_getCurrentTicks();
      const Uint64 elapsed = NdbTick_Elapsed(start, now).milliSec();
      if (elapsed > retry_timeout) {
        /*
          Have waited long enough time for data nodes to
          decide on a master, return error
        */
        g_eventLogger->debug(
            "Unable to allocate nodeid %u for API node "
            "in cluster (retried during %u milliseconds)",
            id, (unsigned)elapsed);
        error_string.appfmt("No contact with data nodes to get node id %u", id);
        error_code = NDB_MGM_ALLOCID_ERROR;
        return -1;
      }

      g_eventLogger->debug("Retrying allocation of nodeid %u...", id);
      NdbSleep_MilliSleep(1000);
      continue;
    }

    if (res == NO_CONTACT_WITH_DB_NODES && type == NDB_MGM_NODE_TYPE_NDB) {
      /*
        No reply from data node(s) -> use the requested nodeid
        so that data node can start
      */
      g_eventLogger->debug(
          "Nodeid %u for data node reserved locally "
          "since cluster was not available ",
          id);
      return id;
    }
    if (res == NODE_CURRENTLY_DEACTIVATED)
    {
      g_eventLogger->debug("Nodeid %u for data node not active currently", id);
      error_string.appfmt("Nodeid %u currently deactive", id);
      error_code = NDB_MGM_ALLOCID_ERROR;
      return -1;
    }

    /* Unspecified error */
    return 0;
  }

  assert(false);  // Never reached
  return 0;
}

/**
 * Minimum number of equally preferred API node id candidates in a scan
 * segment before the scan start is rotated by alloc_scan_offset().
 * Below this the traditional deterministic lowest-free-id order is
 * kept, so small configurations (typical test setups and existing
 * deployments) see unchanged node id assignment.
 */
static constexpr unsigned MIN_API_CANDIDATES_FOR_SCAN_SPREAD = 64;

/**
 * Compute the start offset for scanning a segment of equally preferred
 * node id candidates in try_alloc_from_list().
 *
 * Returns 0 (traditional order: lowest candidate first) except for API
 * node allocation over a large candidate segment. There the scan start
 * is rotated so that
 *  - different ndb_mgmd's derive well separated start points (own node
 *    id scaled by a large odd constant), and
 *  - consecutive allocations through the same ndb_mgmd advance the
 *    start position (round robin token).
 *
 * Without this every management server scans from the lowest free id,
 * so during mass API (re)connects concurrent sessions race for the
 * same candidate. Each lost race is discovered only after a
 * reservation round trip to the data node master
 * (AllocNodeIdRef::NodeReserved), serializing allocation. The rotation
 * makes concurrent scans start in different parts of the id space
 * while still visiting every candidate of the segment.
 *
 * @param type  Node type being allocated
 * @param count Number of candidates in the scan segment
 * @return      Start offset in [0, count), 0 unless spreading applies
 */
unsigned MgmtSrvr::alloc_scan_offset(ndb_mgm_node_type type, unsigned count) {
  if (type != NDB_MGM_NODE_TYPE_API ||
      count < MIN_API_CANDIDATES_FOR_SCAN_SPREAD) {
    return 0;
  }
  /* Relaxed ordering: tokens only need to differ between requests, no
   * synchronization with any other data is implied. */
  const Uint32 token =
      m_alloc_scan_token.fetch_add(1, std::memory_order_relaxed);
  /* 2654435761 = 2^32 / golden ratio (Knuth's multiplicative hash
   * constant), spreads small consecutive mgmd node ids far apart. */
  const Uint32 spread = Uint32(_ownNodeId) * 2654435761u + token;
  return spread % count;
}

/**
 * try_alloc_from_list
 *
 * returns :
 *    0 : Nodeid allocated
 *   -1 : Nodeid not available
 *   -2 : No contact with cluster
 */
int
MgmtSrvr::try_alloc_from_list(NodeId& nodeid,
                              ndb_mgm_node_type type,
                              Uint32 timeout_ms,
                              const Vector<PossibleNode>& nodes,
                              int& error_code,
                              BaseString& error_string)
{
  NodeBitmask active_nodes;
  {
    Guard g(m_local_config_mutex);
    m_local_config->get_nodemask(active_nodes);
  }

  /**
   * The candidate list holds exact host matches first, then wildcard
   * matches (see match_client_addr_to_config_nodes()). Preserve that
   * preference by scanning the segments in order, but rotate the start
   * position inside large segments (see alloc_scan_offset()). Every
   * candidate is still visited exactly once.
   */
  const unsigned num_nodes = nodes.size();
  unsigned num_exact = 0;
  while (num_exact < num_nodes && nodes[num_exact].exact_match) {
    num_exact++;
  }
  const unsigned num_wildcard = num_nodes - num_exact;
  const unsigned exact_offset = alloc_scan_offset(type, num_exact);
  const unsigned wildcard_offset = alloc_scan_offset(type, num_wildcard);

  for (unsigned i = 0; i < num_nodes; i++)
  {
    unsigned idx;
    if (i < num_exact) {
      /* num_exact > 0 in this branch, modulo is safe */
      idx = (i + exact_offset) % num_exact;
    } else {
      /* num_wildcard > 0 in this branch, modulo is safe */
      idx = num_exact + ((i - num_exact + wildcard_offset) % num_wildcard);
    }
    const unsigned id= nodes[idx].id;
    if (theFacade->ext_isConnected(id))
    {
      // Node is already reserved(connected via transporter)
      continue;
    }
    if (!active_nodes.get(id))
    {
      /* Node is deactivated, so not to be choosen as a free node id */
      continue;
    }

    NdbMutex_Lock(m_reserved_nodes_mutex);
    if (m_reserved_nodes.get(id)) {
      // Node is already reserved(locally in this node)
      NdbMutex_Unlock(m_reserved_nodes_mutex);
      continue;
    }

    /*
      Reserve the nodeid locally while checking if it can
      be allocated in the data nodes. The check can use up the whole
      timeout when the data nodes give no answer, see
      alloc_node_id_req(), so the reservation does not time out
      until the check is done, and a node failure does not release
      it, see release_failed_nodeid_reservation().
    */
    m_reserved_nodes.set(id, NodeIdReservations::NoTimeout);

    NdbMutex_Unlock(m_reserved_nodes_mutex);
    int res = try_alloc(id, type, timeout_ms, error_code, error_string);
    if (res > 0) {
      // Nodeid allocation succeeded
      nodeid = id;

      if (type == NDB_MGM_NODE_TYPE_API) {
        /*
          Release the local reservation(which was set to avoid that
          more than one thread asked for same nodeid) since it's
          now reserved in data node
        */
        release_local_nodeid_reservation(id);
      } else {
        /*
          Keep the local reservation until the data node connects,
          with the timeout from now. A reservation that timed out
          already would let another request allocate the nodeid once
          more before the data node connects.
        */
        Guard g(m_reserved_nodes_mutex);
        m_reserved_nodes.restart(id, timeout_ms);
      }

      return 0; /* Nodeid allocated */
    }

    /* Release the local reservation */
    release_local_nodeid_reservation(id);

    if (res < 0) {
      // Don't try any more nodes from the list
      return -2; /* No contact with cluster */
    }
  }
  return -1; /* Nodeid not available */
}

bool MgmtSrvr::alloc_node_id_impl(NodeId &nodeid, enum ndb_mgm_node_type type,
                                  const ndb_sockaddr *client_addr,
                                  int &error_code, BaseString &error_string,
                                  Uint32 timeout_s) {
  /* Skip all checks; just approve the requested node id. This error insert
     replaces the original behavior of the --no-nodeid-checks option.
  */
  if (ERROR_INSERTED(901)) {
    require(nodeid > 0);
    return true;
  }

  /* Error insert codes starting at 17000 -> temporary DNS error */
  if (ERROR_INSERTED(17000 + nodeid)) {
    error_code = NDB_MGM_ALLOCID_CONFIG_RETRY;
    error_string.appfmt("Error %d inserted", g_errorInsert);
    g_errorInsert = 0;  // clear error insert; succeed on retry
    return false;
  }

  /* Check the node id request. There are several stages of checks:
      1) Fundamental checks: is the cluster configuration available, does the
         requested id exist in it, does its configured type match the requested
         type?
      2) The address check: using the client's socket address, the configured
         hostnames, and the DNS, match the request to a configured hostname.
         This can be skipped using --skip-nodeid-address-checks.
      3) The distributed availability check: every running mgm and db node must
         confirm that the id is available (not currently connected, and not in
         failure handling).
  */

  /* 1) Fundamental checks */
  /* Don't allow allocation of this ndb_mgmd's nodeid */
  assert(_ownNodeId);
  if (nodeid == _ownNodeId) {
    // Fatal error
    error_code = NDB_MGM_ALLOCID_CONFIG_MISMATCH;
    if (type != NDB_MGM_NODE_TYPE_MGM) {
      /**
       * be backwards compatible wrt error messages
       */
      BaseString type_string, type_c_string;
      const char *alias, *str = nullptr;
      alias = ndb_mgm_get_node_type_alias_string(type, &str);
      type_string.assfmt("%s(%s)", alias, str);
      alias = ndb_mgm_get_node_type_alias_string(NDB_MGM_NODE_TYPE_MGM, &str);
      type_c_string.assfmt("%s(%s)", alias, str);
      error_string.appfmt("Id %d configured as %s, connect attempted as %s.",
                          nodeid, type_c_string.c_str(), type_string.c_str());
    } else {
      error_string.appfmt("Id %d is already allocated by this ndb_mgmd",
                          nodeid);
    }
    return false;
  }

  /* Make sure that config is confirmed before allocating nodeid */
  Uint32 timeout_ms = timeout_s * 1000;
  {
    const NDB_TICKS start = NdbTick_getCurrentTicks();
    BaseString getconfig_message;
    while (!m_config_manager->get_packed_config(type, 0, getconfig_message,
                                                true, nodeid)) {
      const NDB_TICKS now = NdbTick_getCurrentTicks();
      if (NdbTick_Elapsed(start, now).milliSec() > timeout_ms) {
        error_code = NDB_MGM_ALLOCID_ERROR;
        error_string.append(
            "Unable to allocate nodeid as configuration not yet confirmed");
        return false;
      }

      NdbSleep_MilliSleep(20);
    }
  }

  // Build list of nodes matching (type[, nodeid]), from configuration,
  // this is done as a separate step in order to hold the config mutex
  // only for a short time and also avoid holding it while resolving
  // addresses.
  Vector<ConfigNode> config_nodes;
  if (!build_node_type_list_from_config(nodeid, type, config_nodes, error_code,
                                        error_string)) {
    assert(error_string.length() > 0);
    return false;
  }

  if (config_nodes.size() == 0) {
    /* No nodes in config matching type [and nodeid] */
    error_code = NDB_MGM_ALLOCID_CONFIG_MISMATCH;
    if (nodeid != 0) {
      error_string.appfmt("No node defined with id=%d in config file.", nodeid);
      return false;
    } else {
      error_string.append("No nodes defined in config file.");
      return false;
    }
  }

  /* Choose subset of candidates matching client address */
  Vector<PossibleNode> nodes;

  /* 2) The address check */
  if (m_opts.nodeid_check_addr) {
    match_client_addr_to_config_nodes(nodeid, type, client_addr, config_nodes,
                                      nodes);
  } else if (nodeid) {
    nodes.push_back({nodeid, "", false});
  } else {
    error_string.appfmt(
        "nodeid-address-check disabled in management server. "
        "node id must be set explicitly in connectstring");
    error_code = NDB_MGM_ALLOCID_CONFIG_MISMATCH;
    return false;
  }

  if (nodes.size() == 0) {
    /**
     * No candidate node ids matched client address
     *
     * This could indicate :
     *   1 Temporary name resolution misalignment
     *   2 Permanent name resolution misalignment
     *   3 Attempt to connect from incorrect location
     *
     * To cover case 1, a temporary 'retry' error is returned rather
     * than a permanent error.
     */
    error_code = NDB_MGM_ALLOCID_CONFIG_RETRY;
    char addr_buf[NDB_ADDR_STRLEN];
    char *addr_str = Ndb_inet_ntop(client_addr, addr_buf, sizeof(addr_buf));

    if (nodeid != 0) {
      // Append error describing which host the faulty connection was from
      error_string.appfmt("Connection with id %d done from host ip %s,", nodeid,
                          addr_str);

      // Append error describing which was the expected host
      ndb_sockaddr config_addr;
      assert(config_nodes.size() == 1); /* Single matching nodeid from config */
      const char *config_hostname = config_nodes[0].hostname.c_str();
      int r_config_addr = Ndb_getAddr(&config_addr, config_hostname);
      char *addr_str = Ndb_inet_ntop(&config_addr, addr_buf, sizeof(addr_buf));
      error_string.appfmt(" not matching expected %s(%s).", config_hostname,
                          r_config_addr ? "lookup failed" : addr_str);
    } else {
      /* nodeid == 0 */
      error_string.appfmt(
          "Connection done from host ip %s, not matching any (resolved) "
          "configured address.",
          (client_addr) ? addr_str : "");
    }

    return false;
  }

  if (nodeid != 0)
  {
    NodeBitmask active_nodes;
    {
      Guard g(m_local_config_mutex);
      m_local_config->get_nodemask(active_nodes);
    }
    if (!active_nodes.get(nodeid))
    {
      g_eventLogger->debug("Nodeid %u deactivated, failed to alloc id",
                           nodeid);
      error_code = NDB_MGM_ALLOCID_ERROR;
      error_string.appfmt("Unable to allocate nodeid %u as node is"
                          " currently deactivated",
                          nodeid);
      return false;
    }
  }

  // Print list of possible nodes
  for (unsigned i = 0; i < nodes.size(); i++) {
    const PossibleNode &node = nodes[i];
    g_eventLogger->debug(" [%u]: %u, '%s', %d", (unsigned)i, node.id,
                         node.host.c_str(), node.exact_match);
  }

  // nodes.size() == 0 handled above
  assert(nodes.size() != 0);

  if (type == NDB_MGM_NODE_TYPE_MGM && nodes.size() > 1) {
    // mgmt server may only have one match
    error_string.appfmt(
        "Ambiguous node id's %d and %d. "
        "Suggest specifying node id in connectstring, "
        "or specifying unique host names in config file.",
        nodes[0].id, nodes[1].id);
    error_code = NDB_MGM_ALLOCID_CONFIG_MISMATCH;
    return false;
  }

  /* Check timeout of nodeid reservations for NDB */
  if (type == NDB_MGM_NODE_TYPE_NDB) {
    const NDB_TICKS now = NdbTick_getCurrentTicks();
    for (unsigned i = 0; i < nodes.size(); i++) {
      const NodeId ndb_nodeid = nodes[i].id;
      {
        Guard g(m_reserved_nodes_mutex);
        if (!m_reserved_nodes.has_timedout(ndb_nodeid, now)) continue;
      }

      // Found a timedout reservation
      if (theFacade->ext_isConnected(ndb_nodeid))
        continue;  // Still connected, ignore the timeout

      g_eventLogger->warning(
          "Found timedout nodeid reservation for %u, "
          "releasing it",
          ndb_nodeid);

      // Clear the reservation
      release_local_nodeid_reservation(ndb_nodeid);
    }
  }

  /* 3) The distributed availability check */
  const int try_alloc_rc = try_alloc_from_list(nodeid, type, timeout_ms, nodes,
                                               error_code, error_string);
  if (try_alloc_rc == 0) {
    if (type == NDB_MGM_NODE_TYPE_NDB) {
      /* Be ready to accept connections from this node */
      theFacade->ext_doConnect(nodeid);
    }

    return true;
  }

  if (try_alloc_rc == -1) {
    /*
      there are nodes with correct type available but
      allocation failed for some reason
    */
    if (nodeid) {
      if (error_code == 0) {
        error_string.appfmt("Id %d already allocated by another node.", nodeid);
      }
    } else {
      if (error_code == 0) {
        const char *alias, *str = nullptr;
        alias = ndb_mgm_get_node_type_alias_string(type, &str);
        /*
         * WARNING:
         * MySQL server uses this specific error message to determine
         * whether it should terminate during startup.
         * DO NOT modify or remove this error message.
         */
        error_string.appfmt("No free node id found for %s(%s).", alias, str);
      }
    }
    error_code = NDB_MGM_ALLOCID_ERROR;
  } else {
    assert(try_alloc_rc == -2); /* No contact with cluster */
    error_string.assfmt("Cluster not ready for nodeid allocation.");
  }
  return false;
}

bool MgmtSrvr::alloc_node_id(NodeId &nodeid, enum ndb_mgm_node_type type,
                             const ndb_sockaddr *client_addr, int &error_code,
                             BaseString &error_string, bool log_event,
                             Uint32 timeout_s) {
  char addr_buf[NDB_ADDR_STRLEN];
  const char *type_str = ndb_mgm_get_node_type_string(type);
  char *addr_str = Ndb_inet_ntop(client_addr, addr_buf, sizeof(addr_buf));

  error_code = 0;
  g_eventLogger->debug(
      "Trying to allocate nodeid for %s"
      "(nodeid: %u, type: %s)",
      addr_str, (unsigned)nodeid, type_str);

  DEBUG_FPRINTF((stderr, "Allocate nodeid %u for %s type: %s\n",
                 (unsigned)nodeid,
                 addr_str,
                 type_str));

  if (alloc_node_id_impl(nodeid, type, client_addr, error_code, error_string,
                         timeout_s)) {
    g_eventLogger->info("Nodeid %u allocated for %s at %s", (unsigned)nodeid,
                        type_str, addr_str);
    return true;
  }

  if (!log_event) return false;

  g_eventLogger->warning(
      "Unable to allocate nodeid for %s at %s. "
      "Returned error: '%s'",
      type_str, addr_str, error_string.c_str());

  return false;
}

bool MgmtSrvr::getNextNodeId(NodeId *nodeId,
                             enum ndb_mgm_node_type type) const {
  NodeId tmp = *nodeId;

  tmp++;
  /**
   * The bounds check must come first: the previous condition read
   * nodeTypes[tmp] before checking tmp < ABS_MAX_NODES, an out-of-bounds
   * read when tmp reached the last id.
   */
  while (tmp < ABS_MAX_NODES && nodeTypes[tmp] != type) tmp++;

  if (tmp >= ABS_MAX_NODES) {
    return false;
  }

  *nodeId = tmp;
  return true;
}

#include "Services.hpp"

void MgmtSrvr::eventReport(const Uint32 *theSignalData, Uint32 len,
                           const Uint32 *theData) {
  const EventReport *const eventReport = (const EventReport *)&theSignalData[0];

  NodeId nodeId = eventReport->getNodeId();
  Ndb_logevent_type type = eventReport->getEventType();
  // Log event
  g_eventLogger->log(type, theData, len, nodeId,
                     &m_event_listner[0].m_logLevel);
  m_event_listner.log(type, theData, len, nodeId);
}

/***************************************************************************
 * Backup
 ***************************************************************************/

int MgmtSrvr::startBackup(Uint32 &backupId, int waitCompleted,
                          Uint32 input_backupId, Uint32 backuppoint,
                          const char *encryption_password,
                          Uint32 password_length) {
  SignalSender ss(theFacade);
  ss.lock();  // lock will be released on exit

  NodeId nodeId = guess_master_node(ss);

  SimpleSignal ssig;
  BackupReq *req = CAST_PTR(BackupReq, ssig.getDataPtrSend());
  EncryptionKeyMaterial epd;
  /*
   * Single-threaded backup.  Set instance key 1.  In the kernel
   * this maps to main instance 0 or worker instance 1 (if MT LQH).
   */
  BlockNumber backupBlockNo = numberToBlock(BACKUP, 1);
  if (input_backupId > 0) {
    ssig.set(ss, TestOrd::TraceAPI, backupBlockNo, GSN_BACKUP_REQ,
             BackupReq::SignalLength);
    req->inputBackupId = input_backupId;
  } else
    ssig.set(ss, TestOrd::TraceAPI, backupBlockNo, GSN_BACKUP_REQ,
             BackupReq::SignalLength - 1);

  req->senderData = 19;
  req->backupDataLen = 0;
  assert(waitCompleted < 3);
  req->flags = waitCompleted & 0x3;
  if (backuppoint == 1) req->flags |= BackupReq::USE_UNDO_LOG;

  if (encryption_password != nullptr) {
    if (ndbd_support_backup_file_encryption(
            getNodeInfo(nodeId).m_info.m_version)) {
      epd.length = password_length;
      Uint32 section_size;
      if (ndbd_support_encryption_key_material(
              getNodeInfo(nodeId).m_info.m_version)) {
        if (password_length > epd.MAX_LENGTH)
          return BackupRef::EncryptionPasswordTooLong;
        memcpy(epd.data, encryption_password, password_length);
        section_size = epd.get_needed_words();
      } else {
        /*
         * For sending to old data nodes, version 8.0.28 and older, password
         * need to be null-terminated, and also need to have a nul in position
         * MAX_BACKUP_ENCRYPTION_PASSWORD_LENGTH.
         * And the section size must be exact
         * MAX_BACKUP_ENCRYPTION_PASSWORD_LENGTH + 8 bytes.
         */
        if (password_length > MAX_BACKUP_ENCRYPTION_PASSWORD_LENGTH)
          return BackupRef::EncryptionPasswordTooLong;
        memcpy(epd.data, encryption_password, password_length + 1);
        epd.data[MAX_BACKUP_ENCRYPTION_PASSWORD_LENGTH] = 0;

        section_size =
            ndb_ceil_div(4 + MAX_BACKUP_ENCRYPTION_PASSWORD_LENGTH + 4, 4);
      }

      ssig.ptr[0].p = (Uint32 *)&epd;
      ssig.ptr[0].sz = section_size;
      ssig.header.m_noOfSections = 1;
      req->flags |= BackupReq::ENCRYPTED_BACKUP;
    } else {
      return BackupRef::EncryptionNotSupported;
    }
  }

  int do_send = 1;
  while (1) {
    if (do_send) {
      nodeId = guess_master_node(ss);

      if (waitCompleted == 0 && ndbd_start_backup_nowait_reply(
                                    getNodeInfo(nodeId).m_info.m_version)) {
        req->flags |= BackupReq::NOWAIT_REPLY;
      } else {
        req->flags &= ~((Uint32)BackupReq::NOWAIT_REPLY);
      }

      if (ss.sendSignal(nodeId, &ssig) != SEND_OK) {
        return SEND_OR_RECEIVE_FAILED;
      }
      if (waitCompleted == 0 && !ndbd_start_backup_nowait_reply(
                                    getNodeInfo(nodeId).m_info.m_version)) {
        return 0;
      }
      do_send = 0;
    }
    SimpleSignal *signal = ss.waitFor();

    int gsn = signal->readSignalNumber();
    switch (gsn) {
      case GSN_BACKUP_CONF: {
        /*
         * BACKUP NOWAIT case.
         * BACKUP_CONF received from Backup. It is only used to confirm that
         * the node is the master node and the backup can proceed.
         * No more feedback expected from data node in this case.
         */
        if (waitCompleted == 0) {
          return 0;
        }

        /*
         * BACKUP WAIT case.
         */
        const BackupConf *const conf =
            CAST_CONSTPTR(BackupConf, signal->getDataPtr());
#ifdef VM_TRACE
        ndbout_c("Backup(%d) master is %d", conf->backupId,
                 refToNode(signal->header.theSendersBlockRef));
#endif
        backupId = conf->backupId;
        if (waitCompleted == 1) return 0;
        // wait for next signal
        break;
      }
      case GSN_BACKUP_COMPLETE_REP: {
        const BackupCompleteRep *const rep =
            CAST_CONSTPTR(BackupCompleteRep, signal->getDataPtr());
#ifdef VM_TRACE
        ndbout_c("Backup(%d) completed", rep->backupId);
#endif
        backupId = rep->backupId;
        return 0;
      }
      case GSN_BACKUP_REF: {
        const BackupRef *const ref =
            CAST_CONSTPTR(BackupRef, signal->getDataPtr());
        if (ref->errorCode == BackupRef::IAmNotMaster) {
          m_master_node = nodeId = refToNode(ref->masterRef);
#ifdef VM_TRACE
          ndbout_c("I'm not master resending to %d", nodeId);
#endif
          do_send = 1;  // try again
          if (!getNodeInfo(nodeId).m_alive) m_master_node = nodeId = 0;
          continue;
        }
        return ref->errorCode;
      }
      case GSN_BACKUP_ABORT_REP: {
        const BackupAbortRep *const rep =
            CAST_CONSTPTR(BackupAbortRep, signal->getDataPtr());
#ifdef VM_TRACE
        ndbout_c("Backup %d aborted", rep->backupId);
#endif
        return rep->reason;
      }
      case GSN_NF_COMPLETEREP: {
        const NFCompleteRep *const rep =
            CAST_CONSTPTR(NFCompleteRep, signal->getDataPtr());
#ifdef VM_TRACE
        ndbout_c("Node %d fail completed", rep->failedNodeId);
#endif
        if (rep->failedNodeId == nodeId || waitCompleted == 1) return 1326;
        // wait for next signal
        // master node will report aborted backup
        break;
      }
      case GSN_NODE_FAILREP: {
        Uint32 len;
        const Uint32 *nbm =
            node_failrep_mask(signal->header, signal->ptr, len);

        if (BitmaskImpl::safe_get(len, nbm, nodeId) || waitCompleted == 1)
          return 1326;
        // wait for next signal
        // master node will report aborted backup
        break;
      }
      case GSN_API_REGCONF:
      case GSN_TAKE_OVERTCCONF:
      case GSN_CONNECT_REP:
        continue;
      default:
        report_unknown_signal(signal);
        return SEND_OR_RECEIVE_FAILED;
    }
  }
}

int MgmtSrvr::abortBackup(Uint32 backupId) {
  SignalSender ss(theFacade);
  ss.lock();  // lock will be released on exit

  bool next;
  NodeId nodeId = 0;
  while ((next = getNextNodeId(&nodeId, NDB_MGM_NODE_TYPE_NDB)) == true &&
         getNodeInfo(nodeId).m_alive == false)
    ;

  if (!next) {
    return NO_CONTACT_WITH_DB_NODES;
  }

  SimpleSignal ssig;

  AbortBackupOrd *ord = CAST_PTR(AbortBackupOrd, ssig.getDataPtrSend());
  /*
   * Single-threaded backup.  Set instance key 1.  In the kernel
   * this maps to main instance 0 or worker instance 1 (if MT LQH).
   */
  BlockNumber backupBlockNo = numberToBlock(BACKUP, 1);
  ssig.set(ss, TestOrd::TraceAPI, backupBlockNo, GSN_ABORT_BACKUP_ORD,
           AbortBackupOrd::SignalLength);

  ord->requestType = AbortBackupOrd::ClientAbort;
  ord->senderData = 19;
  ord->backupId = backupId;

  return ss.sendSignal(nodeId, &ssig) == SEND_OK ? 0 : SEND_OR_RECEIVE_FAILED;
}

int MgmtSrvr::setDbParameter(int node, int param, const char *value,
                             BaseString &msg) {
  Guard g(m_local_config_mutex);

  /**
   * Check parameter
   */
  ConfigIter iter(m_local_config, CFG_SECTION_NODE);
  if (iter.first() != 0) {
    msg.assign("Unable to find node section (iter.first())");
    return -1;
  }

  Uint32 type = NODE_TYPE_DB + 1;
  if (node != 0) {
    // Set parameter only in the specified node
    if (iter.find(CFG_NODE_ID, node) != 0) {
      msg.assign("Unable to find node (iter.find())");
      return -1;
    }
    if (iter.get(CFG_TYPE_OF_SECTION, &type) != 0) {
      msg.assign("Unable to get node type(iter.get(CFG_TYPE_OF_SECTION))");
      return -1;
    }
  } else {
    // Set parameter in all DB nodes
    do {
      if (iter.get(CFG_TYPE_OF_SECTION, &type) != 0) {
        msg.assign("Unable to get node type(iter.get(CFG_TYPE_OF_SECTION))");
        return -1;
      }
      if (type == NODE_TYPE_DB) break;
    } while (iter.next() == 0);
  }

  if (type != NODE_TYPE_DB) {
    msg.assfmt("Invalid node type or no such node (%d %d)", type, NODE_TYPE_DB);
    return -1;
  }

  int p_type = 0;
  unsigned val_32 = 0;
  Uint64 val_64 = 0;
  const char * val_char = nullptr;
  do {
    if(iter.get(param, &val_32) == 0){
      val_32 = atoi(value);
      break;
    }

    p_type++;
    if (iter.get(param, &val_64) == 0) {
      val_64 = my_strtoll(value, 0, 10);
      break;
    }
    p_type++;
    if (iter.get(param, &val_char) == 0) {
      val_char = value;
      break;
    }
    msg.assign("Could not get parameter");
    return -1;
  } while (0);

  bool res = false;
  do {
    int ret = iter.get(CFG_TYPE_OF_SECTION, &type);
    assert(ret == 0);

    if (type != NODE_TYPE_DB) continue;

    Uint32 node = 0;
    ret = iter.get(CFG_NODE_ID, &node);
    assert(ret == 0);

    ConfigValues::Iterator i2(m_local_config->m_configuration->m_config_values,
                              iter.m_config);
    switch (p_type) {
      case 0:
        res = i2.set(param, val_32);
        ndbout_c("Updating node %d param: %d to %d", node, param, val_32);
        break;
      case 1:
        res = i2.set(param, val_64);
        ndbout_c("Updating node %d param: %d to %u", node, param, val_32);
        break;
      case 2:
        res = i2.set(param, val_char);
        ndbout_c("Updating node %d param: %d to %s", node, param, val_char);
        break;
      default:
        require(false);
    }
    require(res);
  } while (node == 0 && iter.next() == 0);

  msg.assign("Success");
  return 0;
}

int MgmtSrvr::setConnectionDbParameter(int node1, int node2, int param,
                                       int value, BaseString &msg) {
  DBUG_ENTER("MgmtSrvr::setConnectionDbParameter");
  DBUG_PRINT("enter", ("node1: %d, node2: %d, param: %d, value: %d", node1,
                       node2, param, value));

  // This function only supports setting dynamic ports
  if (param != CFG_CONNECTION_SERVER_PORT) {
    msg.assign("Only param CFG_CONNECTION_SERVER_PORT can be set");
    DBUG_RETURN(-1);
  }

  if (!m_config_manager->set_dynamic_port(node1, node2, value, msg))
    DBUG_RETURN(-1);

  DBUG_PRINT("exit", ("Set parameter(%d) to %d for %d -> %d", param, value,
                      node1, node2));
  DBUG_RETURN(1);
}

bool MgmtSrvr::setDynamicPorts(int node, DynPortSpec ports[],
                               unsigned num_ports, BaseString &msg) {
  return m_config_manager->set_dynamic_ports(node, ports, num_ports, msg);
}

int MgmtSrvr::getConnectionDbParameter(int node1, int node2, int param,
                                       int *value, BaseString &msg) {
  DBUG_ENTER("MgmtSrvr::getConnectionDbParameter");
  DBUG_PRINT("enter", ("node1: %d, node2: %d, param: %d", node1, node2, param));

  // This function only supports asking about dynamic ports
  if (param != CFG_CONNECTION_SERVER_PORT) {
    msg.assign("Only param CFG_CONNECTION_SERVER_PORT can be retrieved");
    DBUG_RETURN(-1);
  }

  if (!m_config_manager->get_dynamic_port(node1, node2, value, msg))
    DBUG_RETURN(-1);

  DBUG_PRINT("exit", ("Return parameter(%d): %u for %d -> %d, msg: %s", param,
                      *value, node1, node2, msg.c_str()));
  DBUG_RETURN(1);
}

bool MgmtSrvr::transporter_connect(NdbSocket &&socket, BaseString &msg,
                                   bool &log_failure) {
  DBUG_ENTER("MgmtSrvr::transporter_connect");
  TransporterRegistry *tr = theFacade->get_registry();
  if (!tr->connect_server(std::move(socket), msg, log_failure)) {
    DBUG_RETURN(false);
  }

  /**
   * TransporterRegistry::update_connections() is responsible
   * for doing the final step of bringing the connection into
   * CONNECTED state when it detects it 'isConnected()'.
   * This is required due to all such state changes has to
   * be synchroniced with ::performReceive().
   * To speed up CONNECTED detection, we request it to
   * happen ASAP. (There is no guarantee when it happen though)
   */
  theFacade->request_connection_check();
  DBUG_RETURN(true);
}

bool MgmtSrvr::connect_to_self() {
  BaseString buf;
  NdbMgmHandle mgm_handle = ndb_mgm_create_handle();

  buf.assfmt("%s %u", m_opts.bind_address ? m_opts.bind_address : "localhost",
             m_port);
  ndb_mgm_set_connectstring(mgm_handle, buf.c_str());

  ndb_mgm_set_ssl_ctx(mgm_handle, tlsKeyManager()->ctx());
  if (ndb_mgm_connect_tls(mgm_handle, 0, 0, 0, m_client_tls_req) < 0) {
    g_eventLogger->warning("%d %s", ndb_mgm_get_latest_error(mgm_handle),
                           ndb_mgm_get_latest_error_desc(mgm_handle));
    ndb_mgm_destroy_handle(&mgm_handle);
    return false;
  }
  // TransporterRegistry now owns the handle and will destroy it.
  theFacade->get_registry()->set_mgm_handle(mgm_handle);

  return true;
}

bool MgmtSrvr::change_config(Config &new_config, BaseString &msg) {
  SignalSender ss(theFacade);
  ss.lock();

  NodeBitmask mgm_nodes;
  {
    Guard g(m_local_config_mutex);
    m_local_config->get_nodemask(mgm_nodes, NDB_MGM_NODE_TYPE_MGM);
  }

  NodeId nodeId = ss.find_confirmed_node(mgm_nodes);
  if (nodeId == 0) {
    msg = "INTERNAL ERROR Could not find any mgmd!";
    return false;
  }

  bool v2;
  {
    const trp_node node = ss.getNodeInfo(nodeId);
    v2 = ndb_config_version_v2(node.m_info.m_version);
  }
  SimpleSignal ssig;
  UtilBuffer buf;
  new_config.pack(buf, v2);
  ssig.ptr[0].p = (Uint32 *)buf.get_data();
  ssig.ptr[0].sz = (buf.length() + 3) / 4;
  ssig.header.m_noOfSections = 1;

  ConfigChangeReq *req = CAST_PTR(ConfigChangeReq, ssig.getDataPtrSend());
  req->length = buf.length();

  if (ss.sendFragmentedSignal(nodeId, ssig, MGM_CONFIG_MAN,
                              GSN_CONFIG_CHANGE_REQ,
                              ConfigChangeReq::SignalLength) != 0) {
    msg.assfmt(
        "Could not start configuration change, send to "
        "node %d failed",
        nodeId);
    return false;
  }
  mgm_nodes.clear(nodeId);

  bool done = false;
  while (!done) {
    SimpleSignal *signal = ss.waitFor();

    switch (signal->readSignalNumber()) {
      case GSN_CONFIG_CHANGE_CONF:
        done = true;
        break;
      case GSN_CONFIG_CHANGE_REF: {
        const ConfigChangeRef *const ref =
            CAST_CONSTPTR(ConfigChangeRef, signal->getDataPtr());
        g_eventLogger->debug("Got CONFIG_CHANGE_REF, error: %d",
                             ref->errorCode);
        switch (ref->errorCode) {
          case ConfigChangeRef::NotMaster: {
            // Retry with next node if any
            NodeId nodeId = ss.find_confirmed_node(mgm_nodes);
            if (nodeId == 0) {
              msg = "INTERNAL ERROR Could not find any mgmd!";
              return false;
            }
            {
              const trp_node node = ss.getNodeInfo(nodeId);
              bool v2_new = ndb_config_version_v2(node.m_info.m_version);
              if (v2 != v2_new) {
                /**
                 * Free old buffer and create a new one.
                 */
                buf.assign(nullptr, 0);
                require(new_config.pack(buf, v2_new));
                v2 = v2_new;
              }
            }
            req->length = buf.length();
            ssig.ptr[0].p = (Uint32 *)buf.get_data();
            ssig.ptr[0].sz = (buf.length() + 3) / 4;
            ssig.header.m_noOfSections = 1;
            if (ss.sendFragmentedSignal(nodeId, ssig, MGM_CONFIG_MAN,
                                        GSN_CONFIG_CHANGE_REQ,
                                        ConfigChangeReq::SignalLength) != 0) {
              msg.assfmt(
                  "Could not start configuration change, send to "
                  "node %d failed",
                  nodeId);
              return false;
            }
            mgm_nodes.clear(nodeId);
            break;
          }

          default:
            msg = ConfigChangeRef::errorMessage(ref->errorCode);
            return false;
        }

        break;
      }

      case GSN_API_REGCONF:
      case GSN_TAKE_OVERTCCONF:
      case GSN_CONNECT_REP:
        // Ignore;
        break;

      case GSN_NODE_FAILREP:
        // ignore, NF_COMPLETEREP will come
        break;

      case GSN_NF_COMPLETEREP: {
        NodeId nodeId = refToNode(signal->header.theSendersBlockRef);
        msg.assign("Node %d failed during configuration change", nodeId);
        return false;
        break;
      }

      default:
        report_unknown_signal(signal);
        return false;
    }
  }
  g_eventLogger->info("Config change completed");
  return true;
}

void MgmtSrvr::print_config(const char *section_filter, NodeId nodeid_filter,
                            const char *param_filter, NdbOut &out) {
  Guard g(m_local_config_mutex);
  m_local_config->print(section_filter, nodeid_filter, param_filter, out);
}

bool MgmtSrvr::reload_config(const char *config_filename, bool mycnf,
                             BaseString &msg) {
  if (config_filename && mycnf) {
    msg = "ERROR: Both mycnf and config_filename is not supported";
    return false;
  }

  if (config_filename) {
    if (m_opts.mycnf) {
      msg.assfmt(
          "ERROR: Can't switch to use config.ini '%s' when "
          "node was started from my.cnf",
          config_filename);
      return false;
    }
  } else {
    if (mycnf) {
      // Reload from my.cnf
      if (!m_opts.mycnf) {
        if (m_opts.config_filename) {
          msg.assfmt(
              "ERROR: Can't switch to use my.cnf when "
              "node was started from '%s'",
              m_opts.config_filename);
          return false;
        }
      }
    } else {
      /* No config file name supplied and not told to use mycnf */
      if (m_opts.config_filename) {
        g_eventLogger->info("No config file name supplied, using '%s'",
                            m_opts.config_filename);
        config_filename = m_opts.config_filename;
      } else {
        msg = "ERROR: Neither config file name or mycnf available";
        return false;
      }
    }
  }

  Config *new_conf_ptr = ConfigManager::load_config(
      config_filename, mycnf, msg, m_opts.cluster_config_suffix);
  if (new_conf_ptr == nullptr) return false;
  Config new_conf(new_conf_ptr);

  {
    Guard g(m_local_config_mutex);

    /* Copy the necessary values from old to new config */
    if (!new_conf.setGeneration(m_local_config->getGeneration()) ||
        !new_conf.setName(m_local_config->getName()) ||
        !new_conf.setPrimaryMgmNode(m_local_config->getPrimaryMgmNode())) {
      msg = "Failed to initialize reloaded config";
      return false;
    }
  }

  if (!change_config(new_conf, msg)) return false;
  return true;
}

void MgmtSrvr::show_variables(NdbOut &out) {
  out << "daemon: " << yes_no(m_opts.daemon) << endl;
  out << "non_interactive: " << yes_no(m_opts.non_interactive) << endl;
  out << "interactive: " << yes_no(m_opts.interactive) << endl;
  out << "config_filename: " << str_null(m_opts.config_filename) << endl;
  out << "mycnf: " << yes_no(m_opts.mycnf) << endl;
  out << "bind_address: " << str_null(m_opts.bind_address) << endl;
  out << "check_address: " << yes_no(m_opts.nodeid_check_addr) << endl;
  out << "print_full_config: " << yes_no(m_opts.print_full_config) << endl;
  out << "configdir: " << str_null(m_opts.configdir) << endl;
  out << "config_cache: " << yes_no(m_opts.config_cache) << endl;
  out << "verbose: " << yes_no(m_opts.verbose) << endl;
  out << "reload: " << yes_no(m_opts.reload) << endl;

  out << "nodeid: " << _ownNodeId << endl;
  out << "blocknumber: " << hex << _blockNumber << endl;
  out << "own_reference: " << hex << _ownReference << endl;
  out << "port: " << m_port << endl;
  out << "need_restart: " << m_need_restart << endl;
  out << "is_stop_thread: " << _isStopThread << endl;
  out << "log_level_thread_sleep: " << _logLevelThreadSleep << endl;
  out << "master_node: " << m_master_node << endl;
}

void MgmtSrvr::make_sync_req(SignalSender &ss, Uint32 nodeId) {
  /**
   * This subroutine is used to make a async request(error insert/dump)
   *   "more" synchronous, i.e increasing the likelihood that
   *   the async request has really reached the destination
   *   before returning to the api
   *
   * I.e it's a work-around...
   *
   */
  SimpleSignal ssig;
  SyncReq *req = CAST_PTR(SyncReq, ssig.getDataPtrSend());
  req->senderRef = ss.getOwnRef();
  req->senderData = 12;
  req->prio = 1;  // prio b
  ssig.set(ss, TestOrd::TraceAPI, CMVMI, GSN_SYNC_REQ, SyncReq::SignalLength);

  if (ss.sendSignal(nodeId, &ssig) != SEND_OK) {
    return;
  }

  while (true) {
    SimpleSignal *signal = ss.waitFor();

    int gsn = signal->readSignalNumber();
    switch (gsn) {
      case GSN_SYNC_REF:
      case GSN_SYNC_CONF:
        return;

      case GSN_NF_COMPLETEREP: {
        const NFCompleteRep *const rep =
            CAST_CONSTPTR(NFCompleteRep, signal->getDataPtr());
        if (rep->failedNodeId == nodeId) return;
        break;
      }

      case GSN_NODE_FAILREP: {
        Uint32 len;
        const Uint32 *nbm =
            node_failrep_mask(signal->header, signal->ptr, len);

        if (BitmaskImpl::safe_get(len, nbm, nodeId)) return;
        break;
      }
      case GSN_API_REGCONF:
      case GSN_TAKE_OVERTCCONF:
      case GSN_CONNECT_REP:
        break;
      default:
        return;
    }
  }
}

/**
 * Remove any events already collected from a node which is no longer
 * part of the report, its report should not be partial.
 */
static void remove_events_from_node(Vector<SimpleSignal> &events,
                                    NodeId nodeId) {
  for (unsigned j = 0; j < events.size(); j++) {
    const SimpleSignal &ssig = events[j];
    if (refToNode(ssig.header.theSendersBlockRef) == nodeId) {
      events.erase(j);
      j--;
    }
  }
}

bool MgmtSrvr::request_events(NdbNodeBitmask nodes, Uint32 reports_per_node,
                              Uint32 dump_type, Uint32 event_type,
                              Vector<SimpleSignal> &events) {
  int nodes_counter[ABS_MAX_NDB_NODES];
  Uint32 connect_count[ABS_MAX_NDB_NODES];
  SignalSender ss(theFacade);
  ss.lock();

  // Send the dump command to all requested NDB nodes
  const bool all = nodes.isclear();
  for (int i = 1; i < ABS_MAX_NDB_NODES; i++) {
    // Check if node should be involved
    if (!all && !nodes.get(i)) continue;

    // Only request from confirmed DB nodes
    const trp_node node = ss.getNodeInfo(i);
    if (node.m_info.getType() != NodeInfo::DB || !node.is_confirmed()) {
      nodes.clear(i);
      continue;
    }

    SimpleSignal ssig;
    DumpStateOrd *const dumpOrd = (DumpStateOrd *)ssig.getDataPtrSend();

    dumpOrd->args[0] = dump_type;
    dumpOrd->args[1] = ss.getOwnRef();  // Return to sender

    if (ss.sendSignal(i, ssig, CMVMI, GSN_DUMP_STATE_ORD, 2) == SEND_OK) {
      nodes.set(i);
      nodes_counter[i] = (int)reports_per_node;
      connect_count[i] = node.m_info.m_connectCount;
    } else {
      // Nothing sent, don't wait for a reply from this node
      nodes.clear(i);
    }
  }

  /**
   * Wait for the replies.
   *
   * A node is removed from the set of nodes waited for when it has
   * delivered its report(s), when NODE_FAILREP arrives for it or when
   * it is found (checked once per second) to no longer be a confirmed
   * node of the same incarnation as the one the request was sent to.
   * The wait must thus never depend solely on a NODE_FAILREP being
   * delivered to this particular SignalSender, since there is no
   * timeout on the client side that is shorter than the mgmapi
   * timeout (60 seconds by default) and a session thread stuck here
   * never returns to serve the client.
   *
   * EVENT_REPs that are not expected, i.e. from a node not waited for
   * or of another event type than requested, are ignored. EVENT_REP is
   * a fire-and-forget signal, and the block number of the SignalSender
   * is reused by the next command as soon as this function returns.
   * A late reply, e.g. from a node restarting while the report commands
   * are executed, must therefore not be treated as an error.
   */
  while (!nodes.isclear()) {
    SimpleSignal *signal = ss.waitFor(1000);
    if (signal == nullptr) {
      // Timeout, check that the nodes waited for can still reply
      for (Uint32 i = nodes.find_first(); i != NdbNodeBitmask::NotFound;
           i = nodes.find_next(i + 1)) {
        const trp_node node = ss.getNodeInfo(i);
        if (!node.is_confirmed() ||
            node.m_info.m_connectCount != connect_count[i]) {
          g_eventLogger->info(
              "Node %u disconnected while waiting for its reply to "
              "DUMP %u, it is not included in the report",
              i, dump_type);
          remove_events_from_node(events, i);
          nodes.clear(i);
        }
      }
      continue;
    }

    switch (signal->readSignalNumber()) {
      case GSN_EVENT_REP: {
        /**
         * This EVENT_REP receives all infoEvent and eventLog messages that
         * ARE generated through a DUMP command.
         */
        const NodeId nodeid = refToNode(signal->header.theSendersBlockRef);
        const EventReport *const event =
            (const EventReport *)signal->getDataPtr();

        if (nodeid >= ABS_MAX_NDB_NODES || !nodes.get(nodeid) ||
            (Uint32)event->getEventType() != event_type) {
          // Not a reply which is waited for, ignore it
          g_eventLogger->info(
              "Ignoring unexpected EVENT_REP type %u from node %u while "
              "waiting for replies of type %u to DUMP %u",
              (Uint32)event->getEventType(), nodeid, event_type, dump_type);
          break;
        }

        if (event_type == NDB_LE_SavedEvent && signal->getDataPtr()[1] == 0) {
          // End of stream marker, the last report from this node
          nodes_counter[nodeid] = 1;
        } else {
          // Save signal
          events.push_back(SimpleSignal(*signal));
        }

        // Check if node is done
        nodes_counter[nodeid]--;
        if (nodes_counter[nodeid] == 0) nodes.clear(nodeid);

        break;
      }

      case GSN_NODE_FAILREP: {
        // only care about data-nodes: ids beyond NdbNodeBitmask are dropped
        NdbNodeBitmask failed;
        node_failrep_get_mask(signal, failed);
        for (Uint32 i = failed.find_first(); i != NdbNodeBitmask::NotFound;
             i = failed.find_next(i + 1)) {
          nodes.clear(i);

          // Remove any previous reports from this node
          // it should not be reported
          remove_events_from_node(events, i);
        }
        break;
      }

      default:
        // Ignore all other signals
        break;
    }
  }
  ss.unlock();

  return true;
}

void MgmtSrvr::tls_stat_increment(unsigned int idx) {
  if (idx < sizeof(m_tls_stats)) m_tls_stats[idx]++;
}

void MgmtSrvr::tls_stat_decrement(unsigned int idx) {
  if (idx < sizeof(m_tls_stats)) m_tls_stats[idx]--;
}

/**
 * USER and USER ALIAS names are stored as "$name" in a MAX_DB_NAME_SIZE
 * buffer with its NUL, so a name holds at most MAX_DB_NAME_SIZE - 2 bytes,
 * and a name that begins with '$' would be taken for the stored form.
 * Returns 0 or the error code.
 */
static Uint32 check_user_name(const char *name) {
  const size_t len = strnlen(name, MAX_DB_NAME_SIZE);
  if (len > MAX_DB_NAME_SIZE - 2) {
    return DropDatabaseRef::DatabaseNameTooLong;
  }
  if (len == 0 || name[0] == '$') {
    return CreateTableRef::InvalidFormat;
  }
  return 0;
}

int MgmtSrvr::check_quota_version(bool is_user) {
  Uint32 min_version = theFacade->getMinDbNodeVersion();
  if (!ndbd_rate_limit_supported(min_version))
    return -1;
  if (!is_user)
    return 0;
  if (!ndbd_support_user_rate_limits(min_version))
    return -1;
  return 0;
}

/**
 * USER ALIAS and USER CAPACITY need every data node to support them, and
 * the first release that does differs per release line, so the minimum
 * data node version cannot decide: each connected data node is checked.
 * Returns 0, or USER_ALIAS_NOT_SUPPORTED with the first data node that
 * lacks support in unsupported_node (0 when the cluster minimum already
 * fails). A data node that joins later on an older release is a
 * downgrade, which needs every alias dropped first.
 */
int MgmtSrvr::check_user_alias_version(NodeId &unsupported_node) {
  unsupported_node = 0;
  if (check_quota_version(true)) {
    return USER_ALIAS_NOT_SUPPORTED;
  }
  for (NodeId nodeId = 0; getNextNodeId(&nodeId, NDB_MGM_NODE_TYPE_NDB);) {
    const trp_node &node = getNodeInfo(nodeId);
    if (node.is_confirmed() &&
        !ndbd_support_user_alias_v2(node.m_info.m_version)) {
      unsupported_node = nodeId;
      return USER_ALIAS_NOT_SUPPORTED;
    }
  }
  return 0;
}

/* The refusal check_user_alias_version gives, in a reply that has rows. */
static void print_user_alias_unsupported(NdbOut &out, NodeId nodeId) {
  if (nodeId == 0) {
    out << "result: User aliases not supported in this cluster" << endl;
  } else {
    out << "result: Data node " << nodeId << " does not support user aliases"
        << endl;
  }
  out << "error_code: " << USER_ALIAS_NOT_SUPPORTED << endl;
  out << endl;
}

int
MgmtSrvr::set_quotas(const char *database_name,
                     bool is_user,
                     Uint32 in_memory_size,
                     Uint32 on_disk_size,
                     Uint32 rate_per_sec,
                     Uint32 max_transaction_size,
                     Uint32 max_parallel_transactions,
                     Uint32 max_parallel_complex_queries,
                     NdbOut& out) {
  int res;
  SignalSender ss(theFacade);
  ss.lock();

  Uint32 transId = rand();
  Uint32 transKey;
  NodeId nodeId;

  if ((res = check_quota_version(is_user))) {
    out << "result: Quotas not supported in this cluster, requires 24.10.18"
        << endl;
    out << "error_code: " << 4572 << endl;
    out << endl;
    return res;
  }
  if ((res = startSchemaTrans(ss, nodeId, transId, transKey))) {
    return res;
  }

  SimpleSignal ssig;
  ssig.header.m_noOfSections = 1;

  CreateDatabaseReq* req =
    CAST_PTR(CreateDatabaseReq, ssig.getDataPtrSend());

  req->transId = transId;
  req->transKey = transKey;
  req->requestInfo = is_user;
  req->requestType = DictTabInfo::Database;
  req->databaseId = 0;
  req->databaseVersion = 0;
  req->senderData = 78;
  req->senderRef = ss.getOwnRef();

  DictDatabaseInfo::Database db_obj;
  db_obj.init();

  Uint32 db_name_len = strnlen(database_name, MAX_DB_NAME_SIZE + 1);
  Uint32 name_err = 0;
  if (is_user) {
    name_err = check_user_name(database_name);
  } else if (db_name_len > MAX_DB_NAME_SIZE) {
    name_err = DropDatabaseRef::DatabaseNameTooLong;
  }
  if (name_err) {
    endSchemaTrans(ss, nodeId, transId, transKey,
                   SchemaTransEndReq::SchemaTransAbort);
    return name_err;
  }
  memcpy(&db_obj.DatabaseName[0], database_name, db_name_len);
  db_obj.DatabaseType = DictTabInfo::Database;
  /**
   * is_user must travel in the packed properties: the schema op
   * framework does not propagate the signal's requestInfo to the
   * parse functions (startClientReq only copies requestType).
   */
  db_obj.IsUser = is_user;
  db_obj.DatabaseId = 0;      //Ignored
  db_obj.DatabaseVersion = 0; //Ignored
  db_obj.InMemorySize = in_memory_size;
  db_obj.DiskSpaceSize = on_disk_size;
  db_obj.RatePerSec = rate_per_sec;
  db_obj.MaxTransactionSize = max_transaction_size;
  db_obj.MaxParallelTransactions = max_parallel_transactions;
  db_obj.MaxParallelComplexQueries = max_parallel_complex_queries;

  UtilBuffer util_buffer;
  UtilBufferWriter w(util_buffer);
  SimpleProperties::UnpackStatus s;
  s = SimpleProperties::pack(w,
                             &db_obj,
			     DictDatabaseInfo::Mapping,
			     DictDatabaseInfo::MappingSize);
  require(s == SimpleProperties::Eof);

  ssig.ptr[0].p = (const Uint32*)util_buffer.get_data();
  ssig.ptr[0].sz = util_buffer.length() / 4;

  if (ss.sendFragmentedSignal(nodeId,
                              ssig,
                              DBDICT,
                              GSN_CREATE_DATABASE_REQ,
                              CreateDatabaseReq::SignalLength) != SEND_OK) {
    return SEND_OR_RECEIVE_FAILED;
  }

  bool wait = true;
  while (wait) {
    SimpleSignal *signal = ss.waitFor();
    int gsn = signal->readSignalNumber();
    switch (gsn) {
      case GSN_CREATE_DATABASE_CONF:
      {
        wait = false;
        break;
      }
      case GSN_CREATE_DATABASE_REF:
      {
        const CreateDatabaseRef * ref =
          CAST_CONSTPTR(CreateDatabaseRef, signal->getDataPtr());
        Uint32 err = ref->errorCode;
        endSchemaTrans(ss, nodeId, transId, transKey,
                       SchemaTransEndReq::SchemaTransAbort);
        return err;
      }
      case GSN_NF_COMPLETEREP:
        // ignore
        break;
      case GSN_NODE_FAILREP:
      {
        if (node_failrep_has_node(signal, nodeId)) {
          return SchemaTransBeginRef::Nodefailure;
        }
        break;
      }
      case GSN_API_REGCONF:
      case GSN_TAKE_OVERTCCONF:
      case GSN_CONNECT_REP:
        break;
      default:
        report_unknown_signal(signal);
        return SEND_OR_RECEIVE_FAILED;
    }
  }
  return endSchemaTrans(ss, nodeId, transId, transKey, 0);
}

int
MgmtSrvr::alter_quotas(const char *database_name,
                       bool is_user,
                       Uint32 in_memory_size,
                       Uint32 on_disk_size,
                       Uint32 rate_per_sec,
                       Uint32 max_transaction_size,
                       Uint32 max_parallel_transactions,
                       Uint32 max_parallel_complex_queries,
                       NdbOut& out) {
  int res;
  SignalSender ss(theFacade);
  ss.lock();

  Uint32 transId = rand();
  Uint32 transKey;
  NodeId nodeId;

  if ((res = check_quota_version(is_user))) {
    out << "result: Quotas not supported in this cluster, requires 24.10.18"
        << endl;
    out << "error_code: " << 4572 << endl;
    out << endl;
    return res;
  }
  if ((res = startSchemaTrans(ss, nodeId, transId, transKey))) {
    return res;
  }

  SimpleSignal ssig;
  ssig.header.m_noOfSections = 1;

  AlterDatabaseReq* req =
    CAST_PTR(AlterDatabaseReq, ssig.getDataPtrSend());

  req->transId = transId;
  req->transKey = transKey;
  req->requestInfo = is_user;
  req->requestType = DictTabInfo::Database;
  req->databaseId = 0;
  req->databaseVersion = 0;
  req->senderData = 79;
  req->senderRef = ss.getOwnRef();

  DictDatabaseInfo::Database db_obj;
  db_obj.init();

  Uint32 db_name_len = strnlen(database_name, MAX_DB_NAME_SIZE + 1);
  Uint32 name_err = 0;
  if (is_user) {
    name_err = check_user_name(database_name);
  } else if (db_name_len > MAX_DB_NAME_SIZE) {
    name_err = DropDatabaseRef::DatabaseNameTooLong;
  }
  if (name_err) {
    endSchemaTrans(ss, nodeId, transId, transKey,
                   SchemaTransEndReq::SchemaTransAbort);
    return name_err;
  }
  memcpy(&db_obj.DatabaseName[0], database_name, db_name_len);
  db_obj.DatabaseType = DictTabInfo::Database;
  /**
   * is_user must travel in the packed properties: the schema op
   * framework does not propagate the signal's requestInfo to the
   * parse functions (startClientReq only copies requestType).
   */
  db_obj.IsUser = is_user;
  db_obj.DatabaseId = 0;      //Ignored
  db_obj.DatabaseVersion = 0; //Ignored
  db_obj.InMemorySize = in_memory_size;
  db_obj.DiskSpaceSize = on_disk_size;
  db_obj.RatePerSec = rate_per_sec;
  db_obj.MaxTransactionSize = max_transaction_size;
  db_obj.MaxParallelTransactions = max_parallel_transactions;
  db_obj.MaxParallelComplexQueries = max_parallel_complex_queries;

  UtilBuffer util_buffer;
  UtilBufferWriter w(util_buffer);
  SimpleProperties::UnpackStatus s;
  s = SimpleProperties::pack(w,
                             &db_obj,
			     DictDatabaseInfo::Mapping,
			     DictDatabaseInfo::MappingSize);
  require(s == SimpleProperties::Eof);

  ssig.ptr[0].p = (const Uint32*)util_buffer.get_data();
  ssig.ptr[0].sz = util_buffer.length() / 4;

  if (ss.sendFragmentedSignal(nodeId,
                              ssig,
                              DBDICT,
                              GSN_ALTER_DATABASE_REQ,
                              AlterDatabaseReq::SignalLength) != SEND_OK) {
    return SEND_OR_RECEIVE_FAILED;
  }

  bool wait = true;
  while (wait) {
    SimpleSignal *signal = ss.waitFor();
    int gsn = signal->readSignalNumber();
    switch (gsn) {
      case GSN_ALTER_DATABASE_CONF:
      {
        wait = false;
        break;
      }
      case GSN_ALTER_DATABASE_REF:
      {
        const AlterDatabaseRef * ref =
          CAST_CONSTPTR(AlterDatabaseRef, signal->getDataPtr());
        Uint32 err = ref->errorCode;
        endSchemaTrans(ss, nodeId, transId, transKey,
                       SchemaTransEndReq::SchemaTransAbort);
        return err;
      }
      case GSN_NF_COMPLETEREP:
        // ignore
        break;
      case GSN_NODE_FAILREP:
      {
        if (node_failrep_has_node(signal, nodeId)) {
          return SchemaTransBeginRef::Nodefailure;
        }
        break;
      }
      case GSN_API_REGCONF:
      case GSN_TAKE_OVERTCCONF:
      case GSN_CONNECT_REP:
        break;
      default:
        report_unknown_signal(signal);
        return SEND_OR_RECEIVE_FAILED;
    }
  }
  return endSchemaTrans(ss, nodeId, transId, transKey, 0);
}

int MgmtSrvr::drop_quotas(const char *database_name, bool is_user, NdbOut& out) {
  int res;
  SignalSender ss(theFacade);
  ss.lock();

  Uint32 transId = rand();
  Uint32 transKey;
  NodeId nodeId;

  if ((res = check_quota_version(is_user))) {
    out << "result: Quotas not supported in this cluster, requires 24.10.18"
        << endl;
    out << "error_code: " << 4572 << endl;
    out << endl;
    return res;
  }
  if ((res = startSchemaTrans(ss, nodeId, transId, transKey))) {
    return res;
  }

  SimpleSignal ssig;
  ssig.header.m_noOfSections = 1;

  DropDatabaseReq* req =
    CAST_PTR(DropDatabaseReq, ssig.getDataPtrSend());

  req->transId = transId;
  req->transKey = transKey;
  req->requestInfo = is_user;
  req->requestType = DictTabInfo::Database;
  req->databaseId = 0;
  req->databaseVersion = 0;
  req->senderData = 80;
  req->senderRef = ss.getOwnRef();

  DictDatabaseInfo::Database db_obj;
  db_obj.init();

  Uint32 db_name_len = strnlen(database_name, MAX_DB_NAME_SIZE + 1);
  Uint32 name_err = 0;
  if (is_user) {
    name_err = check_user_name(database_name);
  } else if (db_name_len > MAX_DB_NAME_SIZE) {
    name_err = DropDatabaseRef::DatabaseNameTooLong;
  }
  if (name_err) {
    endSchemaTrans(ss, nodeId, transId, transKey,
                   SchemaTransEndReq::SchemaTransAbort);
    return name_err;
  }
  memcpy(&db_obj.DatabaseName[0], database_name, db_name_len);
  db_obj.DatabaseType = DictTabInfo::Database;
  /**
   * is_user must travel in the packed properties: the schema op
   * framework does not propagate the signal's requestInfo to the
   * parse functions (startClientReq only copies requestType).
   */
  db_obj.IsUser = is_user;
  db_obj.DatabaseId = 0;      //Ignored
  db_obj.DatabaseVersion = 0; //Ignored
  db_obj.InMemorySize = 0;
  db_obj.DiskSpaceSize = 0;
  db_obj.RatePerSec = 0;
  db_obj.MaxTransactionSize = 0;
  db_obj.MaxParallelTransactions = 0;
  db_obj.MaxParallelComplexQueries = 0;

  UtilBuffer util_buffer;
  UtilBufferWriter w(util_buffer);
  SimpleProperties::UnpackStatus s;
  s = SimpleProperties::pack(w,
                             &db_obj,
			     DictDatabaseInfo::Mapping,
			     DictDatabaseInfo::MappingSize);
  require(s == SimpleProperties::Eof);

  ssig.ptr[0].p = (const Uint32*)util_buffer.get_data();
  ssig.ptr[0].sz = util_buffer.length() / 4;

  if (ss.sendFragmentedSignal(nodeId,
                              ssig,
                              DBDICT,
                              GSN_DROP_DATABASE_REQ,
                              DropDatabaseReq::SignalLength) != SEND_OK) {
    return SEND_OR_RECEIVE_FAILED;
  }

  bool wait = true;
  while (wait) {
    SimpleSignal *signal = ss.waitFor();
    int gsn = signal->readSignalNumber();
    switch (gsn) {
      case GSN_DROP_DATABASE_CONF:
      {
        wait = false;
        break;
      }
      case GSN_DROP_DATABASE_REF:
      {
        const DropDatabaseRef * ref =
          CAST_CONSTPTR(DropDatabaseRef, signal->getDataPtr());
        Uint32 err = ref->errorCode;
        endSchemaTrans(ss, nodeId, transId, transKey,
                       SchemaTransEndReq::SchemaTransAbort);
        return err;
      }
      case GSN_NF_COMPLETEREP:
        // ignore
        break;
      case GSN_NODE_FAILREP:
      {
        if (node_failrep_has_node(signal, nodeId)) {
          return SchemaTransBeginRef::Nodefailure;
        }
        break;
      }
      case GSN_API_REGCONF:
      case GSN_TAKE_OVERTCCONF:
      case GSN_CONNECT_REP:
        break;
      default:
        report_unknown_signal(signal);
        return SEND_OR_RECEIVE_FAILED;
    }
  }
  return endSchemaTrans(ss, nodeId, transId, transKey, 0);
}

void MgmtSrvr::get_quotas(const char *database_name, bool is_user, NdbOut& out) {
  SignalSender ss(theFacade);
  ss.lock();

  int res;
  if ((res = check_quota_version(is_user))) {
    out << "result: Quotas not supported in this cluster, requires 24.10.18"
        << endl;
    out << "error_code: " << 4572 << endl;
    out << endl;
    return;
  }
  NodeId nodeId = ss.get_an_alive_node();

  SimpleSignal ssig;
  ssig.header.m_noOfSections = 1;

  GetDatabaseReq* req =
    CAST_PTR(GetDatabaseReq, ssig.getDataPtrSend());

  /* USER GET leaves out aliases; USER ALIAS GET is its own command. */
  req->requestInfo = is_user ?
    (QueryDatabaseFilter::UserKind | QueryDatabaseFilter::ExcludeAlias) : 0;
  req->senderData = 81;
  req->senderRef = ss.getOwnRef();

  Uint32 databaseName[MAX_DB_NAME_SIZE/4 + 1];
  char *databaseNamePtr = (char*)&databaseName[0];
  Uint32 db_name_len = strnlen(database_name, MAX_DB_NAME_SIZE + 1);
  if (is_user ? check_user_name(database_name) != 0
              : db_name_len > MAX_DB_NAME_SIZE) {
    if (is_user) {
      Uint32 err = check_user_name(database_name);
      out << "result: Invalid user name" << endl;
      out << "error_code: " << err << endl;
      out << endl;
    } else {
      Uint32 err = DropDatabaseRef::DatabaseNameTooLong;
      out << "result: Database name too long" << endl;
      out << "error_code: " << err << endl;
      out << endl;
    }
    return;
  }
  memcpy((char*)&databaseName[0], database_name, db_name_len);
  databaseNamePtr[db_name_len] = 0;
  g_eventLogger->info("database_name: %s, databaseNamePtr: %s, db_name_len: %u"
                      ", is_user: %u",
    database_name, databaseNamePtr, db_name_len, is_user);

  ssig.ptr[0].p = (const Uint32*)&databaseName[0];
  ssig.ptr[0].sz = (db_name_len + 4) / 4;

  if (ss.sendFragmentedSignal(nodeId,
                              ssig,
                              DBDICT,
                              GSN_GET_DATABASE_REQ,
                              GetDatabaseReq::SignalLength) != SEND_OK) {
    out << "result: Send or Receive failed" << endl;
    out << "error_code: " << SEND_OR_RECEIVE_FAILED << endl;
    out << endl;
    return;
  }

  bool wait = true;
  while (wait) {
    SimpleSignal *signal = ss.waitFor();
    int gsn = signal->readSignalNumber();
    switch (gsn) {
      case GSN_GET_DATABASE_CONF:
      {
        const GetDatabaseConf * conf =
          CAST_CONSTPTR(GetDatabaseConf, signal->getDataPtr());

        /*
         * First send the protocol part. The client reads exactly num_rows
         * newline-terminated rows off the socket, so num_rows must match the
         * number of rows emitted below for this branch: a database record has
         * 9 rows, a user record has 6. Declaring the wrong count hangs the
         * client's socket read (timeout).
         */
        out << "result: Ok" << endl;
        if (!is_user) {
          out << "num_rows: 9" << endl;
          out << endl;
          out << "Database Quotas for " << (const char*)&databaseName[0] << endl;
          out << "databaseId = " << conf->databaseId << endl;
          out << "databaseVersion = " << conf->databaseId << endl;
          out << "InMemorySize = " << conf->InMemorySizeMB << " MByte" << endl;
          out << "DiskSpaceSize = " << conf->DiskSpaceSizeGB << " GByte" << endl;
          out << "RatePerSec = " << conf->RatePerSec << endl;
          out << "MaxTransactionSize = " << conf->MaxTransactionSize << endl;
          out << "MaxParallelTransactions = ";
          out << conf->MaxParallelTransactions << endl;
          out << "MaxParallelComplexQueries = ";
          out << conf->MaxParallelComplexQueries << endl;
        } else {
          out << "num_rows: 6" << endl;
          out << endl;
          out << "User rate limits for " << (const char*)&databaseName[0] << endl;
          out << "userId = " << conf->databaseId << endl;
          out << "userVersion = " << conf->databaseId << endl;
          out << "RatePerSec = " << conf->RatePerSec << endl;
          out << "MaxTransactionSize = " << conf->MaxTransactionSize << endl;
          out << "MaxParallelTransactions = ";
          out << conf->MaxParallelTransactions << endl;
        }
        return;
      }
      case GSN_GET_DATABASE_REF:
      {
        const GetDatabaseRef * ref =
          CAST_CONSTPTR(GetDatabaseRef, signal->getDataPtr());
        Uint32 err = ref->errorCode;
        if (err == DropTableRef::NoSuchTable) {
          if (!is_user) 
            out << "result: No such database exists" << endl;
          else 
            out << "result: No such user exists" << endl;
          out << "error_code: " << err << endl;
          out << endl;
        } else {
          if (!is_user)
            out << "result: Get database quotas failed with error" << endl;
          else
            out << "result: Get user failed with error" << endl;
          out << "error_code: " << err << endl;
          out << endl;
        }
        return;
      }
      case GSN_NF_COMPLETEREP:
        // ignore
        break;
      case GSN_NODE_FAILREP:
      {
        if (node_failrep_has_node(signal, nodeId)) {
          if (!is_user)
            out << "result: Get Database quota failed due to node failure";
          else
            out << "result: Get user failed due to node failure";
          out << endl;
          out << "error_code: 1" << endl;
          out << endl;
          return;
        }
        break;
      }
      case GSN_API_REGCONF:
      case GSN_TAKE_OVERTCCONF:
      case GSN_CONNECT_REP:
        break;
      default:
        report_unknown_signal(signal);
        out << "result: Send or Receive failed" << endl;
        out << "error_code: " << SEND_OR_RECEIVE_FAILED << endl;
        out << endl;
        return;
    }
  }
}

void MgmtSrvr::list_quotas(Uint32 nextDatabaseId, bool is_user, NdbOut& out) {
  SignalSender ss(theFacade);
  ss.lock();

  int res;
  if ((res = check_quota_version(is_user))) {
    out << "result: Quotas not supported in this cluster, requires 24.10.18"
        << endl;
    out << "error_code: " << 4572 << endl;
    out << endl;
    return;
  }
  NodeId nodeId = ss.get_an_alive_node();

  SimpleSignal ssig;
  ssig.header.m_noOfSections = 0;

  ListDatabaseReq* req =
    CAST_PTR(ListDatabaseReq, ssig.getDataPtrSend());

  /* USER LIST and USER BACKUP leave out aliases. */
  req->requestInfo = is_user ?
    (QueryDatabaseFilter::UserKind | QueryDatabaseFilter::ExcludeAlias) : 0;
  req->senderData = 82;
  req->senderRef = ss.getOwnRef();
  req->nextDatabaseId = nextDatabaseId;

  if (ss.sendSignal(nodeId,
                    ssig,
                    DBDICT,
                    GSN_LIST_DATABASE_REQ,
                    ListDatabaseReq::SignalLength) != SEND_OK) {
    out << "result: Send or Receive failed" << endl;
    out << "error_code: " << SEND_OR_RECEIVE_FAILED << endl;
    out << endl;
    return;
  }

  while (true) {
    SimpleSignal *signal = ss.waitFor();
    int gsn = signal->readSignalNumber();
    switch (gsn) {
      case GSN_LIST_DATABASE_CONF:
      {
        const ListDatabaseConf * conf =
          CAST_CONSTPTR(ListDatabaseConf, signal->getDataPtr());

        if (conf->databaseId == RNIL) {
          if (signal->header.m_noOfSections != 0) {
            out << "result: Not expecting sections in final signal in"
                << " list databases";
            out << "error_code: 1" << endl;
            out << endl;
            return;
          }
          out << "result: Ok" << endl;
          out << "num_rows: 0" << endl;
          out << endl;
          return;
        }
        if (signal->header.m_noOfSections != 1) {
          out << "result: Wrong number of sections returned from data node";
          out << "error_code: 1" << endl;
          out << endl;
          return;
        }
        /*
         * First send the protocol part. num_rows must match the number of
         * newline-terminated rows emitted for this branch (the client reads
         * exactly that many off the socket): a database record has 10 rows
         * (9 fields + trailing blank), a user record has 8 rows (7 fields +
         * trailing blank). A wrong count hangs the client's socket read.
         */
        nextDatabaseId = conf->databaseId + 1;
        out << "result: Ok" << endl;
        if (!is_user) {
          out << "num_rows: 10" << endl;
          out << "nextDatabaseId: " << nextDatabaseId << endl;
        } else {
          out << "num_rows: 8" << endl;
          out << "nextUserId: " << nextDatabaseId << endl;
        }
        out << endl;

        if (!is_user) {
          const char *databaseName = (const char*)signal->ptr[0].p;
          out << "Database Quotas for " << databaseName << endl;
          out << "  databaseId = " << conf->databaseId << endl;
          out << "  databaseVersion = " << conf->databaseId << endl;
          out << "  InMemorySize = " << conf->InMemorySizeMB << " MByte" << endl;
          out << "  DiskSpaceSize = " << conf->DiskSpaceSizeGB << " GByte"
              << endl;
          out << "  RatePerSec = " << conf->RatePerSec << endl;
          out << "  MaxTransactionSize = " << conf->MaxTransactionSize << endl;
          out << "  MaxParallelTransactions = ";
          out << conf->MaxParallelTransactions << endl;
          out << "  MaxParallelComplexQueries = ";
          out << conf->MaxParallelComplexQueries << endl;
          out << endl;
        } else {
          const char *userName = (const char*)signal->ptr[0].p;
          out << "User rate limits for " << userName << endl;
          out << "  userId = " << conf->databaseId << endl;
          out << "  userVersion = " << conf->databaseId << endl;
          out << "  RatePerSec = " << conf->RatePerSec << endl;
          out << "  MaxTransactionSize = " << conf->MaxTransactionSize << endl;
          out << "  MaxParallelTransactions = ";
          out << conf->MaxParallelTransactions << endl;
          out << "  MaxParallelComplexQueries = ";
          out << conf->MaxParallelComplexQueries << endl;
          out << endl;
        }
        return;
      }
      case GSN_LIST_DATABASE_REF:
      {
        const ListDatabaseRef * ref =
          CAST_CONSTPTR(ListDatabaseRef, signal->getDataPtr());
        Uint32 err = ref->errorCode;
        if (!is_user)
          out << "result: List database quotas failed with error ";
        else
          out << "result: List users failed with error ";
        out << "error_code: " << err << endl;
        out << endl;
        return;
      }
      case GSN_NF_COMPLETEREP:
        // ignore
        break;
      case GSN_NODE_FAILREP:
      {
        if (node_failrep_has_node(signal, nodeId)) {
          if (!is_user)
            out << "result: List Database quota failed due to node failure";
          else
            out << "result: List users failed due to node failure";
          out << endl;
          out << "error_code: 1" << endl;
          out << endl;
          return;
        }
        break;
      }
      case GSN_API_REGCONF:
      case GSN_TAKE_OVERTCCONF:
      case GSN_CONNECT_REP:
        break;
      default:
        report_unknown_signal(signal);
        out << "result: Send or Receive failed" << endl;
        out << "error_code: " << SEND_OR_RECEIVE_FAILED << endl;
        out << endl;
        return;
    }
  }
}

void MgmtSrvr::backup_quotas(Uint32 nextDatabaseId, bool is_user, NdbOut& out) {
  SignalSender ss(theFacade);
  ss.lock();

  int res;
  if ((res = check_quota_version(is_user))) {
    out << "result: Quotas not supported in this cluster, requires 24.10.18"
        << endl;
    out << "error_code: " << 4572 << endl;
    out << endl;
    return;
  }
  NodeId nodeId = ss.get_an_alive_node();

  SimpleSignal ssig;
  ssig.header.m_noOfSections = 0;

  ListDatabaseReq* req =
    CAST_PTR(ListDatabaseReq, ssig.getDataPtrSend());

  /* USER LIST and USER BACKUP leave out aliases. */
  req->requestInfo = is_user ?
    (QueryDatabaseFilter::UserKind | QueryDatabaseFilter::ExcludeAlias) : 0;
  req->senderData = 83;
  req->senderRef = ss.getOwnRef();
  req->nextDatabaseId = nextDatabaseId;

  if (ss.sendSignal(nodeId,
                    ssig,
                    DBDICT,
                    GSN_LIST_DATABASE_REQ,
                    ListDatabaseReq::SignalLength) != SEND_OK) {
    out << "result: Send or Receive failed" << endl;
    out << "error_code: " << SEND_OR_RECEIVE_FAILED << endl;
    out << endl;
    return;
  }

  while (true) {
    SimpleSignal *signal = ss.waitFor();
    int gsn = signal->readSignalNumber();
    switch (gsn) {
      case GSN_LIST_DATABASE_CONF:
      {
        const ListDatabaseConf * conf =
          CAST_CONSTPTR(ListDatabaseConf, signal->getDataPtr());

        if (conf->databaseId == RNIL) {
          if (signal->header.m_noOfSections != 0) {
            out << "result: Not expecting sections in final signal in list databases";
            out << "error_code: 1" << endl;
            out << endl;
            return;
          }
          out << "result: Ok" << endl;
          out << "num_rows: 0" << endl;
          out << endl;
          return;
        }
        if (signal->header.m_noOfSections != 1) {
          out << "result: Wrong number of sections returned from data node";
          out << "error_code: 1" << endl;
          out << endl;
          return;
        }
        /* First send the protocol part. The key must match what the client
         * reply parser declares: ndb_mgm_backup_users expects nextUserId,
         * ndb_mgm_backup_quotas nextDatabaseId. */
        nextDatabaseId = conf->databaseId + 1;
        out << "result: Ok" << endl;
        out << "num_rows: 1" << endl;
        if (!is_user) {
          out << "nextDatabaseId: " << nextDatabaseId << endl;
        } else {
          out << "nextUserId: " << nextDatabaseId << endl;
        }
        out << endl;

        /* Next send the result data with 9 rows */
        if (!is_user) {
          const char *databaseName = (const char*)signal->ptr[0].p;
          out << "DATABASE QUOTA SET " << databaseName;
          out << " --in-memory-size = " << conf->InMemorySizeMB;
          out << " --on-disk-size = " << conf->DiskSpaceSizeGB;
          out << " --rate-per-sec = " << conf->RatePerSec;
          out << " --max-transaction-size = " << conf->MaxTransactionSize;
          out << " --max-parallel-transactions = ";
          out << conf->MaxParallelTransactions;
          out << " --max-parallel-complex-queries = ";
          out << conf->MaxParallelComplexQueries << endl;
        } else {
          const char *userName = (const char*)signal->ptr[0].p;
          out << "USER SET " << userName;
          out << " --rate-per-sec = " << conf->RatePerSec;
          out << " --max-transaction-size = " << conf->MaxTransactionSize;
          out << " --max-parallel-transactions = ";
          out << conf->MaxParallelTransactions;
          out << " --max-parallel-complex-queries = ";
          out << conf->MaxParallelComplexQueries << endl;
        }
        return;
      }
      case GSN_LIST_DATABASE_REF:
      {
        const ListDatabaseRef * ref =
          CAST_CONSTPTR(ListDatabaseRef, signal->getDataPtr());
        Uint32 err = ref->errorCode;
        if (!is_user)
          out << "result: List database quotas failed with error ";
        else
          out << "result: List users failed with error ";
        out << "error_code: " << err << endl;
        out << endl;
        return;
      }
      case GSN_NF_COMPLETEREP:
        // ignore
        break;
      case GSN_NODE_FAILREP:
      {
        if (node_failrep_has_node(signal, nodeId)) {
          if (!is_user)
            out << "result: List Database quota failed due to node failure";
          else
            out << "result: List users failed due to node failure";
          out << endl;
          out << "error_code: 1" << endl;
          out << endl;
          return;
        }
        break;
      }
      case GSN_API_REGCONF:
      case GSN_TAKE_OVERTCCONF:
      case GSN_CONNECT_REP:
        break;
      default:
        report_unknown_signal(signal);
        out << "result: Send or Receive failed" << endl;
        out << "error_code: " << SEND_OR_RECEIVE_FAILED << endl;
        out << endl;
        return;
    }
  }
}

/**
 * USER ALIAS commands (RONDB-1158). An alias is a user object with no
 * budget and one target USER, named by alias_name and target_name; the
 * target name travels without the '$' users are stored under. Each command
 * is one schema operation in its own schema transaction.
 */
int MgmtSrvr::user_alias_schema_op(Uint32 req_gsn,
                                   const char *alias_name,
                                   const char *target_name) {
  int res;
  SignalSender ss(theFacade);
  ss.lock();

  Uint32 transId = rand();
  Uint32 transKey;
  NodeId nodeId;

  if ((res = startSchemaTrans(ss, nodeId, transId, transKey))) {
    return res;
  }

  SimpleSignal ssig;
  ssig.header.m_noOfSections = 1;

  /* CREATE orders its words differently from ALTER and DROP. */
  Uint32 conf_gsn, ref_gsn;
  switch (req_gsn) {
    case GSN_CREATE_DATABASE_REQ: {
      CreateDatabaseReq *req =
        CAST_PTR(CreateDatabaseReq, ssig.getDataPtrSend());
      req->transId = transId;
      req->transKey = transKey;
      req->requestInfo = 1;
      req->requestType = DictTabInfo::Database;
      req->databaseId = 0;
      req->databaseVersion = 0;
      req->senderData = 84;
      req->senderRef = ss.getOwnRef();
      conf_gsn = GSN_CREATE_DATABASE_CONF;
      ref_gsn = GSN_CREATE_DATABASE_REF;
      break;
    }
    case GSN_ALTER_DATABASE_REQ: {
      AlterDatabaseReq *req =
        CAST_PTR(AlterDatabaseReq, ssig.getDataPtrSend());
      req->transId = transId;
      req->transKey = transKey;
      req->requestInfo = 1;
      req->requestType = DictTabInfo::Database;
      req->databaseId = 0;
      req->databaseVersion = 0;
      req->senderData = 85;
      req->senderRef = ss.getOwnRef();
      conf_gsn = GSN_ALTER_DATABASE_CONF;
      ref_gsn = GSN_ALTER_DATABASE_REF;
      break;
    }
    case GSN_DROP_DATABASE_REQ: {
      DropDatabaseReq *req =
        CAST_PTR(DropDatabaseReq, ssig.getDataPtrSend());
      req->transId = transId;
      req->transKey = transKey;
      req->requestInfo = 1;
      req->requestType = DictTabInfo::Database;
      req->databaseId = 0;
      req->databaseVersion = 0;
      req->senderData = 86;
      req->senderRef = ss.getOwnRef();
      conf_gsn = GSN_DROP_DATABASE_CONF;
      ref_gsn = GSN_DROP_DATABASE_REF;
      break;
    }
    default:
      require(false);
      return SEND_OR_RECEIVE_FAILED;
  }

  DictDatabaseInfo::Database db_obj;
  db_obj.init();
  strcpy(db_obj.DatabaseName, alias_name);
  db_obj.DatabaseType = DictTabInfo::Database;
  /* The kind travels in the packed properties, see set_quotas. */
  db_obj.IsUser = true;
  db_obj.IsAlias = 1;
  strcpy(db_obj.AliasTarget, target_name);
  /* An alias has no budget: every command sends the 0s init() set. */

  UtilBuffer util_buffer;
  UtilBufferWriter w(util_buffer);
  SimpleProperties::UnpackStatus s;
  s = SimpleProperties::pack(w,
                             &db_obj,
                             DictDatabaseInfo::Mapping,
                             DictDatabaseInfo::MappingSize);
  require(s == SimpleProperties::Eof);

  ssig.ptr[0].p = (const Uint32*)util_buffer.get_data();
  ssig.ptr[0].sz = util_buffer.length() / 4;

  if (ss.sendFragmentedSignal(nodeId,
                              ssig,
                              DBDICT,
                              req_gsn,
                              CreateDatabaseReq::SignalLength) != SEND_OK) {
    return SEND_OR_RECEIVE_FAILED;
  }

  while (true) {
    SimpleSignal *signal = ss.waitFor();
    int gsn = signal->readSignalNumber();
    if (gsn == (int)conf_gsn) {
      break;
    }
    if (gsn == (int)ref_gsn) {
      /* The three REFs keep errorCode at the same word. */
      Uint32 err =
        CAST_CONSTPTR(CreateDatabaseRef, signal->getDataPtr())->errorCode;
      endSchemaTrans(ss, nodeId, transId, transKey,
                     SchemaTransEndReq::SchemaTransAbort);
      return err;
    }
    switch (gsn) {
      case GSN_NF_COMPLETEREP:
        break;
      case GSN_NODE_FAILREP: {
        if (node_failrep_has_node(signal, nodeId)) {
          return SchemaTransBeginRef::Nodefailure;
        }
        break;
      }
      case GSN_API_REGCONF:
      case GSN_TAKE_OVERTCCONF:
      case GSN_CONNECT_REP:
        break;
      default:
        report_unknown_signal(signal);
        return SEND_OR_RECEIVE_FAILED;
    }
  }
  return endSchemaTrans(ss, nodeId, transId, transKey, 0);
}

int MgmtSrvr::set_user_alias(const char *alias_name,
                             const char *target_name) {
  NodeId unsupported_node;
  if (int err = check_user_alias_version(unsupported_node)) {
    return err;
  }
  Uint32 err;
  if ((err = check_user_name(alias_name)) ||
      (err = check_user_name(target_name))) {
    return err;
  }
  /**
   * SET creates the alias, or confirms it when it exists: DBDICT answers a
   * repeated create with 721, and the ALTER then succeeds for the same
   * target and refuses another one (1247). A USER with the alias name
   * fails that ALTER with the kind mismatch, which is the refusal wanted.
   */
  int res = user_alias_schema_op(GSN_CREATE_DATABASE_REQ, alias_name,
                                 target_name);
  if (res == (int)CreateTableRef::TableAlreadyExist) {
    res = user_alias_schema_op(GSN_ALTER_DATABASE_REQ, alias_name,
                               target_name);
  }
  return res;
}

int MgmtSrvr::drop_user_alias(const char *alias_name) {
  NodeId unsupported_node;
  if (int err = check_user_alias_version(unsupported_node)) {
    return err;
  }
  Uint32 err;
  if ((err = check_user_name(alias_name))) {
    return err;
  }
  return user_alias_schema_op(GSN_DROP_DATABASE_REQ, alias_name, "");
}

void MgmtSrvr::get_user_alias(const char *alias_name, NdbOut& out) {
  SignalSender ss(theFacade);
  ss.lock();

  NodeId unsupported_node;
  if (check_user_alias_version(unsupported_node)) {
    print_user_alias_unsupported(out, unsupported_node);
    return;
  }
  Uint32 err = check_user_name(alias_name);
  if (err) {
    out << "result: Invalid user alias name" << endl;
    out << "error_code: " << err << endl;
    out << endl;
    return;
  }
  NodeId nodeId = ss.get_an_alive_node();

  SimpleSignal ssig;
  ssig.header.m_noOfSections = 1;

  GetDatabaseReq* req =
    CAST_PTR(GetDatabaseReq, ssig.getDataPtrSend());
  req->requestInfo =
    QueryDatabaseFilter::UserKind | QueryDatabaseFilter::AliasOnly;
  req->senderData = 87;
  req->senderRef = ss.getOwnRef();

  Uint32 aliasName[MAX_DB_NAME_SIZE/4 + 1];
  const Uint32 name_len = Uint32(strlen(alias_name));
  memset(aliasName, 0, sizeof(aliasName));
  memcpy(aliasName, alias_name, name_len);
  ssig.ptr[0].p = &aliasName[0];
  ssig.ptr[0].sz = (name_len + 4) / 4;

  if (ss.sendFragmentedSignal(nodeId,
                              ssig,
                              DBDICT,
                              GSN_GET_DATABASE_REQ,
                              GetDatabaseReq::SignalLength) != SEND_OK) {
    out << "result: Send or Receive failed" << endl;
    out << "error_code: " << SEND_OR_RECEIVE_FAILED << endl;
    out << endl;
    return;
  }

  while (true) {
    SimpleSignal *signal = ss.waitFor();
    int gsn = signal->readSignalNumber();
    switch (gsn) {
      case GSN_GET_DATABASE_CONF:
      {
        const GetDatabaseConf * conf =
          CAST_CONSTPTR(GetDatabaseConf, signal->getDataPtr());
        if (signal->header.m_noOfSections != 1) {
          out << "result: Wrong number of sections returned from data node"
              << endl;
          out << "error_code: 1" << endl;
          out << endl;
          return;
        }
        /* num_rows must match the rows printed, see get_quotas. */
        out << "result: Ok" << endl;
        out << "num_rows: 3" << endl;
        out << endl;
        out << "User alias " << alias_name << endl;
        out << "aliasId = " << conf->databaseId << endl;
        out << "target = " << (const char*)signal->ptr[0].p << endl;
        return;
      }
      case GSN_GET_DATABASE_REF:
      {
        const GetDatabaseRef * ref =
          CAST_CONSTPTR(GetDatabaseRef, signal->getDataPtr());
        Uint32 err = ref->errorCode;
        if (err == DropTableRef::NoSuchTable) {
          out << "result: No such user alias exists" << endl;
        } else if (err == GetTabInfoRef::TableNotDefined) {
          /* The name exists, but as a user: the kinds share one namespace. */
          out << "result: The name belongs to a user, not a user alias"
              << endl;
        } else {
          out << "result: Get user alias failed with error" << endl;
        }
        out << "error_code: " << err << endl;
        out << endl;
        return;
      }
      case GSN_NF_COMPLETEREP:
        break;
      case GSN_NODE_FAILREP:
      {
        if (node_failrep_has_node(signal, nodeId)) {
          out << "result: Get user alias failed due to node failure" << endl;
          out << "error_code: 1" << endl;
          out << endl;
          return;
        }
        break;
      }
      case GSN_API_REGCONF:
      case GSN_TAKE_OVERTCCONF:
      case GSN_CONNECT_REP:
        break;
      default:
        report_unknown_signal(signal);
        out << "result: Send or Receive failed" << endl;
        out << "error_code: " << SEND_OR_RECEIVE_FAILED << endl;
        out << endl;
        return;
    }
  }
}

void MgmtSrvr::list_user_aliases(Uint32 nextAliasId, NdbOut& out) {
  user_alias_page(nextAliasId, false, out);
}

void MgmtSrvr::backup_user_aliases(Uint32 nextAliasId, NdbOut& out) {
  user_alias_page(nextAliasId, true, out);
}

/**
 * One alias per round trip, from nextAliasId on. LIST prints the alias,
 * its id and its target; BACKUP prints the USER ALIAS SET line that
 * recreates it, which USER RESTORE replays after the USER lines.
 */
void MgmtSrvr::user_alias_page(Uint32 nextAliasId,
                               bool backup_line,
                               NdbOut& out) {
  SignalSender ss(theFacade);
  ss.lock();

  NodeId unsupported_node;
  if (check_user_alias_version(unsupported_node)) {
    print_user_alias_unsupported(out, unsupported_node);
    return;
  }
  NodeId nodeId = ss.get_an_alive_node();

  SimpleSignal ssig;
  ssig.header.m_noOfSections = 0;

  ListDatabaseReq* req =
    CAST_PTR(ListDatabaseReq, ssig.getDataPtrSend());
  req->requestInfo =
    QueryDatabaseFilter::UserKind | QueryDatabaseFilter::AliasOnly;
  req->senderData = 88;
  req->senderRef = ss.getOwnRef();
  req->nextDatabaseId = nextAliasId;

  if (ss.sendSignal(nodeId,
                    ssig,
                    DBDICT,
                    GSN_LIST_DATABASE_REQ,
                    ListDatabaseReq::SignalLength) != SEND_OK) {
    out << "result: Send or Receive failed" << endl;
    out << "error_code: " << SEND_OR_RECEIVE_FAILED << endl;
    out << endl;
    return;
  }

  while (true) {
    SimpleSignal *signal = ss.waitFor();
    int gsn = signal->readSignalNumber();
    switch (gsn) {
      case GSN_LIST_DATABASE_CONF:
      {
        const ListDatabaseConf * conf =
          CAST_CONSTPTR(ListDatabaseConf, signal->getDataPtr());
        if (conf->databaseId == RNIL) {
          if (signal->header.m_noOfSections != 0) {
            out << "result: Not expecting sections in final signal in"
                << " list user aliases" << endl;
            out << "error_code: 1" << endl;
            out << endl;
            return;
          }
          out << "result: Ok" << endl;
          out << "num_rows: 0" << endl;
          out << endl;
          return;
        }
        if (signal->header.m_noOfSections != 2) {
          out << "result: Wrong number of sections returned from data node"
              << endl;
          out << "error_code: 1" << endl;
          out << endl;
          return;
        }
        /* num_rows must match the rows printed, see list_quotas. */
        nextAliasId = conf->databaseId + 1;
        const char *aliasName = (const char*)signal->ptr[0].p;
        const char *targetName = (const char*)signal->ptr[1].p;
        out << "result: Ok" << endl;
        out << "num_rows: " << (backup_line ? 1 : 4) << endl;
        out << "nextAliasId: " << nextAliasId << endl;
        out << endl;
        if (backup_line) {
          out << "USER ALIAS SET " << aliasName << " --target="
              << targetName << endl;
          return;
        }
        out << "User alias " << aliasName << endl;
        out << "  aliasId = " << conf->databaseId << endl;
        out << "  target = " << targetName << endl;
        out << endl;
        return;
      }
      case GSN_LIST_DATABASE_REF:
      {
        const ListDatabaseRef * ref =
          CAST_CONSTPTR(ListDatabaseRef, signal->getDataPtr());
        out << "result: List user aliases failed with error" << endl;
        out << "error_code: " << ref->errorCode << endl;
        out << endl;
        return;
      }
      case GSN_NF_COMPLETEREP:
        break;
      case GSN_NODE_FAILREP:
      {
        if (node_failrep_has_node(signal, nodeId)) {
          out << "result: List user aliases failed due to node failure"
              << endl;
          out << "error_code: 1" << endl;
          out << endl;
          return;
        }
        break;
      }
      case GSN_API_REGCONF:
      case GSN_TAKE_OVERTCCONF:
      case GSN_CONNECT_REP:
        break;
      default:
        report_unknown_signal(signal);
        out << "result: Send or Receive failed" << endl;
        out << "error_code: " << SEND_OR_RECEIVE_FAILED << endl;
        out << endl;
        return;
    }
  }
}

/**
 * USER CAPACITY: the rate pool of every data node, one block per node in
 * node id order. Each node sizes its pool from its own threads and keeps
 * its own allocated total, so every active data node is asked, and one
 * that is not started or fails before it answers fails the command: an
 * answer without it could hide the cluster's most restrictive node. The
 * replies are not consistent with each other as of one moment.
 */
void MgmtSrvr::get_user_capacity(NdbOut& out) {
  SignalSender ss(theFacade);
  ss.lock();

  NodeId unsupported_node;
  if (check_user_alias_version(unsupported_node)) {
    print_user_alias_unsupported(out, unsupported_node);
    return;
  }
  NodeBitmask nodes;
  {
    Guard g(m_local_config_mutex);
    m_local_config->get_nodemask(nodes, NDB_MGM_NODE_TYPE_NDB);
  }
  for (Uint32 nodeId = nodes.find_first(); nodeId != NodeBitmask::NotFound;
       nodeId = nodes.find_next(nodeId + 1)) {
    if (okToSendTo(nodeId, false) != 0) {
      out << "result: Data node " << nodeId << " is not started" << endl;
      out << "error_code: " << NO_CONTACT_WITH_PROCESS << endl;
      out << endl;
      return;
    }
  }

  SimpleSignal ssig;
  GetRateCapacityReq* req =
    CAST_PTR(GetRateCapacityReq, ssig.getDataPtrSend());
  ssig.set(ss, TestOrd::TraceAPI, DBDICT, GSN_GET_RATE_CAPACITY_REQ,
           GetRateCapacityReq::SignalLength);
  req->senderRef = ss.getOwnRef();
  req->senderData = 89;

  /* Every node sent to is waited for, also after a failure, so that no
   * late reply reaches a later command that reuses this block reference. */
  NodeBitmask waiting;
  NodeId failed_node = 0;
  for (Uint32 nodeId = nodes.find_first(); nodeId != NodeBitmask::NotFound;
       nodeId = nodes.find_next(nodeId + 1)) {
    if (ss.sendSignal(nodeId, &ssig) == SEND_OK) {
      waiting.set(nodeId);
    } else if (failed_node == 0) {
      failed_node = nodeId;
    }
  }
  GetRateCapacityConf replies[ABS_MAX_NDB_NODES];
  while (!waiting.isclear()) {
    SimpleSignal *signal = ss.waitFor();
    int gsn = signal->readSignalNumber();
    switch (gsn) {
      case GSN_GET_RATE_CAPACITY_CONF:
      {
        const GetRateCapacityConf * conf =
          CAST_CONSTPTR(GetRateCapacityConf, signal->getDataPtr());
        const NodeId nodeId = refToNode(conf->senderRef);
        replies[nodeId] = *conf;
        waiting.clear(nodeId);
        break;
      }
      case GSN_NF_COMPLETEREP:
        break;
      case GSN_NODE_FAILREP:
      {
        NodeBitmask mask;
        node_failrep_get_mask(signal, mask);
        mask.bitAND(waiting);
        if (!mask.isclear()) {
          if (failed_node == 0) {
            failed_node = mask.find_first();
          }
          waiting.bitANDC(mask);
        }
        break;
      }
      case GSN_API_REGCONF:
      case GSN_TAKE_OVERTCCONF:
      case GSN_CONNECT_REP:
        break;
      default:
        report_unknown_signal(signal);
        out << "result: Send or Receive failed" << endl;
        out << "error_code: " << SEND_OR_RECEIVE_FAILED << endl;
        out << endl;
        return;
    }
  }
  if (failed_node != 0) {
    out << "result: Data node " << failed_node << " failed before it answered"
        << endl;
    out << "error_code: " << NO_CONTACT_WITH_PROCESS << endl;
    out << endl;
    return;
  }
  /* num_rows must match the rows printed, see get_quotas. */
  out << "result: Ok" << endl;
  out << "num_rows: " << 5 * nodes.count() << endl;
  out << endl;
  for (Uint32 nodeId = nodes.find_first(); nodeId != NodeBitmask::NotFound;
       nodeId = nodes.find_next(nodeId + 1)) {
    out << "Data node " << nodeId << endl;
    out << "  NumThreads = " << replies[nodeId].numThreads << endl;
    out << "  RateLimitBudgetPercent = "
        << replies[nodeId].rateLimitBudgetPercent << endl;
    out << "  AllocatedRatePerSec = "
        << ((Uint64(replies[nodeId].allocatedRateHigh) << 32) |
            replies[nodeId].allocatedRate)
        << endl;
    out << endl;
  }
}

template class MutexVector<NodeId>;
template class MutexVector<Ndb_mgmd_event_service::Event_listener>;
template class Vector<EventSubscribeReq>;
template class MutexVector<EventSubscribeReq>;
template class Vector<Vector<BaseString>>;
template class Vector<MgmtSrvr::PossibleNode>;
template class Vector<Defragger::DefragBuffer *>;
