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

#include "openssl/ssl.h"

#include <ndb_global.h>

#include <mgmapi.h>
#include <util/version.h>
#include <BaseString.hpp>
#include <EventLogger.hpp>
#include <LogLevel.hpp>
#include "util/TlsKeyManager.hpp"

#include <ConfigValues.hpp>
#include <Vector.hpp>
#include <mgmapi_configuration.hpp>
#include "../mgmapi/mgmapi_internal.h"
#include "../mgmapi/ndb_logevent.hpp"
#include "MgmAuth.hpp"
#include "Services.hpp"

#include "ndb_mgmd_error.h"

#include <ndb_base64.h>
#include <ndberror.h>
#include <signaldata/CreateTable.hpp>
#include <signaldata/DropTable.hpp>
#include <signaldata/GetTabInfo.hpp>
#include "portlib/NdbTCP.h"
#include "portlib/ndb_sockaddr.h"
#include "util/ndb_openssl3_compat.h"

extern bool g_StopServer;
extern bool g_RestartServer;

#if 0
#define DEBUG_FPRINTF(arglist) do { fprintf arglist ; } while (0)
#else
#define DEBUG_FPRINTF(a)
#endif

/**
   const char * name;
   const char * realName;
   const Type type;
   const ArgType argType;
   const ArgRequired argRequired;
   const ArgMinMax argMinMax;
   const int minVal;
   const int maxVal;
   void (T::* function)(const class Properties & args);
   const char * description;
   void * user_value;
*/

#define MGM_CMD(name, fun, desc, authlevel)                                   \
  {                                                                           \
    name, 0, ParserRow<MgmApiSession>::Cmd, ParserRow<MgmApiSession>::String, \
        ParserRow<MgmApiSession>::Optional,                                   \
        ParserRow<MgmApiSession>::IgnoreMinMax, 0, 0, fun, desc, authlevel    \
  }

#define MGM_ARG(name, type, opt, desc)                                         \
  {                                                                            \
    name, 0, ParserRow<MgmApiSession>::Arg, ParserRow<MgmApiSession>::type,    \
        ParserRow<MgmApiSession>::opt, ParserRow<MgmApiSession>::IgnoreMinMax, \
        0, 0, 0, desc, 0                                                       \
  }

#define MGM_END()                                                       \
  {                                                                     \
    0, 0, ParserRow<MgmApiSession>::End, ParserRow<MgmApiSession>::Int, \
        ParserRow<MgmApiSession>::Optional,                             \
        ParserRow<MgmApiSession>::IgnoreMinMax, 0, 0, 0, 0, 0           \
  }

/* Command Auth structures are referenced by the "user_value" pointer in
   ParserRow.
*/
struct CmdAuth {
  MgmAuth::level level;
};

static struct CmdAuth Boot {
  MgmAuth::cmdIsBootstrap
};
static struct CmdAuth Basic {
  0
};

const ParserRow<MgmApiSession> commands[] = {
    MGM_CMD("set user", &MgmApiSession::setUser, "", &Basic),
    MGM_ARG("username", String, Mandatory, "User name"),
    MGM_ARG("rate_per_sec",
            Int,
            Mandatory,
            "Max read/write rate per second"),
    MGM_ARG("max_transaction_size", Int64, Mandatory, "Max transaction size"),
    MGM_ARG("max_parallel_transactions",
            Int,
            Mandatory,
            "Max parallel transactions"),
    MGM_ARG("max_parallel_complex_queries",
            Int,
            Mandatory,
            "Max parallel complex queries"),

    MGM_CMD("alter user", &MgmApiSession::alterUser, "", &Basic),
    MGM_ARG("username", String, Mandatory, "User name"),
    MGM_ARG("rate_per_sec",
            Int,
            Mandatory,
            "Max read/write rate per second"),
    MGM_ARG("max_transaction_size", Int64, Mandatory, "Max transaction size"),
    MGM_ARG("max_parallel_transactions",
            Int,
            Mandatory,
            "Max parallel transactions"),
    MGM_ARG("max_parallel_complex_queries",
            Int,
            Mandatory,
            "Max parallel complex queries"),

    MGM_CMD("drop user", &MgmApiSession::dropUser, "", &Basic),
    MGM_ARG("username", String, Mandatory, "User name"),

    MGM_CMD("get user", &MgmApiSession::getUser, "", &Basic),
    MGM_ARG("username", String, Mandatory, "User name"),

    MGM_CMD("list user", &MgmApiSession::listUsers, "", &Basic),
    MGM_ARG("nextUserId", Int, Mandatory, "next User Id"),

    MGM_CMD("backup user", &MgmApiSession::backupUsers, "", &Basic),
    MGM_ARG("nextUserId", Int, Mandatory, "next User Id"),

    MGM_CMD("set user alias", &MgmApiSession::setUserAlias, "", &Basic),
    MGM_ARG("aliasname", String, Mandatory, "User alias name"),
    MGM_ARG("target", String, Mandatory, "Name of the target user"),

    MGM_CMD("drop user alias", &MgmApiSession::dropUserAlias, "", &Basic),
    MGM_ARG("aliasname", String, Mandatory, "User alias name"),

    MGM_CMD("get user alias", &MgmApiSession::getUserAlias, "", &Basic),
    MGM_ARG("aliasname", String, Mandatory, "User alias name"),

    MGM_CMD("list user alias", &MgmApiSession::listUserAliases, "", &Basic),
    MGM_ARG("nextAliasId", Int, Mandatory, "next User Alias Id"),

    MGM_CMD("backup user alias", &MgmApiSession::backupUserAliases, "",
            &Basic),
    MGM_ARG("nextAliasId", Int, Mandatory, "next User Alias Id"),

    MGM_CMD("user capacity", &MgmApiSession::getUserCapacity, "", &Basic),

    MGM_CMD("set quotas", &MgmApiSession::setQuotas, "", &Basic),
    MGM_ARG("database", String, Mandatory, "Database name"),
    MGM_ARG("in_memory_size", Int, Mandatory, "Max in-memory size"),
    MGM_ARG("on_disk_size", Int, Mandatory, "Max on-disk size"),
    MGM_ARG("rate_per_sec",
            Int,
            Mandatory,
            "Max read/write rate per second"),
    MGM_ARG("max_transaction_size", Int64, Mandatory, "Max transaction size"),
    MGM_ARG("max_parallel_transactions",
            Int,
            Mandatory,
            "Max parallel transactions"),
    MGM_ARG("max_parallel_complex_queries",
            Int,
            Mandatory,
            "Max parallel complex queries"),

    MGM_CMD("alter quotas", &MgmApiSession::alterQuotas, "", &Basic),
    MGM_ARG("database", String, Mandatory, "Database name"),
    MGM_ARG("in_memory_size", Int, Mandatory, "Max in-memory size"),
    MGM_ARG("on_disk_size", Int, Mandatory, "Max on-disk size"),
    MGM_ARG("rate_per_sec",
            Int,
            Mandatory,
            "Max read/write rate per second"),
    MGM_ARG("max_transaction_size", Int64, Mandatory, "Max transaction size"),
    MGM_ARG("max_parallel_transactions",
            Int,
            Mandatory,
            "Max parallel transactions"),
    MGM_ARG("max_parallel_complex_queries",
            Int,
            Mandatory,
            "Max parallel complex queries"),

    MGM_CMD("drop quotas", &MgmApiSession::dropQuotas, "", &Basic),
    MGM_ARG("database", String, Mandatory, "Database name"),

    MGM_CMD("get quotas", &MgmApiSession::getQuotas, "", &Basic),
    MGM_ARG("database", String, Mandatory, "Database name"),

    MGM_CMD("list quotas", &MgmApiSession::listQuotas, "", &Basic),
    MGM_ARG("nextDatabaseId", Int, Mandatory, "next Database Id"),

    MGM_CMD("backup quotas", &MgmApiSession::backupQuotas, "", &Basic),
    MGM_ARG("nextDatabaseId", Int, Mandatory, "next Database Id"),

    MGM_CMD("get config", &MgmApiSession::getConfig_v1, "", &Basic),
    MGM_ARG("version", Int, Mandatory, "Configuration version number"),
    MGM_ARG("node", Int, Optional, "Node ID"),
    MGM_ARG("nodetype", Int, Optional, "Type of requesting node"),
    MGM_ARG("from_node", Int, Optional, "Node to get config from"),

    MGM_CMD("get config_v2", &MgmApiSession::getConfig_v2, "", &Basic),
    MGM_ARG("version", Int, Mandatory, "Configuration version number"),
    MGM_ARG("node", Int, Optional, "Node ID"),
    MGM_ARG("nodetype", Int, Optional, "Type of requesting node"),
    MGM_ARG("from_node", Int, Optional, "Node to get config from"),

    MGM_CMD("get nodeid", &MgmApiSession::get_nodeid, "", &Basic),
    MGM_ARG("version", Int, Mandatory, "Configuration version number"),
    MGM_ARG("nodetype", Int, Mandatory, "Node type"),
    MGM_ARG("transporter", String, Optional, "Transporter type"),
    MGM_ARG("nodeid", Int, Optional, "Node ID"),
    MGM_ARG("user", String, Mandatory, "Password"),
    MGM_ARG("password", String, Mandatory, "Password"),
    MGM_ARG("public key", String, Mandatory, "Public key"),
    MGM_ARG("endian", String, Optional, "Endianness"),
    MGM_ARG("name", String, Optional, "Name of connection"),
    MGM_ARG("timeout", Int, Optional, "Timeout in seconds"),
    MGM_ARG("log_event", Int, Optional, "Log failure in cluster log"),

    MGM_CMD("get version", &MgmApiSession::getVersion, "", &Boot),

    MGM_CMD("set clientversion", &MgmApiSession::setClientVersion, "", &Boot),
    MGM_ARG("major", Int, Mandatory, "Client major version"),
    MGM_ARG("minor", Int, Mandatory, "Client minor version"),
    MGM_ARG("build", Int, Mandatory, "Client build version"),

    MGM_CMD("get status", &MgmApiSession::getStatus, "", &Basic),
    MGM_ARG("types", String, Optional, "Types"),

    MGM_CMD("get info clusterlog", &MgmApiSession::getInfoClusterLog, "",
            &Basic),

    MGM_CMD("get cluster loglevel", &MgmApiSession::getClusterLogLevel, "",
            &Basic),

    MGM_CMD("restart node", &MgmApiSession::restart_v1, "", &Basic),
    MGM_ARG("node", String, Mandatory, "Nodes to restart"),
    MGM_ARG("initialstart", Int, Optional, "Initial start"),
    MGM_ARG("nostart", Int, Optional, "No start"),
    MGM_ARG("abort", Int, Optional, "Abort"),

    MGM_CMD("restart node v2", &MgmApiSession::restart_v2, "", &Basic),
    MGM_ARG("node", String, Mandatory, "Nodes to restart"),
    MGM_ARG("initialstart", Int, Optional, "Initial start"),
    MGM_ARG("nostart", Int, Optional, "No start"),
    MGM_ARG("abort", Int, Optional, "Abort"),
    MGM_ARG("force", Int, Optional, "Force"),

    MGM_CMD("restart all", &MgmApiSession::restartAll, "", &Basic),
    MGM_ARG("initialstart", Int, Optional, "Initial start"),
    MGM_ARG("nostart", Int, Optional, "No start"),
    MGM_ARG("abort", Int, Optional, "Abort"),

    MGM_CMD("insert error", &MgmApiSession::insertError, "", &Basic),
    MGM_ARG("node", Int, Mandatory, "Node to receive error"),
    MGM_ARG("error", Int, Mandatory, "Errorcode to insert"),
    MGM_ARG("extra", Int, Optional, "Extra info to error insert"),

    MGM_CMD("set trace", &MgmApiSession::setTrace, "", &Basic),
    MGM_ARG("node", Int, Mandatory, "Node"),
    MGM_ARG("trace", Int, Mandatory, "Trace number"),

    MGM_CMD("log signals", &MgmApiSession::logSignals, "", &Basic),
    MGM_ARG("node", Int, Mandatory, "Node"),
    MGM_ARG("blocks", String, Mandatory, "Blocks (space separated)"),
    MGM_ARG("in", Int, Mandatory, "Log input signals"),
    MGM_ARG("out", Int, Mandatory, "Log output signals"),

    MGM_CMD("start signallog", &MgmApiSession::startSignalLog, "", &Basic),
    MGM_ARG("node", Int, Mandatory, "Node"),

    MGM_CMD("stop signallog", &MgmApiSession::stopSignalLog, "", &Basic),
    MGM_ARG("node", Int, Mandatory, "Node"),

    MGM_CMD("dump state", &MgmApiSession::dumpState, "", &Basic),
    MGM_ARG("node", Int, Mandatory, "Node"),
    MGM_ARG("args", String, Mandatory, "Args(space separated int's)"),

    MGM_CMD("start backup", &MgmApiSession::startBackup, "", &Basic),
    MGM_ARG("completed", Int, Optional, "Wait until completed"),
    MGM_ARG("backupid", Int, Optional, "User input backup id"),
    MGM_ARG("backuppoint", Int, Optional,
            "backup snapshot at start time or complete time"),
    MGM_ARG("encryption_password", LongString, Optional,
            "Encryption password to encrypt the backup files"),
    MGM_ARG("password_length", Int, Optional,
            "Length of encryption password in bytes"),

    MGM_CMD("abort backup", &MgmApiSession::abortBackup, "", &Basic),
    MGM_ARG("id", Int, Mandatory, "Backup id"),

    MGM_CMD("stop", &MgmApiSession::stop_v1, "", &Basic),
    MGM_ARG("node", String, Mandatory, "Node"),
    MGM_ARG("abort", Int, Mandatory, "Node"),

    MGM_CMD("stop v2", &MgmApiSession::stop_v2, "", &Basic),
    MGM_ARG("node", String, Mandatory, "Node"),
    MGM_ARG("abort", Int, Mandatory, "Node"),
    MGM_ARG("force", Int, Optional, "Force"),

    MGM_CMD("stop all", &MgmApiSession::stopAll, "", &Basic),
    MGM_ARG("abort", Int, Mandatory, "Node"),
    MGM_ARG("stop", String, Optional, "MGM/DB or both"),

    MGM_CMD("enter single user", &MgmApiSession::enterSingleUser, "", &Basic),
    MGM_ARG("nodeId", Int, Mandatory, "Node"),
  
    MGM_CMD("exit single user", &MgmApiSession::exitSingleUser, "", &Basic),

    MGM_CMD("get mgm nodeid", &MgmApiSession::get_mgm_nodeid, "", &Basic),

  MGM_CMD("set_location_domain_id", &MgmApiSession::set_location_domain_id, "", &Basic),
    MGM_ARG("node", Int, Mandatory, "node"),
    MGM_ARG("new_location_domain_id", Int, Mandatory, "new location_domain_id"),

  MGM_CMD("set_hostname", &MgmApiSession::set_hostname, "", &Basic),
    MGM_ARG("node", Int, Mandatory, "node"),
    MGM_ARG("new_hostname", String, Mandatory, "new hostname"),

    MGM_CMD("activate", &MgmApiSession::activate, "", &Basic),
    MGM_ARG("node", Int, Mandatory, "node"),

    MGM_CMD("deactivate", &MgmApiSession::deactivate, "", &Basic),
    MGM_ARG("node", Int, Mandatory, "node"),

    MGM_CMD("set_config_param", &MgmApiSession::set_config_param, "", &Basic),
    MGM_ARG("node", Int, Mandatory, "node"),
    MGM_ARG("config_key", Int, Mandatory, "config parameter key"),
    MGM_ARG("config_value_high", Int, Mandatory, "config value high 32 bits"),
    MGM_ARG("config_value_low", Int, Mandatory, "config value low 32 bits"),

    MGM_CMD("set rate limits active", &MgmApiSession::setRateLimitsActive, "",
            &Basic),
    MGM_ARG("active", Int, Mandatory, "ActivateRateLimits, 0 or 1"),

    MGM_CMD("get rate limits active", &MgmApiSession::getRateLimitsActive, "",
            &Basic),

    MGM_CMD("set quotas active", &MgmApiSession::setQuotasActive, "", &Basic),
    MGM_ARG("active", Int, Mandatory, "ActivateQuotas, 0 or 1"),

    MGM_CMD("get quotas active", &MgmApiSession::getQuotasActive, "", &Basic),

    MGM_CMD("start", &MgmApiSession::start, "", &Basic),
    MGM_ARG("node", Int, Mandatory, "Node"),

    MGM_CMD("start all", &MgmApiSession::startAll, "", &Basic),

    MGM_CMD("start tls", &MgmApiSession::startTls, "", &Boot),

    MGM_CMD("bye", &MgmApiSession::bye, "", &Basic),

    MGM_CMD("end session", &MgmApiSession::endSession, "", &Boot),

    MGM_CMD("set loglevel", &MgmApiSession::setLogLevel, "", &Basic),
    MGM_ARG("node", Int, Mandatory, "Node"),
    MGM_ARG("category", Int, Mandatory, "Event category"),
    MGM_ARG("level", Int, Mandatory, "Log level (0-15)"),

    MGM_CMD("set cluster loglevel", &MgmApiSession::setClusterLogLevel, "",
            &Basic),
    MGM_ARG("node", Int, Mandatory, "Node"),
    MGM_ARG("category", Int, Mandatory, "Event category"),
    MGM_ARG("level", Int, Mandatory, "Log level (0-15)"),

    MGM_CMD("set logfilter", &MgmApiSession::setLogFilter, "", &Basic),
    MGM_ARG("level", Int, Mandatory, "Severety level"),
    MGM_ARG("enable", Int, Mandatory, "1=disable, 0=enable, -1=toggle"),

    MGM_CMD("set parameter", &MgmApiSession::setParameter, "", &Basic),
    MGM_ARG("node", Int, Mandatory, "Node"),
    MGM_ARG("parameter", Int, Mandatory, "Parameter"),
    MGM_ARG("value", String, Mandatory, "Value"),

    MGM_CMD("set connection parameter", &MgmApiSession::setConnectionParameter,
            "", &Basic),
    MGM_ARG("node1", Int, Mandatory, "Node1 ID"),
    MGM_ARG("node2", Int, Mandatory, "Node2 ID"),
    MGM_ARG("param", Int, Mandatory, "Parameter"),
    MGM_ARG("value", Int, Mandatory, "Value"),

    MGM_CMD("get connection parameter", &MgmApiSession::getConnectionParameter,
            "", &Basic),
    MGM_ARG("node1", Int, Mandatory, "Node1 ID"),
    MGM_ARG("node2", Int, Mandatory, "Node2 ID"),
    MGM_ARG("param", Int, Mandatory, "Parameter"),

    MGM_CMD("listen event", &MgmApiSession::listen_event, "", &Basic),
    MGM_ARG("node", Int, Optional, "Node"),
    MGM_ARG("parsable", Int, Optional, "Parsable"),
    MGM_ARG("filter", String, Mandatory, "Event category"),

    MGM_CMD("purge stale sessions", &MgmApiSession::purge_stale_sessions, "",
            &Basic),

    MGM_CMD("check connection", &MgmApiSession::check_connection, "", &Boot),

    MGM_CMD("transporter connect", &MgmApiSession::transporter_connect, "",
            &Basic),

    MGM_CMD("get mgmd nodeid", &MgmApiSession::get_mgmd_nodeid, "", &Boot),

    MGM_CMD("report event", &MgmApiSession::report_event, "", &Basic),
    MGM_ARG("length", Int, Mandatory, "Length"),
    MGM_ARG("data", String, Mandatory, "Data"),

    MGM_CMD("list sessions", &MgmApiSession::listSessions, "", &Basic),

    MGM_CMD("list certs", &MgmApiSession::listCerts, "Show TLS certificates",
            &Basic),

    MGM_CMD("get tls stats", &MgmApiSession::getTlsStats, "Get TLS statistics",
            &Basic),
    MGM_CMD("get tls trust", &MgmApiSession::listTrustedCerts,
            "Get TLS Trust Store", &Basic),

    MGM_CMD("get session id", &MgmApiSession::getSessionId, "", &Basic),

    MGM_CMD("get session", &MgmApiSession::getSession, "", &Basic),
    MGM_ARG("id", Int, Mandatory, "SessionID"),

    MGM_CMD("set config", &MgmApiSession::setConfig_v1, "", &Basic),
    MGM_ARG("Content-Length", Int, Mandatory, "Length of config"),
    MGM_ARG("Content-Type", String, Mandatory, "Type of config"),
    MGM_ARG("Content-Transfer-Encoding", String, Mandatory, "encoding"),

    MGM_CMD("set config_v2", &MgmApiSession::setConfig_v2, "", &Basic),
    MGM_ARG("Content-Length", Int, Mandatory, "Length of config"),
    MGM_ARG("Content-Type", String, Mandatory, "Type of config"),
    MGM_ARG("Content-Transfer-Encoding", String, Mandatory, "encoding"),

    MGM_CMD("create nodegroup", &MgmApiSession::create_nodegroup, "", &Basic),
    MGM_ARG("nodes", String, Mandatory, "Nodes"),

    MGM_CMD("drop nodegroup", &MgmApiSession::drop_nodegroup, "", &Basic),
    MGM_ARG("ng", Int, Mandatory, "Nodegroup"),

    MGM_CMD("show config", &MgmApiSession::showConfig, "", &Basic),
    MGM_ARG("Section", String, Optional, "Section name"),
    MGM_ARG("NodeId", Int, Optional, "Nodeid"),
    MGM_ARG("Name", String, Optional, "Parameter name"),

    MGM_CMD("reload config", &MgmApiSession::reloadConfig, "", &Basic),
    MGM_ARG("config_filename", String, Optional, "Reload from path"),
    MGM_ARG("mycnf", Int, Optional, "Reload from my.cnf"),
    MGM_ARG("force", Int, Optional, "Force reload"),

    MGM_CMD("show variables", &MgmApiSession::show_variables, "", &Basic),

    MGM_CMD("dump events", &MgmApiSession::dump_events, "", &Basic),
    MGM_ARG("type", Int, Mandatory, "Type of event"),
    MGM_ARG("nodes", String, Optional, "Nodes to include"),

    MGM_CMD("set ports", &MgmApiSession::set_ports, "", &Basic),
    MGM_ARG("node", Int, Mandatory, "Node which port list concerns"),
    MGM_ARG("num_ports", Int, Mandatory, "Number of ports being set"),

    MGM_END()};

/*** Specialization of Parser<T>::run() for MgmApiSession ***/
template <>
bool Parser<MgmApiSession>::run(Context &ctx, MgmApiSession &session,
                                volatile bool *stop) const {
  const Properties *p = nullptr;
  if (impl->run((ParserImpl::Context *)&ctx, &p, stop)) {
    const ParserRow<MgmApiSession> *cmd = ctx.m_currentCmd;

    require(cmd != nullptr);
    require(ctx.m_aliasUsed.size() == 0);  // The grammar does not use aliases
    require(cmd->function != nullptr);     // ... or CommandWithoutFunction

    if (!session.isArbitratorStartupGateCommandAllowed(cmd, *p)) {
      session.reportArbitratorStartupGateBlocked(cmd->name);
      delete p;
      return true;
    }

    /* Authorization & Access Check */
    CmdAuth *cmdAuthLevel = static_cast<CmdAuth *>(cmd->user_value);
    int auth_result = session.checkAuth(cmdAuthLevel);
    if (auth_result == MgmAuth::result::Ok) {
      (session.*cmd->function)(ctx, *p);  // Call the function
    } else {
      session.reportAuthFailure(auth_result);
    }

    delete p;
    return true;
  }
  return false;
}

extern int g_errorInsert;
#define ERROR_INSERTED(x) (g_errorInsert == x || m_errorInsert == x)

#define SLEEP_ERROR_INSERTED(x) \
  if (ERROR_INSERTED(x)) {      \
    NdbSleep_SecSleep(10);      \
  }

MgmApiSession::MgmApiSession(class MgmtSrvr &mgm, NdbSocket &&sock,
                             Uint64 session_id)
    : m_secure_socket(std::move(sock)),
      m_mgmsrv(mgm),
      m_session_id(session_id),
      m_name("unknown:0") {
  DBUG_ENTER("MgmApiSession::MgmApiSession");
  m_input = new SocketInputStream(m_secure_socket, SOCKET_TIMEOUT);
  m_output = new BufferSocketOutputStream(m_secure_socket, SOCKET_TIMEOUT);
  m_parser = new Parser_t(commands, *m_input);
  m_stopSelf = 0;
  m_ctx = NULL;
  m_mutex = NdbMutex_Create();
  m_errorInsert = 0;
  m_vMajor = m_vMinor = m_vBuild = 0;
  mgm.tls_stat_increment(MgmtSrvr::TlsStats::accepted);
  mgm.tls_stat_increment(MgmtSrvr::TlsStats::current);

  ndb_sockaddr addr;
  if (ndb_getpeername(sock.ndb_socket(), &addr) == 0) {
    char addr_buf[NDB_ADDR_STRLEN];
    char *addr_str = Ndb_inet_ntop(&addr, addr_buf, sizeof(addr_buf));
    char buf[512];
    char *sockaddr_string =
        Ndb_combine_address_port(buf, sizeof(buf), addr_str, addr.get_port());
    m_name.assfmt("%s", sockaddr_string);
  }
  DBUG_VOID_RETURN;
}

bool MgmApiSession::isArbitratorStartupGateCommandAllowed(
    const ParserRow<MgmApiSession> *cmd, const Properties &) const {
  if (!m_mgmsrv.is_arbitrator_startup_gate_enabled()) {
    return true;
  }

  const char *cmd_name = cmd->name;

  /*
   * Let bootstrap/session-management traffic through.  These commands do not
   * make the mgmd look ready to operators, but are needed by TLS setup,
   * connection checks, and transporter socket handoff.
   */
  if (strcmp(cmd_name, "start tls") == 0 ||
      strcmp(cmd_name, "end session") == 0 ||
      strcmp(cmd_name, "bye") == 0 ||
      strcmp(cmd_name, "get version") == 0 ||
      strcmp(cmd_name, "set clientversion") == 0 ||
      strcmp(cmd_name, "check connection") == 0 ||
      strcmp(cmd_name, "get mgmd nodeid") == 0 ||
      strcmp(cmd_name, "transporter connect") == 0) {
    return true;
  }

  if (strcmp(cmd_name, "get nodeid") == 0) {
    return true;
  }

  if (strcmp(cmd_name, "get config") == 0 ||
      strcmp(cmd_name, "get config_v2") == 0) {
    return true;
  }

  if (strcmp(cmd_name, "set ports") == 0) {
    return true;
  }

  return false;
}

void MgmApiSession::reportArbitratorStartupGateBlocked(const char *cmd_name) {
  g_eventLogger->debug(
      "%s: blocked '%s' while waiting for arbitrator selection",
      name(), cmd_name ? cmd_name : "<NULL>");
  /*
   * Well-formed refusal modeled on the "Authorization failed" reply,
   * and the session stays open: mgmapi maps this reply to the
   * retryable NDB_MGM_SERVER_NOT_READY instead of an illegal-reply
   * protocol error, so pollers can retry on the same connection once
   * the gate lifts.
   */
  m_output->println("%s", NDB_MGM_NOT_READY_REPLY);
  m_output->println("Error: Waiting for arbitrator selection");
  m_output->print("\n");
}

MgmApiSession::~MgmApiSession() {
  DBUG_ENTER("MgmApiSession::~MgmApiSession");
  if (m_input) delete m_input;
  if (m_output) delete m_output;
  if (m_parser) delete m_parser;
  if (m_secure_socket.is_valid()) {
    m_secure_socket.close();
  }
  if (m_stopSelf < 0) g_RestartServer = true;
  if (m_stopSelf) g_StopServer = true;
  NdbMutex_Destroy(m_mutex);
  DBUG_VOID_RETURN;
}

void MgmApiSession::runSession() {
  DBUG_ENTER("MgmApiSession::runSession");

  g_eventLogger->debug("%s: Connected!", name());

  Parser_t::Context ctx;
  ctx.m_mutex = m_mutex;
  m_ctx = &ctx;
  bool stop = false;
  while (!stop) {
    NdbMutex_Lock(m_mutex);

    m_input->reset_timeout();
    m_output->reset_timeout();

    if (m_parser->run(ctx, *this)) {
      stop = m_stop;  // Has session been stopped
      assert(ctx.m_status == Parser_t::Ok);
    } else {
      stop = m_stop;  // Has session been stopped
      const char *msg = NULL;
      switch (ctx.m_status) {
        case Parser_t::Eof:  // Client disconnected
          stop = true;
          g_eventLogger->debug("%s: Eof!", name());
          break;

        case Parser_t::ExternalStop:  // Stopped by other thread
          stop = true;
          g_eventLogger->debug("%s: ExternalStop!", name());
          break;

        case Parser_t::NoLine:  // Normal read timeout
        case Parser_t::EmptyLine:
          break;

        case Parser_t::UnknownCommand:
          msg = "Unknown command";
          break;
        case Parser_t::UnknownArgument:
          msg = "Unknown argument";
          break;
        case Parser_t::TypeMismatch:
          msg = "Type mismatch";
          break;
        case Parser_t::InvalidArgumentFormat:
          msg = "Invalid arg. format";
          break;
        case Parser_t::UnknownArgumentType:
          msg = "Unknown argument type";
          break;
        case Parser_t::ArgumentGivenTwice:
          msg = "Argument given twice";
          break;
        case Parser_t::MissingMandatoryArgument:
          msg = "Missing arg.";
          break;

        case Parser_t::Ok:  // Should never happen here
        case Parser_t::CommandWithoutFunction:
          abort();
          break;
      }

      if (msg) {
        g_eventLogger->debug(
            "%s: %s, '%s'", name(), msg,
            ctx.m_currentToken != 0 ? ctx.m_currentToken : "<NULL>");

        // Send result to client
        m_output->println(
            "result: %s, '%s'", msg,
            ctx.m_currentToken != 0 ? ctx.m_currentToken : "<NULL>");
        m_output->print("\n");
      }
    }

    NdbMutex_Unlock(m_mutex);

    // Send output from command to the client
    m_output->flush();
  }

  g_eventLogger->debug("%s: Stopped!", name());

  NdbMutex_Lock(m_mutex);
  m_ctx = NULL;
  if (m_secure_socket.is_valid()) {
    m_secure_socket.close();
  }
  NdbMutex_Unlock(m_mutex);

  g_eventLogger->debug("%s: Disconnected!", name());

  if (m_cert) {
    X509_free(m_cert);
    m_mgmsrv.tls_stat_decrement(MgmtSrvr::TlsStats::tls);
  }
  m_mgmsrv.tls_stat_decrement(MgmtSrvr::TlsStats::current);

  DBUG_VOID_RETURN;
}

/* Check the session's authorization to run a command.
   This is a function of three inputs:
     The current user session's auth level, m_sessionAuthLevel
     The command's auth level
     The server's auth options.
   It returns an int MgmAuth::error code.
*/
int MgmApiSession::checkAuth(CmdAuth *cmdAuth) const {
  const MgmAuth::level &cmdAuthLevel = cmdAuth->level;
  int serverReqLevel = 0;
  if (m_mgmsrv.require_tls()) serverReqLevel = MgmAuth::serverRequiresTls;

  return MgmAuth::checkAuth(cmdAuthLevel, serverReqLevel, m_sessionAuthLevel);
}

int MgmAuth::checkAuth(int cmdAuthLevel, int serverOpt, int sessionAuthLevel) {
  /* Bootstrap commands are always allowed */
  if (cmdAuthLevel & cmdIsBootstrap) return result::Ok;

  /* Check for TLS required by the server */
  if ((serverOpt & serverRequiresTls) && !(sessionAuthLevel & clientHasTls))
    return result::ServerRequiresTls;

  /* All other cases are Okay */
  return result::Ok;
}

void MgmApiSession::reportAuthFailure(int code) {
  m_mgmsrv.tls_stat_increment(MgmtSrvr::TlsStats::authfail);
  m_output->println("Authorization failed");
  m_output->println("Error: %s", MgmAuth::message(code));
  m_output->print("\n");
}

void MgmApiSession::get_nodeid(Parser_t::Context &,
                               const class Properties &args) {
  Uint32 version, nodeid = 0, nodetype = 0xff;
  Uint32 timeout = 20;  // timeout in seconds
  const char *endian = NULL;
  const char *name = NULL;
  Uint32 log_event = 1;

  args.get("version", &version);
  args.get("nodetype", &nodetype);
  // transporter
  args.get("nodeid", &nodeid);
  // user
  // password
  // public key
  args.get("endian", &endian);
  args.get("name", &name);
  args.get("timeout", &timeout);
  /* for backwards compatibility keep track if client uses new protocol */
  const bool log_event_version = args.get("log_event", &log_event);

  m_output->println("get nodeid reply");

  // Check that client says it's using same endian
  {
    union {
      long l;
      char c[sizeof(long)];
    } endian_check;
    endian_check.l = 1;
    if (endian &&
        strcmp(endian, (endian_check.c[sizeof(long) - 1]) ? "big" : "little") !=
            0) {
      m_output->println(
          "result: Node does not have the same "
          "endianness as the management server.");
      m_output->println("%s", "");
      return;
    }
  }

  /**
   * Only the node type is validated here. The client's version is not
   * judged: a node's version compatibility is verified when it registers
   * with the data nodes (API_REGREQ), and the one version dependent rule
   * for allocating an id is the node id range gate below. Clients of other
   * versions, and testMgm which sends version 1, rely on this.
   */
  switch (nodetype) {
    case NODE_TYPE_MGM:
    case NODE_TYPE_API:
    case NODE_TYPE_DB:
      break;
    default:
      m_output->println("result: unknown nodetype %d", nodetype);
      m_output->println("%s", "");
      return;
  }

  ndb_sockaddr client_addr;
  {
    errno = 0;
    int r = ndb_getpeername(m_secure_socket.ndb_socket(), &client_addr);
    if (r != 0) {
      m_output->println("result: getpeername() failed, err= %d",
                        ndb_socket_errno());
      m_output->println("%s", "");
      return;
    }
  }

  /* Check nodeid parameter */
  if (nodeid > MAX_NODES_ID) {
    m_output->println("result: illegal nodeid %u", nodeid);
    m_output->println("%s", "");
    return;
  }

  {
    /**
     * Version gates for high node ids, after the range check so that an id
     * outside the range is "illegal nodeid" whoever asks, and before the
     * allocation so that an old client is refused up front, both when the
     * requested id itself needs a newer version and when the configuration
     * contains high node ids (in the latter case the client would
     * otherwise get a reservation only to be refused at config fetch,
     * leaving a dangling reservation behind).
     */
    const NodeId max_node_id = m_mgmsrv.get_max_node_id();
    const char *reject = nullptr;
    if (nodeid > OLD_MAX_NODES && !ndbd_support_2k_api_nodes(version)) {
      reject = "Requested nodeid requires a version supporting"
               " node ids above 255";
    } else if (nodeid > PREV_MAX_NODES && !ndbd_support_8k_api_nodes(version)) {
      reject = "Requested nodeid requires a version supporting"
               " node ids above 2039";
    } else if (max_node_id > OLD_MAX_NODES &&
               !ndbd_support_2k_api_nodes(version)) {
      reject = "Configuration has node ids above 255,"
               " node version lacks support";
    } else if (max_node_id > PREV_MAX_NODES &&
               !ndbd_support_8k_api_nodes(version)) {
      reject = "Configuration has node ids above 2039,"
               " node version lacks support";
    }
    if (reject != nullptr) {
      m_output->println("result: %s", reject);
      m_output->println("%s", "");
      return;
    }
  }

  NodeId tmp = nodeid;
  BaseString error_string;
  int error_code = 0;
  if (!m_mgmsrv.alloc_node_id(tmp, (ndb_mgm_node_type)nodetype, &client_addr,
                              error_code, error_string, log_event, timeout)) {
    m_output->println("result: %s", error_string.c_str());
    /* only use error_code in reply if client knows about it */
    if (log_event_version) m_output->println("error_code: %d", error_code);
    m_output->println("%s", "");
    return;
  }

  m_output->println("nodeid: %u", tmp);
  m_output->println("result: Ok");
  m_output->println("%s", "");

  if (name) g_eventLogger->info("Node %d: %s", tmp, name);

  return;
}

void
MgmApiSession::setQuotas(Parser_t::Context &,
                         const class Properties &args) {
  const char *database_name = nullptr;
  Uint32 in_memory_size = 0;
  Uint32 on_disk_size = 0;
  Uint32 rate_per_sec = 0;
  Uint32 max_transaction_size = 0;
  Uint32 max_parallel_transactions = 0;
  Uint32 max_parallel_complex_queries = 0;

  // Ignoring mandatory parameter "version"
  args.get("database", &database_name);
  args.get("in_memory_size", &in_memory_size);
  args.get("on_disk_size", &on_disk_size);
  args.get("rate_per_sec", &rate_per_sec);
  args.get("max_transaction_size", &max_transaction_size);
  args.get("max_parallel_transactions", &max_parallel_transactions);
  args.get("max_parallel_complex_queries", &max_parallel_complex_queries);

  g_eventLogger->info("MgmApiSession::setQuotas");
  int error_code;
  NdbOut socket_out(*m_output);
  if ((error_code = m_mgmsrv.set_quotas(database_name,
                                        false,
                                        in_memory_size,
                                        on_disk_size,
                                        rate_per_sec,
                                        max_transaction_size,
                                        max_parallel_transactions,
                                        max_parallel_complex_queries,
                                        socket_out))) {
    if (error_code == -1) return;
    m_output->println("set quotas reply");
    m_output->println("result: %s", "Create Database failed");
    m_output->println("error_code: %d", error_code);
    m_output->println("%s", "");
    return;
  }
  
  m_output->println("set quotas reply");
  m_output->println("result: Ok");
  m_output->println("%s", "");
}

void
MgmApiSession::alterQuotas(Parser_t::Context &,
                           const class Properties &args) {
  const char *database_name = nullptr;
  Uint32 in_memory_size = 0;
  Uint32 on_disk_size = 0;
  Uint32 rate_per_sec = 0;
  Uint32 max_transaction_size = 0;
  Uint32 max_parallel_transactions = 0;
  Uint32 max_parallel_complex_queries = 0;

  // Ignoring mandatory parameter "version"
  args.get("database", &database_name);
  args.get("in_memory_size", &in_memory_size);
  args.get("on_disk_size", &on_disk_size);
  args.get("rate_per_sec", &rate_per_sec);
  args.get("max_transaction_size", &max_transaction_size);
  args.get("max_parallel_transactions", &max_parallel_transactions);
  args.get("max_parallel_complex_queries", &max_parallel_complex_queries);

  g_eventLogger->info("MgmApiSession::alterQuotas");
  int error_code;
  NdbOut socket_out(*m_output);
  if ((error_code = m_mgmsrv.alter_quotas(database_name,
                                          false,
                                          in_memory_size,
                                          on_disk_size,
                                          rate_per_sec,
                                          max_transaction_size,
                                          max_parallel_transactions,
                                          max_parallel_complex_queries,
                                          socket_out))) {
    if (error_code == -1) return;
    m_output->println("alter quotas reply");
    m_output->println("result: %s", "Alter Database failed");
    m_output->println("error_code: %d", error_code);
    m_output->println("%s", "");
    return;
  }
  
  m_output->println("alter quotas reply");
  m_output->println("result: Ok");
  m_output->println("%s", "");
}

void
MgmApiSession::dropQuotas(Parser_t::Context &,
                          const class Properties &args) {
  const char *database_name = nullptr;

  // Ignoring mandatory parameter "version"
  args.get("database", &database_name);

  g_eventLogger->info("MgmApiSession::dropQuotas");
  int error_code;
  NdbOut socket_out(*m_output);
  if ((error_code = m_mgmsrv.drop_quotas(database_name, false, socket_out))) {
    if (error_code == -1) return;
    m_output->println("drop quotas reply");
    m_output->println("result: %s", "Drop Database failed");
    m_output->println("error_code: %d", error_code);
    m_output->println("%s", "");
    return;
  }
  
  m_output->println("drop quotas reply");
  m_output->println("result: Ok");
  m_output->println("%s", "");
}

void
MgmApiSession::getQuotas(Parser_t::Context &,
                         const class Properties &args) {
  const char *database_name = nullptr;
  args.get("database", &database_name);

  m_output->println("get quotas reply");
  NdbOut socket_out(*m_output);
  m_mgmsrv.get_quotas(database_name, false, socket_out);
}

void
MgmApiSession::listQuotas(Parser_t::Context &,
                          const class Properties &args) {
  Uint32 nextDatabaseId = 0;
  args.get("nextDatabaseId", &nextDatabaseId);
  m_output->println("list quotas reply");
  NdbOut socket_out(*m_output);
  m_mgmsrv.list_quotas(nextDatabaseId, false, socket_out);
}

void
MgmApiSession::backupQuotas(Parser_t::Context &,
                          const class Properties &args) {
  Uint32 nextDatabaseId = 0;
  args.get("nextDatabaseId", &nextDatabaseId);
  m_output->println("backup quotas reply");
  NdbOut socket_out(*m_output);
  m_mgmsrv.backup_quotas(nextDatabaseId, false, socket_out);
}


void
MgmApiSession::setUser(Parser_t::Context &,
                       const class Properties &args) {
  const char *user_name = nullptr;
  Uint32 in_memory_size = 0;
  Uint32 on_disk_size = 0;
  Uint32 rate_per_sec = 0;
  Uint32 max_transaction_size = 0;
  Uint32 max_parallel_transactions = 0;
  Uint32 max_parallel_complex_queries = 0;

  // Ignoring mandatory parameter "version"
  args.get("username", &user_name);
  args.get("rate_per_sec", &rate_per_sec);
  args.get("max_transaction_size", &max_transaction_size);
  args.get("max_parallel_transactions", &max_parallel_transactions);
  args.get("max_parallel_complex_queries", &max_parallel_complex_queries);

  g_eventLogger->info("MgmApiSession::setUser");
  int error_code;
  NdbOut socket_out(*m_output);
  if ((error_code = m_mgmsrv.set_quotas(user_name,
                                        true,
                                        in_memory_size,
                                        on_disk_size,
                                        rate_per_sec,
                                        max_transaction_size,
                                        max_parallel_transactions,
                                        max_parallel_complex_queries,
                                        socket_out))) {
    if (error_code == -1) return;
    m_output->println("set user reply");
    m_output->println("result: %s", "Create User failed");
    m_output->println("error_code: %d", error_code);
    m_output->println("%s", "");
    return;
  }
  
  m_output->println("set user reply");
  m_output->println("result: Ok");
  m_output->println("%s", "");
}

void
MgmApiSession::alterUser(Parser_t::Context &,
                         const class Properties &args) {
  const char *user_name = nullptr;
  Uint32 in_memory_size = 0;
  Uint32 on_disk_size = 0;
  Uint32 rate_per_sec = 0;
  Uint32 max_transaction_size = 0;
  Uint32 max_parallel_transactions = 0;
  Uint32 max_parallel_complex_queries = 0;

  // Ignoring mandatory parameter "version"
  args.get("username", &user_name);
  args.get("rate_per_sec", &rate_per_sec);
  args.get("max_transaction_size", &max_transaction_size);
  args.get("max_parallel_transactions", &max_parallel_transactions);
  args.get("max_parallel_complex_queries", &max_parallel_complex_queries);

  g_eventLogger->info("MgmApiSession::alterUser");
  int error_code;
  NdbOut socket_out(*m_output);
  if ((error_code = m_mgmsrv.alter_quotas(user_name,
                                          true,
                                          in_memory_size,
                                          on_disk_size,
                                          rate_per_sec,
                                          max_transaction_size,
                                          max_parallel_transactions,
                                          max_parallel_complex_queries,
                                          socket_out))) {
    if (error_code == -1) return;
    m_output->println("alter user reply");
    m_output->println("result: %s", "Alter User failed");
    m_output->println("error_code: %d", error_code);
    m_output->println("%s", "");
    return;
  }
  
  m_output->println("alter user reply");
  m_output->println("result: Ok");
  m_output->println("%s", "");
}

void
MgmApiSession::dropUser(Parser_t::Context &,
                        const class Properties &args) {
  const char *user_name = nullptr;

  // Ignoring mandatory parameter "version"
  args.get("username", &user_name);

  g_eventLogger->info("MgmApiSession::dropUser");
  int error_code;
  NdbOut socket_out(*m_output);
  if ((error_code = m_mgmsrv.drop_quotas(user_name, true, socket_out))) {
    if (error_code == -1) return;
    m_output->println("drop user reply");
    if (error_code == CreateTableRef::UserHasAliases) {
      m_output->println("result: %s", "Drop User failed, user aliases point"
                        " at the user, drop them first");
    } else {
      m_output->println("result: %s", "Drop User failed");
    }
    m_output->println("error_code: %d", error_code);
    m_output->println("%s", "");
    return;
  }
  
  m_output->println("drop user reply");
  m_output->println("result: Ok");
  m_output->println("%s", "");
}

void
MgmApiSession::getUser(Parser_t::Context &,
                       const class Properties &args) {
  const char *user_name = nullptr;
  args.get("username", &user_name);

  m_output->println("get user reply");
  NdbOut socket_out(*m_output);
  m_mgmsrv.get_quotas(user_name, true, socket_out);
}

void
MgmApiSession::listUsers(Parser_t::Context &,
                         const class Properties &args) {
  Uint32 nextUserId = 0;
  args.get("nextUserId", &nextUserId);
  m_output->println("list user reply");
  NdbOut socket_out(*m_output);
  m_mgmsrv.list_quotas(nextUserId, true, socket_out);
}

void
MgmApiSession::backupUsers(Parser_t::Context &,
                           const class Properties &args) {
  Uint32 nextUserId = 0;
  args.get("nextUserId", &nextUserId);
  m_output->println("backup user reply");
  NdbOut socket_out(*m_output);
  m_mgmsrv.backup_quotas(nextUserId, true, socket_out);
}

/**
 * Prints the reply of a USER ALIAS write command. A failure carries the
 * NDB error text as its result, so the operator learns, for instance,
 * that an alias exists with another target.
 */
void
MgmApiSession::userAliasReply(const char *reply, int error_code) {
  m_output->println("%s", reply);
  if (error_code) {
    char text[256];
    const char *result;
    if (error_code == DropTableRef::NoSuchTable) {
      result = "No such user alias exists";
    } else if (error_code == GetTabInfoRef::TableNotDefined) {
      /* The name exists, but as a user: the kinds share one namespace. */
      result = "The name belongs to a user, not a user alias";
    } else {
      result = m_mgmsrv.getErrorText(error_code, text, sizeof(text));
    }
    m_output->println("result: %s", result);
    m_output->println("error_code: %d", error_code);
  } else {
    m_output->println("result: Ok");
  }
  m_output->println("%s", "");
}

void
MgmApiSession::setUserAlias(Parser_t::Context &,
                            const class Properties &args) {
  const char *alias_name = nullptr;
  const char *target_name = nullptr;
  args.get("aliasname", &alias_name);
  args.get("target", &target_name);
  userAliasReply("set user alias reply",
                 m_mgmsrv.set_user_alias(alias_name, target_name));
}

void
MgmApiSession::dropUserAlias(Parser_t::Context &,
                             const class Properties &args) {
  const char *alias_name = nullptr;
  args.get("aliasname", &alias_name);
  userAliasReply("drop user alias reply",
                 m_mgmsrv.drop_user_alias(alias_name));
}

void
MgmApiSession::getUserAlias(Parser_t::Context &,
                            const class Properties &args) {
  const char *alias_name = nullptr;
  args.get("aliasname", &alias_name);
  m_output->println("get user alias reply");
  NdbOut socket_out(*m_output);
  m_mgmsrv.get_user_alias(alias_name, socket_out);
}

void
MgmApiSession::listUserAliases(Parser_t::Context &,
                               const class Properties &args) {
  Uint32 nextAliasId = 0;
  args.get("nextAliasId", &nextAliasId);
  m_output->println("list user alias reply");
  NdbOut socket_out(*m_output);
  m_mgmsrv.list_user_aliases(nextAliasId, socket_out);
}

void
MgmApiSession::backupUserAliases(Parser_t::Context &,
                                 const class Properties &args) {
  Uint32 nextAliasId = 0;
  args.get("nextAliasId", &nextAliasId);
  m_output->println("backup user alias reply");
  NdbOut socket_out(*m_output);
  m_mgmsrv.backup_user_aliases(nextAliasId, socket_out);
}

void
MgmApiSession::getUserCapacity(Parser_t::Context &,
                               const class Properties &) {
  m_output->println("user capacity reply");
  NdbOut socket_out(*m_output);
  m_mgmsrv.get_user_capacity(socket_out);
}

void MgmApiSession::getConfig_v1(Parser_t::Context &ctx,
                                 const class Properties &args) {
  getConfig(ctx, args, false);
}
void MgmApiSession::getConfig_v2(Parser_t::Context &ctx,
                                 const class Properties &args) {
  getConfig(ctx, args, true);
}

void MgmApiSession::getConfig(Parser_t::Context &, const class Properties &args,
                              bool v2) {
  Uint32 nodetype = NDB_MGM_NODE_TYPE_UNKNOWN;
  Uint32 from_node = 0;
  Uint32 node_id = 0;
  Uint32 version = 0;

  args.get("nodetype", &nodetype);
  args.get("from_node", &from_node);
  args.get("node", &node_id);
  args.get("version", &version);

  SLEEP_ERROR_INSERTED(1);
  m_output->println("get config reply");

  {
    /**
     * Refuse to hand out a configuration containing node ids the client
     * cannot handle. NOTE: this must be a clean protocol error; the old
     * refusal path ended in require(false) which killed mgmd on any
     * old-client fetch.
     */
    const NodeId max_node_id = m_mgmsrv.get_max_node_id();
    if ((max_node_id > OLD_MAX_NODES && !ndbd_support_2k_api_nodes(version)) ||
        (max_node_id > PREV_MAX_NODES && !ndbd_support_8k_api_nodes(version))) {
      m_output->println(
        "result: %s",
        "Configuration has high node ids, incompatible versions");
      m_output->print("\n");
      return;
    }
  }

  BaseString pack64, error;

  UtilBuffer packed;

  bool success =
      (from_node > 0)
          ? m_mgmsrv.get_packed_config_from_node(from_node, pack64, error, v2)
          : m_mgmsrv.get_packed_config((ndb_mgm_node_type)nodetype, pack64,
                                       error, v2, node_id);

  if (!success) {
    m_output->println("result: %s", error.c_str());
    m_output->print("\n");
    return;
  }
  const size_t len = pack64.length();
  assert(strlen(pack64.c_str()) == len);

  m_output->println("result: Ok");
  m_output->println("Content-Length: %zu", len);
  m_output->println("Content-Type: ndbconfig/octet-stream");
  SLEEP_ERROR_INSERTED(2);
  m_output->println("Content-Transfer-Encoding: base64");
  m_output->print("\n");

  if (ERROR_INSERTED(3)) {
    // Return only half the packed config
    m_output->write(pack64.c_str(), len / 2);
    m_output->write("\n", 1);
    return;
  }
  m_output->write(pack64.c_str(), len);
  m_output->write("\n", 1);
  return;
}

void MgmApiSession::insertError(Parser<MgmApiSession>::Context &,
                                Properties const &args) {
  Uint32 extra = 0;
  Uint32 node = 0, error = 0;
  int result = 0;

  args.get("node", &node);
  args.get("error", &error);
  const bool hasExtra = args.get("extra", &extra);
  Uint32 *extraptr = hasExtra ? &extra : 0;

  if (node == m_mgmsrv.getOwnNodeId() &&
      error < MGM_ERROR_MAX_INJECT_SESSION_ONLY) {
    m_errorInsert = error;
    if (error == 0) g_errorInsert = error;
  } else {
    result = m_mgmsrv.insertError(node, error, extraptr);
  }

  m_output->println("insert error reply");
  if (result != 0)
    m_output->println("result: %s", get_error_text(result));
  else
    m_output->println("result: Ok");
  m_output->println("%s", "");
}

void MgmApiSession::setTrace(Parser<MgmApiSession>::Context &,
                             Properties const &args) {
  Uint32 node = 0, trace = 0;

  args.get("node", &node);
  args.get("trace", &trace);

  int result = m_mgmsrv.setTraceNo(node, trace);

  m_output->println("set trace reply");
  if (result != 0)
    m_output->println("result: %s", get_error_text(result));
  else
    m_output->println("result: Ok");
  m_output->println("%s", "");
}

void MgmApiSession::getVersion(Parser<MgmApiSession>::Context &,
                               Properties const &) {
  m_output->println("version");
  m_output->println("id: %d", NDB_VERSION_D);
  m_output->println("major: %d", NDB_VERSION_MAJOR);
  m_output->println("minor: %d", NDB_VERSION_MINOR);
  m_output->println("build: %d", NDB_VERSION_BUILD);
  m_output->println("string: %s", m_mgmsrv.get_version_string());
  m_output->println("mysql_major: %d", NDB_MYSQL_VERSION_MAJOR);
  m_output->println("mysql_minor: %d", NDB_MYSQL_VERSION_MINOR);
  m_output->println("mysql_build: %d", NDB_MYSQL_VERSION_BUILD);
  m_output->println("%s", "");
}

void MgmApiSession::setClientVersion(Parser<MgmApiSession>::Context &,
                                     Properties const &args) {
  DBUG_ENTER("MgmApiSession::setClientVersion");

  args.get("major", &m_vMajor);
  args.get("minor", &m_vMinor);
  args.get("build", &m_vBuild);

#ifdef VM_TRACE
  if (m_vMinor < 10)
  {
    fprintf(stderr, "MGMD set client %p version to %u.0%u.%u\n",
            this,
            m_vMajor,
            m_vMinor,
            m_vBuild);
  }
  else
  {
    fprintf(stderr, "MGMD set client %p version to %u.%u.%u\n",
            this,
            m_vMajor,
            m_vMinor,
            m_vBuild);
  }
#endif

  m_output->println("set clientversion reply");
  m_output->println("result: Ok");
  m_output->println("%s", "");
  DBUG_VOID_RETURN;
}

void MgmApiSession::startBackup(Parser<MgmApiSession>::Context &,
                                Properties const &args) {
  DBUG_ENTER("MgmApiSession::startBackup");
  unsigned backupId;
  unsigned input_backupId = 0;
  unsigned backuppoint = 0;
  Uint32 completed = 2;
  const char *encryption_password = nullptr;
  Uint32 password_length = 0;
  int result;

  args.get("completed", &completed);

  if (args.contains("backupid")) args.get("backupid", &input_backupId);
  if (args.contains("backuppoint")) args.get("backuppoint", &backuppoint);
  if (args.contains("encryption_password")) {
    args.get("encryption_password", &encryption_password);
    assert(args.contains("password_length"));
    args.get("password_length", &password_length);
  }
  result =
      m_mgmsrv.startBackup(backupId, completed, input_backupId, backuppoint,
                           encryption_password, password_length);

  m_output->println("start backup reply");
  if (result != 0) {
    m_output->println("result: %s", get_error_text(result));
  } else {
    m_output->println("result: Ok");
    if (completed) m_output->println("id: %d", backupId);
  }
  m_output->println("%s", "");
  DBUG_VOID_RETURN;
}

void MgmApiSession::abortBackup(Parser<MgmApiSession>::Context &,
                                Properties const &args) {
  Uint32 id = 0;

  args.get("id", &id);

  int result = m_mgmsrv.abortBackup(id);

  m_output->println("abort backup reply");
  if (result != 0)
    m_output->println("result: %s", get_error_text(result));
  else
    m_output->println("result: Ok");
  m_output->println("%s", "");
}

/*****************************************************************************/

void MgmApiSession::dumpState(Parser<MgmApiSession>::Context &,
                              Properties const &args) {
  Uint32 node;
  BaseString args_str;

  args.get("node", &node);
  args.get("args", args_str);

  int result = m_mgmsrv.dumpState(node, args_str.c_str());
  m_output->println("dump state reply");
  if (result != 0)
    m_output->println("result: %s", get_error_text(result));
  else
    m_output->println("result: Ok");
  m_output->println("%s", "");
}

void MgmApiSession::bye(Parser<MgmApiSession>::Context &, Properties const &) {
  m_stop = true;
}

void MgmApiSession::endSession(Parser<MgmApiSession>::Context &,
                               Properties const &) {
  SLEEP_ERROR_INSERTED(4);
  m_output->println("end session reply");
}

void MgmApiSession::getClusterLogLevel(Parser<MgmApiSession>::Context &,
                                       Properties const &) {
  const char *names[] = {
      "startup",    "shutdown", "statistics", "checkpoint", "noderestart",
      "connection", "info",     "warning",    "error",      "congestion",
      "debug",      "backup",   "schema"};

  int const loglevel_count = (CFG_MAX_LOGLEVEL - CFG_MIN_LOGLEVEL + 1);
  static_assert(NDB_ARRAY_SIZE(names) == loglevel_count);
  LogLevel::EventCategory category;

  m_output->println("get cluster loglevel");
  for (int i = 0; i < loglevel_count; i++) {
    category = (LogLevel::EventCategory)i;
    m_output->println(
        "%s: %d", names[i],
        m_mgmsrv.m_event_listner[0].m_logLevel.getLogLevel(category));
  }
  m_output->println("%s", "");
}

void MgmApiSession::setClusterLogLevel(Parser<MgmApiSession>::Context &,
                                       Properties const &args) {
  Uint32 node, level, cat;
  BaseString errorString;
  DBUG_ENTER("MgmApiSession::setClusterLogLevel");
  args.get("node", &node);
  args.get("category", &cat);
  args.get("level", &level);

  DBUG_PRINT("enter", ("node=%d, category=%d, level=%d", node, cat, level));

  m_output->println("set cluster loglevel reply");

  if (level > NDB_MGM_MAX_LOGLEVEL) {
    m_output->println("result: Invalid loglevel %d", level);
    m_output->println("%s", "");
    DBUG_VOID_RETURN;
  }

  LogLevel::EventCategory category =
      (LogLevel::EventCategory)(cat - (int)CFG_MIN_LOGLEVEL);

  m_mgmsrv.m_event_listner.lock();
  if (m_mgmsrv.m_event_listner[0].m_logLevel.setLogLevel(category, level)) {
    m_output->println("result: Invalid category %d", category);
    m_output->println("%s", "");
    m_mgmsrv.m_event_listner.unlock();
    DBUG_VOID_RETURN;
  }
  m_mgmsrv.m_event_listner.unlock();

  {
    LogLevel tmp;
    m_mgmsrv.m_event_listner.update_max_log_level(tmp);
  }

  m_output->println("result: Ok");
  m_output->println("%s", "");
  DBUG_VOID_RETURN;
}

void MgmApiSession::setLogLevel(Parser<MgmApiSession>::Context &,
                                Properties const &args) {
  Uint32 node = 0, level = 0, cat;
  BaseString errorString;
  args.get("node", &node);
  args.get("category", &cat);
  args.get("level", &level);

  if (level > NDB_MGM_MAX_LOGLEVEL) {
    m_output->println("set loglevel reply");
    m_output->println("result: Invalid loglevel: %s", errorString.c_str());
    m_output->println("%s", "");
    return;
  }

  LogLevel::EventCategory category =
      (LogLevel::EventCategory)(cat - (int)CFG_MIN_LOGLEVEL);

  {
    LogLevel ll;
    ll.setLogLevel(category, level);
    m_mgmsrv.m_event_listner.update_max_log_level(ll);
  }

  m_output->println("set loglevel reply");
  m_output->println("result: Ok");
  m_output->println("%s", "");
}

void MgmApiSession::stopSignalLog(Parser<MgmApiSession>::Context &,
                                  Properties const &args) {
  Uint32 node;

  args.get("node", &node);

  int result = m_mgmsrv.stopSignalTracing(node);

  m_output->println("stop signallog reply");
  if (result != 0)
    m_output->println("result: %s", get_error_text(result));
  else
    m_output->println("result: Ok");
  m_output->println("%s", "");
}

void MgmApiSession::restart_v1(Parser<MgmApiSession>::Context &,
                               Properties const &args) {
  restart(args, 1);
}

void MgmApiSession::restart_v2(Parser<MgmApiSession>::Context &,
                               Properties const &args) {
  restart(args, 2);
}

void MgmApiSession::restart(Properties const &args, int version) {
  Uint32 nostart = 0, initialstart = 0, abort = 0, force = 0;
  const char *nodes_str;
  Vector<NodeId> nodes;

  args.get("initialstart", &initialstart);
  args.get("nostart", &nostart);
  args.get("abort", &abort);
  args.get("node", &nodes_str);
  args.get("force", &force);

  char *p, *last;
  char *nodes_tmpstr = strdup(nodes_str);
  for ((p = my_strtok_r(nodes_tmpstr, " ", &last)); p;
       (p = my_strtok_r(nullptr, " ", &last))) {
    nodes.push_back(atoi(p));
  }
  free(nodes_tmpstr);

  int restarted = 0;
  int result =
      m_mgmsrv.restartNodes(nodes, &restarted, nostart != 0, initialstart != 0,
                            abort != 0, force != 0, &m_stopSelf);

  if (result == UNSUPPORTED_NODE_SHUTDOWN && nodes.size() > 1 && force) {
    /**
     * We don't support multi node graceful shutdown...
     *   add "-a" and try again
     */
    abort = 1;
    result = m_mgmsrv.restartNodes(nodes, &restarted, nostart != 0,
                                   initialstart != 0, abort != 0, force != 0,
                                   &m_stopSelf);
  }

  if (force && (result == NODE_SHUTDOWN_WOULD_CAUSE_SYSTEM_CRASH ||
                result == UNSUPPORTED_NODE_SHUTDOWN)) {
    // Force restart by restarting all nodes
    result = m_mgmsrv.restartDB(nostart, initialstart, false, &restarted);
  }

  m_output->println("restart reply");
  if (result != 0) {
    m_output->println("result: %d-%s", result, get_error_text(result));
  } else
    m_output->println("result: Ok");
  m_output->println("restarted: %d", restarted);
  if (version > 1) m_output->println("disconnect: %d", (m_stopSelf) ? 1 : 0);
  m_output->println("%s", "");
}

void MgmApiSession::restartAll(Parser<MgmApiSession>::Context &,
                               Properties const &args) {
  Uint32 nostart = 0;
  Uint32 initialstart = 0;
  Uint32 abort = 0;

  args.get("initialstart", &initialstart);
  args.get("abort", &abort);
  args.get("nostart", &nostart);

  int count = 0;
  int result = m_mgmsrv.restartDB(nostart, initialstart, abort, &count);

  m_output->println("restart reply");
  if (result != 0)
    m_output->println("result: %d-%s", result, get_error_text(result));
  else
    m_output->println("result: Ok");
  m_output->println("restarted: %d", count);
  m_output->println("%s", "");
}

static void printNodeStatus(OutputStream *output, MgmtSrvr &mgmsrv,
                            enum ndb_mgm_node_type type,
                            bool include_single_user_state) {
  NodeId nodeId = 0;
  while (mgmsrv.getNextNodeId(&nodeId, type)) {
    enum ndb_mgm_node_status status;
    Uint32 startPhase = 0, version = 0, mysql_version = 0, dynamicId = 0,
           nodeGroup = 0, connectCount = 0;
    bool system;
    bool is_single_user = false;
    const char *address = NULL;
    char addr_buf[NDB_ADDR_STRLEN];

    mgmsrv.status(nodeId, &status, &version, &mysql_version, &startPhase,
                  &system, &dynamicId, &nodeGroup, &connectCount, &address,
                  addr_buf, sizeof(addr_buf), &is_single_user);
    output->println("node.%d.type: %s", nodeId,
                    ndb_mgm_get_node_type_string(type));
    output->println("node.%d.status: %s", nodeId,
                    ndb_mgm_get_node_status_string(status));
    output->println("node.%d.version: %d", nodeId, version);
    output->println("node.%d.mysql_version: %d", nodeId, mysql_version);
    output->println("node.%d.startphase: %d", nodeId, startPhase);
    output->println("node.%d.dynamic_id: %d", nodeId, dynamicId);
    output->println("node.%d.node_group: %d", nodeId, nodeGroup);
    output->println("node.%d.connect_count: %d", nodeId, connectCount);
    output->println("node.%d.address: %s", nodeId, address ? address : "");
    if (include_single_user_state) {
      output->println("node.%d.is_single_user: %d", nodeId, is_single_user);
    }
  }
}

void MgmApiSession::getStatus(Parser<MgmApiSession>::Context &,
                              Properties const &args) {
  Uint32 i;
  int noOfNodes = 0;
  BaseString typestring;
  bool include_single_user_state = false;

  /**
   * Check whether MGMAPI client version info is known
   * and whether it understands the single user mode info
   */
  if (m_vMajor != 0) {
    if (NDB_MAKE_VERSION(m_vMajor, m_vMinor, m_vBuild) >=
        NDB_MAKE_VERSION(8, 0, 22)) {
      /* Support single user mode info in client */
      include_single_user_state = true;
    }
  }

  enum ndb_mgm_node_type types[NDB_MGM_NODE_TYPE_MAX + 1];
  if (args.get("types", typestring)) {
    Vector<BaseString> tmp;
    typestring.split(tmp, " ");
    for (i = 0; i < tmp.size() && i < NDB_MGM_NODE_TYPE_MAX; i++) {
      types[i] = ndb_mgm_match_node_type(tmp[i].c_str());
      if (types[i] == NDB_MGM_NODE_TYPE_UNKNOWN) {
        // Either end of typestring or junk found
        break;
      }
    }
    types[i] = NDB_MGM_NODE_TYPE_UNKNOWN;
  } else {
    types[0] = NDB_MGM_NODE_TYPE_NDB;
    types[1] = NDB_MGM_NODE_TYPE_MGM;
    types[2] = NDB_MGM_NODE_TYPE_API;
    types[3] = NDB_MGM_NODE_TYPE_UNKNOWN;
  }

  for (i = 0; types[i] != NDB_MGM_NODE_TYPE_UNKNOWN; i++) {
    NodeId nodeId = 0;
    while (m_mgmsrv.getNextNodeId(&nodeId, types[i])) noOfNodes++;
  }

  if (ERROR_INSERTED(10001)) {
    /**
     * Close the session with no reply, as a management server that is on
     * its way down does. The error insert is for all sessions, so a client
     * that connects again and asks for the status is dropped as well.
     */
    m_stop = true;
    return;
  }

  SLEEP_ERROR_INSERTED(5);
  m_output->println("node status");
  SLEEP_ERROR_INSERTED(6);
  m_output->println("nodes: %d", noOfNodes);
  for (i = 0; types[i] != NDB_MGM_NODE_TYPE_UNKNOWN; i++) {
    SLEEP_ERROR_INSERTED(int(7 + i));
    printNodeStatus(m_output, m_mgmsrv, types[i], include_single_user_state);
  }
  m_output->println("%s", "");
}

static bool isEventLogFilterEnabled(Logger::LoggerLevel severity) {
  return g_eventLogger->isEnable(severity);
}

void MgmApiSession::getInfoClusterLog(Parser<MgmApiSession>::Context &,
                                      Properties const &) {
  const char *names[] = {"enabled", "debug",    "info", "warning",
                         "error",   "critical", "alert"};

  m_output->println("clusterlog");
  for (int i = 0; i < 7; i++) {
    auto level = Logger::to_enum_LoggerLevel(i);
    assert(level.has_value());
    bool enabled = level.has_value() && isEventLogFilterEnabled(level.value());
    m_output->println("%s: %d", names[i], enabled);
  }
  m_output->println("%s", "");
}

void MgmApiSession::stop_v1(Parser<MgmApiSession>::Context &,
                            Properties const &args) {
  stop(args, 1);
}

void MgmApiSession::stop_v2(Parser<MgmApiSession>::Context &,
                            Properties const &args) {
  stop(args, 2);
}

void MgmApiSession::stop(Properties const &args, int version) {
  Uint32 abort, force = 0;
  const char *nodes_str;
  Vector<NodeId> nodes;

  args.get("node", &nodes_str);
  if (nodes_str == NULL) {
    m_output->println("stop reply");
    m_output->println("result: empty node list");
    m_output->println("%s", "");
    return;
  }
  args.get("abort", &abort);
  args.get("force", &force);

  char *p, *last;
  char *nodes_tmpstr = strdup(nodes_str);
  for ((p = my_strtok_r(nodes_tmpstr, " ", &last)); p;
       (p = my_strtok_r(nullptr, " ", &last))) {
    nodes.push_back(atoi(p));
  }
  free(nodes_tmpstr);

  int stopped = 0;
  int result = 0;
  if (nodes.size()) {
    result = m_mgmsrv.stopNodes(nodes, &stopped, abort != 0, force != 0,
                                &m_stopSelf);

    if (result == UNSUPPORTED_NODE_SHUTDOWN && nodes.size() > 1 && force) {
      /**
       * We don't support multi node graceful shutdown...
       *   add "-a" and try again
       */
      abort = 1;
      result = m_mgmsrv.stopNodes(nodes, &stopped, abort != 0, force != 0,
                                  &m_stopSelf);
    }

    if (force && (result == NODE_SHUTDOWN_WOULD_CAUSE_SYSTEM_CRASH ||
                  result == UNSUPPORTED_NODE_SHUTDOWN)) {
      // Force stop and shutdown all remaining nodes
      result = m_mgmsrv.shutdownDB(&stopped, false);
    }
  }

  m_output->println("stop reply");
  if (result != 0)
    m_output->println("result: %s", get_error_text(result));
  else
    m_output->println("result: Ok");
  m_output->println("stopped: %d", stopped);
  if (version > 1) m_output->println("disconnect: %d", (m_stopSelf) ? 1 : 0);
  m_output->println("%s", "");
}

void MgmApiSession::stopAll(Parser<MgmApiSession>::Context &,
                            Properties const &args) {
  int stopped[2] = {0, 0};
  Uint32 abort;
  args.get("abort", &abort);

  BaseString stop;
  const char *tostop = "db";
  int ver = 1;
  if (args.get("stop", stop)) {
    tostop = stop.c_str();
    ver = 2;
  }

  int result = 0;
  if (strstr(tostop, "db"))
    result = m_mgmsrv.shutdownDB(&stopped[0], abort != 0);
  if (!result && strstr(tostop, "mgm"))
    result = m_mgmsrv.shutdownMGM(&stopped[1], abort != 0, &m_stopSelf);

  m_output->println("stop reply");
  if (result != 0)
    m_output->println("result: %s", get_error_text(result));
  else
    m_output->println("result: Ok");
  m_output->println("stopped: %d", stopped[0] + stopped[1]);
  if (ver > 1) m_output->println("disconnect: %d", (m_stopSelf) ? 1 : 0);
  m_output->println("%s", "");
}

void MgmApiSession::enterSingleUser(Parser<MgmApiSession>::Context &,
                                    Properties const &args) {
  int stopped = 0;
  Uint32 nodeId = 0;
  int result = 0;
  args.get("nodeId", &nodeId);

  result = m_mgmsrv.enterSingleUser(&stopped, nodeId);
  m_output->println("enter single user reply");
  if (result != 0) {
    m_output->println("result: %s", get_error_text(result));
  } else {
    m_output->println("result: Ok");
  }
  m_output->println("%s", "");
}

void MgmApiSession::exitSingleUser(Parser<MgmApiSession>::Context &,
                                   Properties const &args) {
  int stopped = 0;
  int result = m_mgmsrv.exitSingleUser(&stopped, false);
  m_output->println("exit single user reply");
  if (result != 0)
    m_output->println("result: %s", get_error_text(result));
  else
    m_output->println("result: Ok");
  m_output->println("%s", "");
}

void MgmApiSession::startSignalLog(Parser<MgmApiSession>::Context &,
                                   Properties const &args) {
  Uint32 node;

  args.get("node", &node);

  int result = m_mgmsrv.startSignalTracing(node);

  m_output->println("start signallog reply");
  if (result != 0)
    m_output->println("result: %s", get_error_text(result));
  else
    m_output->println("result: Ok");
  m_output->println("%s", "");
}

void MgmApiSession::logSignals(Parser<MgmApiSession>::Context &,
                               Properties const &args) {
  Uint32 node = 0, in = 0, out = 0;
  //  BaseString blocks;
  BaseString blockList;
  char *blockName;
  args.get("node", &node);
  args.get("in", &in);
  args.get("out", &out);
  args.get("blocks", blockList);
  // fast fix - pekka
  char buf[200];
  BaseString::snprintf(buf, 200, "%s", blockList.c_str());
  Vector<BaseString> blocks;

  blockName = strtok(buf, "|");
  while (blockName != NULL) {
    blocks.push_back(blockName);
    blockName = strtok(NULL, "|");
  }

  if (in > 1 || out > 1) return; /* Invalid arguments */

  const MgmtSrvr::LogMode modes[] = {
      MgmtSrvr::Off,
      MgmtSrvr::Out,
      MgmtSrvr::In,
      MgmtSrvr::InOut,
  };
  MgmtSrvr::LogMode mode = modes[in << 1 | out];

  int result = m_mgmsrv.setSignalLoggingMode(node, mode, blocks);

  m_output->println("log signals reply");
  if (result != 0)
    m_output->println("result: %s", get_error_text(result));
  else
    m_output->println("result: Ok");
  m_output->println("%s", "");
}

void
MgmApiSession::get_mgm_nodeid(Parser<MgmApiSession>::Context &,
                              Properties const &args)
{
  NodeId node_id = m_mgmsrv.get_mgm_nodeid_request();
  m_output->println("get mgm nodeid reply");
  m_output->println("result: Ok");
  m_output->println("nodeid: %u", node_id);
  m_output->println("%s", "");
}

void
MgmApiSession::set_location_domain_id(Parser<MgmApiSession>::Context &,
                                      Properties const &args)
{
  Uint32 node;
  Uint32 new_location_domain_id;

  bool arg1 = args.get("node", &node);
  bool arg2 = args.get("new_location_domain_id", &new_location_domain_id);
  int result;
  if (arg1 && arg2)
  {
    result = m_mgmsrv.set_location_domain_id_request(
      node, new_location_domain_id);
  }
  else
  {
    result = INCORRECT_MGM_COMMAND;
  }

  m_output->println("set_location_domain_id reply");
  if(result != 0)
    m_output->println("result: %s", get_error_text(result));
  else
    m_output->println("result: Ok");
  m_output->println("%s", "");
}

void
MgmApiSession::set_hostname(Parser<MgmApiSession>::Context &,
                            Properties const &args)
{
  Uint32 node;
  const char *new_hostname;

  bool arg1 = args.get("node", &node);
  bool arg2 = args.get("new_hostname", &new_hostname);
  int result;
  if (arg1 && arg2)
  {
    result = m_mgmsrv.set_hostname_request(node, new_hostname);
  }
  else
  {
    result = INCORRECT_MGM_COMMAND;
  }

  m_output->println("set_hostname reply");
  if(result != 0)
    m_output->println("result: %s", get_error_text(result));
  else
    m_output->println("result: Ok");
  m_output->println("%s", "");
}

void
MgmApiSession::activate(Parser<MgmApiSession>::Context &,
                        Properties const &args)
{
  Uint32 node;

  int result;
  if (args.get("node", &node))
  {
    result = m_mgmsrv.activate_request(node);
  }
  else
  {
    result = INCORRECT_MGM_COMMAND;
  }

  m_output->println("activate reply");
  if(result != 0)
    m_output->println("result: %s", get_error_text(result));
  else
    m_output->println("result: Ok");
  m_output->println("%s", "");
}

void
MgmApiSession::deactivate(Parser<MgmApiSession>::Context &,
                          Properties const &args)
{
  Uint32 node;
  int result;

  if (args.get("node", &node))
  {
    result = m_mgmsrv.deactivate_request(node);
  }
  else
  {
    result = INCORRECT_MGM_COMMAND;
  }
  m_output->println("deactivate reply");
  if(result != 0)
    m_output->println("result: %s", get_error_text(result));
  else
    m_output->println("result: Ok");
  m_output->println("%s", "");
}

void
MgmApiSession::set_config_param(Parser<MgmApiSession>::Context &,
                                Properties const &args)
{
  Uint32 node;
  Uint32 config_key = 0;
  Uint32 config_value_high = 0;
  Uint32 config_value_low = 0;

  bool ok = args.get("node", &node);
  ok = ok && args.get("config_key", &config_key);
  ok = ok && args.get("config_value_high", &config_value_high);
  ok = ok && args.get("config_value_low", &config_value_low);

  int result;
  if (ok)
  {
    Uint64 config_value = (Uint64(config_value_high) << 32) |
                           Uint64(config_value_low);
    result = m_mgmsrv.set_config_param_request(node, config_key, config_value);
  }
  else
  {
    result = INCORRECT_MGM_COMMAND;
  }

  m_output->println("set_config_param reply");
  if(result != 0)
    m_output->println("result: %s", get_error_text(result));
  else
    m_output->println("result: Ok");
  m_output->println("%s", "");
}

/**
 * The kill switch of every rate limit or of every quota. saved: 0 means
 * the save failed and nothing was applied; saved: 1 with applied: 0 means
 * a connected data node did not take the value, and the result names it.
 */
void
MgmApiSession::setActivateSwitch(Uint32 key, const char *reply,
                                 Properties const &args)
{
  Uint32 active = 0;
  args.get("active", &active);

  bool saved = false;
  BaseString msg;
  int error_code;
  if (active > 1)
  {
    msg.assign("active must be 0 or 1");
    error_code = INCORRECT_MGM_COMMAND;
  }
  else
  {
    error_code = m_mgmsrv.set_activate_switch(key, active, saved, msg);
  }

  m_output->println("%s", reply);
  m_output->println("result: %s", error_code == 0 ? "Ok" : msg.c_str());
  m_output->println("saved: %d", saved ? 1 : 0);
  m_output->println("applied: %d", error_code == 0 ? 1 : 0);
  if (error_code != 0)
    m_output->println("error_code: %d", error_code);
  m_output->println("%s", "");
}

void
MgmApiSession::getActivateSwitch(Uint32 key, const char *reply)
{
  m_output->println("%s", reply);
  m_output->println("result: Ok");
  m_output->println("active: %u", m_mgmsrv.get_activate_switch(key));
  m_output->println("%s", "");
}

void
MgmApiSession::setRateLimitsActive(Parser<MgmApiSession>::Context &,
                                   Properties const &args)
{
  setActivateSwitch(CFG_DB_ACTIVATE_RATE_LIMITS,
                    "set rate limits active reply", args);
}

void
MgmApiSession::getRateLimitsActive(Parser<MgmApiSession>::Context &,
                                   Properties const &)
{
  getActivateSwitch(CFG_DB_ACTIVATE_RATE_LIMITS,
                    "get rate limits active reply");
}

void
MgmApiSession::setQuotasActive(Parser<MgmApiSession>::Context &,
                               Properties const &args)
{
  setActivateSwitch(CFG_DB_ACTIVATE_QUOTAS, "set quotas active reply", args);
}

void
MgmApiSession::getQuotasActive(Parser<MgmApiSession>::Context &,
                               Properties const &)
{
  getActivateSwitch(CFG_DB_ACTIVATE_QUOTAS, "get quotas active reply");
}

void
MgmApiSession::start(Parser<MgmApiSession>::Context &,
		     Properties const &args) {
  Uint32 node;

  args.get("node", &node);

  int result = m_mgmsrv.sendSTART_ORD(node);

  m_output->println("start reply");
  if (result != 0)
    m_output->println("result: %s", get_error_text(result));
  else
    m_output->println("result: Ok");
  m_output->println("%s", "");
}

void MgmApiSession::startAll(Parser<MgmApiSession>::Context &,
                             Properties const &) {
  NodeId node = 0;
  int started = 0;

  while (m_mgmsrv.getNextNodeId(&node, NDB_MGM_NODE_TYPE_NDB))
    if (m_mgmsrv.sendSTART_ORD(node) == 0) started++;

  m_output->println("start reply");
  m_output->println("result: Ok");
  m_output->println("started: %d", started);
  m_output->println("%s", "");
}

int mgmsession_on_verify(int r, X509_STORE_CTX *ctx) {
  int idx = SSL_get_ex_data_X509_STORE_CTX_idx();
  if (idx >= 0) {
    SSL *ssl = static_cast<SSL *>(X509_STORE_CTX_get_ex_data(ctx, idx));
    if (ssl) {
      MgmApiSession *s = static_cast<MgmApiSession *>(SSL_get_ex_data(ssl, 0));
      if (s) return s->on_verify(r, ctx);
    }
  }
  assert(false);                            // SSL_set_ex_data() problem
  return TlsKeyManager::on_verify(0, ctx);  // fail verification
}

int MgmApiSession::on_verify(int r, X509_STORE_CTX *ctx) {
  /* If result is 1, verification has succeeded at this depth; on_verify()
     will be called again at the next lower depth until verification fails or
     depth is zero. */
  int depth = X509_STORE_CTX_get_error_depth(ctx);
  if (r == 1 && depth == 0) {
    /* certificate verification has succeeded */
    m_sessionAuthLevel |= (MgmAuth::clientHasTls | MgmAuth::clientHasCert);
    assert(m_cert == nullptr);
    m_cert = X509_STORE_CTX_get_current_cert(ctx);
    X509_up_ref(m_cert);
    m_mgmsrv.tls_stat_increment(MgmtSrvr::TlsStats::upgraded);
    m_mgmsrv.tls_stat_increment(MgmtSrvr::TlsStats::tls);
  }
  return TlsKeyManager::on_verify(r, ctx);
}

void MgmApiSession::startTls(Parser<MgmApiSession>::Context &,
                             Properties const &) {
  struct ssl_ctx_st *ctx = nullptr;
  struct ssl_st *ssl = nullptr;
  const char *result = "Failed";

  if (m_secure_socket.has_tls()) {
    result = "Already Connected";
  } else {
    ctx = m_mgmsrv.tlsKeyManager()->ctx();
  }

  if (ctx) ssl = NdbSocket::get_server_ssl(ctx);

  if (ssl) result = "Ok";

  /* Send the reply to the client */
  m_output->println("start tls reply");
  m_output->println("result: %s", result);
  m_output->println("%s", "");
  m_output->flush();

  /* Override the default verify callback, and run the TLS handshake */
  if (ssl) {
    if (m_secure_socket.associate(ssl)) {
      SSL_set_ex_data(ssl, 0, this);
      SSL_set_verify(ssl, SSL_VERIFY_PEER | SSL_VERIFY_FAIL_IF_NO_PEER_CERT,
                     mgmsession_on_verify);
      m_secure_socket.do_tls_handshake();
    } else
      NdbSocket::free_ssl(ssl);
  }
}

static bool setEventLogFilter(Logger::LoggerLevel severity, int enable) {
  Logger::LoggerLevel level = severity;
  if (enable > 0) {
    g_eventLogger->enable(level);
  } else if (enable == 0) {
    g_eventLogger->disable(level);
  } else {
    /* enable is < 0 => toggle the filter value */
    if (g_eventLogger->isEnable(level))
      g_eventLogger->disable(level);
    else
      g_eventLogger->enable(level);
  }
  return g_eventLogger->isEnable(level);
}

void MgmApiSession::setLogFilter(Parser_t::Context &ctx,
                                 const class Properties &args) {
  Uint32 severity;
  Uint32 enable;

  args.get("level", &severity);
  args.get("enable", &enable);

  auto level = Logger::to_enum_LoggerLevel(severity);
  if (!level.has_value()) {
    m_output->println("set logfilter reply");
    m_output->println("result: Invalid level: %u", severity);
    m_output->println("%s", "");
    return;
  }

  bool result = setEventLogFilter(level.value(), enable);
  m_output->println("set logfilter reply");
  m_output->println("result: %d", result);
  m_output->println("%s", "");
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

static void logevent2str(BaseString &str, int eventType, const Uint32 *theData,
                         Uint32 len, NodeId nodeId, Uint32 timeval,
                         char *pretty_text, size_t pretty_text_size) {
  str.assign("log event reply\n");
  str.appfmt("type=%d\n", eventType);
  str.appfmt("time=%d\n", timeval);
  str.appfmt("source_nodeid=%d\n", nodeId);
  unsigned i;
  for (i = 0; ndb_logevent_body[i].token; i++) {
    if (ndb_logevent_body[i].type == eventType) break;
  }

  if (ndb_logevent_body[i].token) {
    do {
      int val = theData[ndb_logevent_body[i].index];
      if (ndb_logevent_body[i].index_fn)
        val = (*(ndb_logevent_body[i].index_fn))(val);
      str.appfmt("%s=%d\n", ndb_logevent_body[i].token, val);
      if (strcmp(ndb_logevent_body[i].token, "error") == 0) {
        int pretty_text_len = (int)strlen(pretty_text);
        if (pretty_text_size - pretty_text_len - 3 > 0) {
          BaseString::snprintf(pretty_text + pretty_text_len, 4, " - ");
          ndb_error_string(val, pretty_text + (pretty_text_len + 3),
                           (int)(pretty_text_size - pretty_text_len - 3));
        }
      }
    } while (ndb_logevent_body[++i].type == eventType);
  } else {
    str.append("data=");
    for (i = 1; i < len; i++) str.appfmt("%u ", theData[i]);
    str.append("\n");
  }
}

void Ndb_mgmd_event_service::log(int eventType, const Uint32 *theData,
                                 Uint32 len, NodeId nodeId) {
  Uint32 threshold;
  LogLevel::EventCategory cat;
  Logger::LoggerLevel severity;
  EventLoggerBase::EventTextFunction textF;
  int i, n;
  DBUG_ENTER("Ndb_mgmd_event_service::log");
  DBUG_PRINT("enter", ("eventType=%d, nodeid=%d", eventType, nodeId));

  if (EventLoggerBase::event_lookup(eventType, cat, threshold, severity, textF))
    DBUG_VOID_RETURN;

  // Generate the message for pretty format clients
  char pretty_text[512];
  EventLogger::getText(pretty_text, sizeof(pretty_text), textF, theData, len,
                       nodeId);

  // Generate the message for parseable format clients
  // and if there is a field named "error" append the ndb_error_string
  // for that error number to the end of the pretty format message
  BaseString str;
  logevent2str(str, eventType, theData, len, nodeId, 0, pretty_text,
               sizeof(pretty_text));

  Vector<NdbSocket *> copy;
  m_clients.lock();
  for (i = m_clients.size() - 1; i >= 0; i--) {
    if (threshold <= m_clients[i].m_logLevel.getLogLevel(cat)) {
      if (m_clients[i].m_socket_ptr == nullptr) continue;

      if (!m_clients[i].m_socket_ptr->is_valid()) continue;

      SocketOutputStream out(*m_clients[i].m_socket_ptr);

      int r;
      if (m_clients[i].m_parsable) {
        unsigned len = str.length();
        r = out.write(str.c_str(), len);
      } else {
        unsigned len = (unsigned)strlen(pretty_text);
        r = out.write(pretty_text, len);
      }

      if (!(r < 0)) {
        r = out.write("\n", 1);
      }

      if (r < 0) {
        copy.push_back(m_clients[i].m_socket_ptr);
        m_clients.erase(i, false);
      }
    }
  }
  m_clients.unlock();

  if ((n = (int)copy.size())) {
    for (i = 0; i < n; i++) {
      copy[i]->close();
      delete copy[i];
    }

    LogLevel tmp;
    tmp.clear();
    m_clients.lock();
    for (i = m_clients.size() - 1; i >= 0; i--)
      tmp.set_max(m_clients[i].m_logLevel);
    m_clients.unlock();
    update_log_level(tmp);
  }
  DBUG_VOID_RETURN;
}

void Ndb_mgmd_event_service::update_max_log_level(const LogLevel &log_level) {
  LogLevel tmp = log_level;
  m_clients.lock();
  for (int i = m_clients.size() - 1; i >= 0; i--)
    tmp.set_max(m_clients[i].m_logLevel);
  m_clients.unlock();
  update_log_level(tmp);
}

void Ndb_mgmd_event_service::update_log_level(const LogLevel &tmp) {
  m_logLevel = tmp;
  EventSubscribeReq req;
  req.assign(tmp);
  // send update to all nodes
  req.blockRef = 0;
  m_mgmsrv->m_log_level_requests.push_back(req);
}

void Ndb_mgmd_event_service::check_listeners() {
  int i, n = 0;
  DBUG_ENTER("Ndb_mgmd_event_service::check_listeners");
  m_clients.lock();
  for (i = m_clients.size() - 1; i >= 0; i--) {
    if (m_clients[i].m_socket_ptr == nullptr) continue;

    if (!(m_clients[i].m_socket_ptr->is_valid())) continue;

    SocketOutputStream out(*m_clients[i].m_socket_ptr);

    if (out.println("<PING>") < 0) {
      m_clients[i].m_socket_ptr->close();
      delete m_clients[i].m_socket_ptr;
      m_clients.erase(i, false);
      n = 1;
    }
  }
  if (n) {
    LogLevel tmp;
    tmp.clear();
    for (i = m_clients.size() - 1; i >= 0; i--)
      tmp.set_max(m_clients[i].m_logLevel);
    update_log_level(tmp);
  }
  m_clients.unlock();
  DBUG_VOID_RETURN;
}

void Ndb_mgmd_event_service::add_listener(Event_listener &client,
                                          NdbSocket &&socket) {
  DBUG_ENTER("Ndb_mgmd_event_service::add_listener");

  check_listeners();

  client.m_socket_ptr = new NdbSocket(std::move(socket));

  m_clients.push_back(client);
  update_max_log_level(client.m_logLevel);

  DBUG_VOID_RETURN;
}

void Ndb_mgmd_event_service::stop_sessions() {
  m_clients.lock();
  for (int i = m_clients.size() - 1; i >= 0; i--) {
    if (m_clients[i].m_socket_ptr && m_clients[i].m_socket_ptr->is_valid()) {
      m_clients[i].m_socket_ptr->close();
      m_clients.erase(i, false);
    }
  }
  m_clients.unlock();
}

void MgmApiSession::setParameter(Parser_t::Context &, Properties const &args) {
  Uint32 node, param;
  BaseString value;
  args.get("node", &node);
  args.get("parameter", &param);
  args.get("value", value);

  BaseString result;
  int ret = m_mgmsrv.setDbParameter(node, param, value.c_str(), result);

  m_output->println("set parameter reply");
  m_output->println("message: %s", result.c_str());
  m_output->println("result: %d", ret);
  m_output->println("%s", "");
}

void MgmApiSession::setConnectionParameter(Parser_t::Context &ctx,
                                           Properties const &args) {
  Uint32 node1, node2, param, value;
  args.get("node1", &node1);
  args.get("node2", &node2);
  args.get("param", &param);
  args.get("value", &value);

  BaseString result;
  int ret =
      m_mgmsrv.setConnectionDbParameter(node1, node2, param, value, result);

  m_output->println("set connection parameter reply");
  m_output->println("message: %s", result.c_str());
  m_output->println("result: %s", (ret > 0) ? "Ok" : "Failed");
  m_output->println("%s", "");
}

void MgmApiSession::getConnectionParameter(Parser_t::Context &ctx,
                                           Properties const &args) {
  Uint32 node1, node2, param;
  int value = 0;

  args.get("node1", &node1);
  args.get("node2", &node2);
  args.get("param", &param);

  BaseString result;
  int ret =
      m_mgmsrv.getConnectionDbParameter(node1, node2, param, &value, result);

  m_output->println("get connection parameter reply");
  m_output->println("value: %d", value);
  m_output->println("result: %s", (ret > 0) ? "Ok" : result.c_str());
  m_output->println("%s", "");
}

void MgmApiSession::listen_event(Parser<MgmApiSession>::Context &ctx,
                                 Properties const &args) {
  Uint32 parsable = 0;
  BaseString node, param, value;
  args.get("node", node);
  args.get("filter", param);
  args.get("parsable", &parsable);

  int result = 0;
  BaseString msg;

  Ndb_mgmd_event_service::Event_listener le;
  le.m_parsable = parsable;

  Vector<BaseString> list;
  param.trim();
  param.split(list, " ,");
  for (unsigned i = 0; i < list.size(); i++) {
    Vector<BaseString> spec;
    list[i].trim();
    list[i].split(spec, "=:");
    if (spec.size() != 2) {
      msg.appfmt("Invalid filter specification: >%s< >%s< %d", param.c_str(),
                 list[i].c_str(), spec.size());
      result = -1;
      goto done;
    }

    spec[0].trim().ndb_toupper();
    int category = ndb_mgm_match_event_category(spec[0].c_str());
    if (category == NDB_MGM_ILLEGAL_EVENT_CATEGORY) {
      category = atoi(spec[0].c_str());
      if (category < NDB_MGM_MIN_EVENT_CATEGORY ||
          category > NDB_MGM_MAX_EVENT_CATEGORY) {
        msg.appfmt("Unknown category: >%s<", spec[0].c_str());
        result = -1;
        goto done;
      }
    }

    int level = atoi(spec[1].c_str());
    if (level < 0 || level > NDB_MGM_MAX_LOGLEVEL) {
      msg.appfmt("Invalid level: >%s<", spec[1].c_str());
      result = -1;
      goto done;
    }
    category -= CFG_MIN_LOGLEVEL;
    le.m_logLevel.setLogLevel((LogLevel::EventCategory)category, level);
  }

  if (list.size() == 0) {
    msg.appfmt("Empty filter specification");
    result = -1;
    goto done;
  }

done:
  m_output->println("listen event");
  m_output->println("result: %d", result);
  if (result != 0) m_output->println("msg: %s", msg.c_str());
  m_output->println("%s", "");

  /*
    Flush output from command before adding the new event listener.
    This makes sure that the client receives the reply before the
    loglevel thread starts to check the connection by sending <PING>'s.
    The client is expecting <PING>'s but not until after the reply has been
    received.
  */
  NdbMutex_Unlock(m_mutex);
  m_output->flush();
  NdbMutex_Lock(m_mutex);

  if (result == 0) {
    m_mgmsrv.m_event_listner.add_listener(le, std::move(m_secure_socket));
    m_stop = true;
    assert(!m_secure_socket.is_valid());  // it has been transfered to listener
  }
}

void MgmApiSession::purge_stale_sessions(Parser_t::Context &ctx,
                                         const class Properties &args) {
  m_mgmsrv.get_socket_server()->checkSessions();

  m_output->println("purge stale sessions reply");
  m_output->println("result: Ok");
  m_output->println("%s", "");
}

void MgmApiSession::check_connection(Parser_t::Context &ctx,
                                     const class Properties &args) {
  SLEEP_ERROR_INSERTED(1);
  m_output->println("check connection reply");
  SLEEP_ERROR_INSERTED(2);
  m_output->println("result: Ok");
  SLEEP_ERROR_INSERTED(3);
  m_output->println("%s", "");
}

void MgmApiSession::transporter_connect(Parser_t::Context &ctx,
                                        Properties const &args) {
  bool log_failure = false;
  BaseString errormsg;
  if (!m_mgmsrv.transporter_connect(std::move(m_secure_socket), errormsg,
                                    log_failure)) {
    // Connection not allowed or failed
    if (log_failure) {
      g_eventLogger->warning(
          "Failed to convert connection "
          "from '%s' to transporter: %s",
          name(), errormsg.c_str());
    }
  }

  m_stop = true;  // Stop the session
}

void MgmApiSession::get_mgmd_nodeid(Parser_t::Context &ctx,
                                    Properties const &args) {
  m_output->println("get mgmd nodeid reply");
  m_output->println("nodeid:%u", m_mgmsrv.getOwnNodeId());
  SLEEP_ERROR_INSERTED(1);

  m_output->println("%s", "");
}

void MgmApiSession::report_event(Parser_t::Context &ctx,
                                 Properties const &args) {
  Uint32 length;
  const char *data_string;
  Uint32 data[MAX_EVENT_LENGTH];

  args.get("length", &length);
  assert(length < MAX_EVENT_LENGTH);
  args.get("data", &data_string);

  BaseString tmp(data_string);
  Vector<BaseString> item;
  tmp.split(item, " ");
  if (length > MAX_EVENT_LENGTH)
    // Data is going to be truncated
    length = MAX_EVENT_LENGTH;
  for (int i = 0; (Uint32)i < length; i++) {
    sscanf(item[i].c_str(), "%u", data + i);
  }

  m_mgmsrv.eventReport(data, length, data);
  m_output->println("report event reply");
  m_output->println("result: ok");
  m_output->println("%s", "");
}

void MgmApiSession::create_nodegroup(Parser_t::Context &ctx,
                                     Properties const &args) {
  int res = 0;
  BaseString nodestr;
  BaseString retval;
  int ng = -1;
  Vector<int> nodes;
  BaseString result("Ok");

  args.get("nodes", nodestr);
  Vector<BaseString> list;
  nodestr.split(list, " ");
  for (Uint32 i = 0; i < list.size(); i++) {
    int res;
    int node;
    if ((res = sscanf(list[i].c_str(), "%u", &node)) != 1) {
      nodes.clear();
      result = "FAIL: Invalid format for nodes";
      break;
    }
    nodes.push_back(node);
  }

  res = m_mgmsrv.createNodegroup(nodes.getBase(), nodes.size(), &ng);

  m_output->println("create nodegroup reply");
  m_output->println("ng: %d", ng);
  if (res) {
    m_output->println("error_code: %d", res);
    m_output->println("result: %d-%s", res, get_error_text(res));
  } else {
    m_output->println("result: Ok");
  }
  m_output->println("%s", "");
}

void MgmApiSession::drop_nodegroup(Parser_t::Context &ctx,
                                   Properties const &args) {
  BaseString result("Ok");

  unsigned ng;
  args.get("ng", &ng);

  int res;
  if ((res = m_mgmsrv.dropNodegroup(ng)) != 0) {
    result.assfmt("error: %d", res);
  }

  // end:
  m_output->println("drop nodegroup reply");
  m_output->println("result: %s", result.c_str());
  m_output->println("%s", "");
}

void MgmApiSession::show_cert(SocketServer::Session *_s, void *data) {
  MgmApiSession *s = (MgmApiSession *)_s;
  MgmApiSession *lister = (MgmApiSession *)data;

  if (s != lister) NdbMutex_Lock(s->m_mutex);

  Uint64 id = s->m_session_id;
  if (s->m_cert) {
    char addr_buf[NDB_ADDR_STRLEN];
    ndb_sockaddr peerAddr;
    ndb_getpeername(s->m_secure_socket.ndb_socket(), &peerAddr);
    Ndb_inet_ntop(&peerAddr, addr_buf, NDB_ADDR_STRLEN);

    TlsKeyManager::cert_record record;
    TlsKeyManager::describe_cert(record, s->m_cert);
    char exptime[32];
    strftime(exptime, sizeof(exptime), "%d-%b-%Y", &record.exp_tm);

    lister->m_output->println("session: %llu", id);
    lister->m_output->println("address: %s", addr_buf);
    lister->m_output->println("serial: %s", record.serial);
    lister->m_output->println("name: %s", record.name);
    lister->m_output->println("expires: %s", exptime);
  }

  if (s != lister) NdbMutex_Unlock(s->m_mutex);
}

void MgmApiSession::list_session(SocketServer::Session *_s, void *data) {
  MgmApiSession *s = (MgmApiSession *)_s;
  MgmApiSession *lister = (MgmApiSession *)data;

  if (s != lister) NdbMutex_Lock(s->m_mutex);

  Uint64 id = s->m_session_id;
  lister->m_output->println("session: %llu", id);
  lister->m_output->println("session.%llu.m_stopSelf: %d", id, s->m_stopSelf);
  lister->m_output->println("session.%llu.m_stop: %d", id, s->m_stop);
  lister->m_output->println("session.%llu.tls: %d", id,
                            s->m_secure_socket.has_tls() ? 1 : 0);

  if (s->m_ctx) {
    int l = (int)strlen(s->m_ctx->m_tokenBuffer);
    char *buf = (char *)malloc(2 * l + 1);

    if (buf == NULL) {
      lister->m_stop = true;
      return;
    }
    char *b = buf;
    for (int i = 0; i < l; i++)
      if (s->m_ctx->m_tokenBuffer[i] == '\n') {
        *b++ = '\\';
        *b++ = 'n';
      } else {
        *b++ = s->m_ctx->m_tokenBuffer[i];
      }
    *b = '\0';

    lister->m_output->println("session.%llu.parser.buffer.len: %u", id, l);
    lister->m_output->println("session.%llu.parser.buffer: %s", id, buf);
    lister->m_output->println("session.%llu.parser.status: %d", id,
                              s->m_ctx->m_status);

    free(buf);
  }

  if (s != lister) NdbMutex_Unlock(s->m_mutex);
}

void MgmApiSession::listSessions(Parser_t::Context &ctx,
                                 Properties const &args) {
  m_mgmsrv.get_socket_server()->foreachSession(list_session, (void *)this);

  m_output->println("%s", "");
}

void MgmApiSession::listCerts(Parser_t::Context &ctx, Properties const &args) {
  m_output->println("list certs reply");
  m_mgmsrv.get_socket_server()->foreachSession(show_cert, (void *)this);
  m_output->println("%s", "");
}

void MgmApiSession::getTlsStats(Parser_t::Context &ctx,
                                Properties const &args) {
  m_output->println("get tls stats reply");
  m_output->println("accepted: %u",
                    m_mgmsrv.m_tls_stats[MgmtSrvr::TlsStats::accepted].load());
  m_output->println("upgraded: %u",
                    m_mgmsrv.m_tls_stats[MgmtSrvr::TlsStats::upgraded].load());
  m_output->println("current: %u",
                    m_mgmsrv.m_tls_stats[MgmtSrvr::TlsStats::current].load());
  m_output->println("tls: %u",
                    m_mgmsrv.m_tls_stats[MgmtSrvr::TlsStats::tls].load());
  m_output->println("authfail: %u",
                    m_mgmsrv.m_tls_stats[MgmtSrvr::TlsStats::authfail].load());
  m_output->println("%s", "");
}

void MgmApiSession::listTrustedCerts(Parser_t::Context &ctx,
                                     Properties const &args) {
  TlsKeyManager::CA_Table trustTable(*m_mgmsrv.tlsKeyManager());

  m_output->println("get tls trust reply");

  for (cert_table_entry &cert : trustTable) {
    char expiretime[128];
    CertLifetime lifetime(cert.cert);
    lifetime.print_expire_time(expiretime, sizeof(expiretime));

    m_output->println("certificate: %d", trustTable.id() + 1);
    m_output->println("name: %s", cert.name);
    m_output->println("expires: %s", expiretime);
    m_output->println("serial: %s", cert.serial);
    m_output->println("flags: %d", cert.flags);
    m_output->println("use_count: %d", cert.use_count);
    m_output->println("last_use: %ld", cert.last_use);
  }

  m_output->println("%s", "");
}

void MgmApiSession::getSessionId(Parser_t::Context &ctx,
                                 Properties const &args) {
  m_output->println("get session id reply");
  m_output->println("id: %llu", m_session_id);
  m_output->println("%s", "");
}

struct get_session_param {
  MgmApiSession *l;
  Uint64 id;
  int found;
};

void MgmApiSession::get_session(SocketServer::Session *_s, void *data) {
  struct get_session_param *p = (struct get_session_param *)data;
  MgmApiSession *s = (MgmApiSession *)_s;

  if (s != p->l) NdbMutex_Lock(s->m_mutex);

  if (p->id != s->m_session_id) {
    if (s != p->l) NdbMutex_Unlock(s->m_mutex);
    return;
  }

  p->found = true;
  p->l->m_output->println("id: %llu", s->m_session_id);
  p->l->m_output->println("m_stopSelf: %d", s->m_stopSelf);
  p->l->m_output->println("m_stop: %d", s->m_stop);
  p->l->m_output->println("tls: %d", s->m_secure_socket.has_tls() ? 1 : 0);
  if (s->m_ctx) {
    int l = (int)strlen(s->m_ctx->m_tokenBuffer);
    p->l->m_output->println("parser_buffer_len: %u", l);
    p->l->m_output->println("parser_status: %d", s->m_ctx->m_status);
  }

  if (s != p->l) NdbMutex_Unlock(s->m_mutex);
}

void MgmApiSession::getSession(Parser_t::Context &ctx, Properties const &args) {
  Uint64 id;
  struct get_session_param p;

  args.get("id", &id);

  p.l = this;
  p.id = id;
  p.found = false;

  m_output->println("get session reply");
  m_mgmsrv.get_socket_server()->foreachSession(get_session, (void *)&p);

  if (p.found == false) m_output->println("id: 0");

  m_output->println("%s", "");
}

static bool clear_dynamic_ports_from_config(Config *config) {
  ConfigIter iter(config, CFG_SECTION_CONNECTION);

  for (; iter.valid(); iter.next()) {
    Uint32 n1, n2;
    if (iter.get(CFG_CONNECTION_NODE_1, &n1) != 0 &&
        iter.get(CFG_CONNECTION_NODE_2, &n2) != 0)
      return false;

    Uint32 port_value;
    if (iter.get(CFG_CONNECTION_SERVER_PORT, &port_value) != 0) return false;

    int port = (int)port_value;
    if (port < 0) {
      // Found a dynamic port with value in config, clear it by updating
      // the already existing value
      Uint32 zero_port = 0;
      ConfigValues::Iterator i2(config->m_configuration->m_config_values,
                                iter.m_config);
      if (!i2.set(CFG_CONNECTION_SERVER_PORT, zero_port)) return false;
    }
  }
  return true;
}

/**
 * Upper bound for a packed+base64 configuration accepted by 'set config'.
 * The historic 1 MiB cap is too small for configurations with high node
 * ids: a minimal config with ~8000 API slots measures ~824 KB (v2 packed,
 * base64) and realistic configs (hostnames, per-node parameters, more
 * data nodes) exceed 1 MiB. Keep a hard bound to avoid unbounded
 * allocation from a misbehaving client. The value is defined in
 * mgmapi_internal.h so that testMgm checks against the same bound.
 */
static constexpr Uint32 MAX_CONFIG_BASE64_LEN = NDB_MGM_MAX_CONFIG_BASE64_LEN;

void MgmApiSession::setConfig_v1(Parser_t::Context &ctx,
                                 Properties const &args) {
  setConfig(ctx, args, false);
}

void MgmApiSession::setConfig_v2(Parser_t::Context &ctx,
                                 Properties const &args) {
  setConfig(ctx, args, true);
}
void MgmApiSession::setConfig(Parser_t::Context &ctx, Properties const &args,
                              bool v2) {
  BaseString result("Ok");
  Uint32 len64 = 0;

  {
    const char *buf;
    args.get("Content-Type", &buf);
    if (strcmp(buf, "ndbconfig/octet-stream")) {
      result.assfmt("Unhandled content type '%s'", buf);
      goto done;
    }

    args.get("Content-Transfer-Encoding", &buf);
    if (strcmp(buf, "base64")) {
      result.assfmt("Unhandled content encoding '%s'", buf);
      goto done;
    }
  }

  args.get("Content-Length", &len64);
  if (len64 == 0 || len64 > MAX_CONFIG_BASE64_LEN) {
    result.assfmt("Illegal config length size %u", len64);
    goto done;
  }
  len64 += 1;  // Trailing \n

  {
    char *buf64 = new char[len64];
    int r = 0;
    size_t start = 0;
    do {
      errno = 0;
      if ((r = m_secure_socket.read(SOCKET_TIMEOUT, &buf64[start],
                                    (int)(len64 - start))) < 1) {
        delete[] buf64;
        result.assfmt("read_socket failed, errno: %d", errno);
        goto done;
      }
      start += r;
    } while (start < len64);
    if (buf64[len64 - 1] != '\n') {
      delete[] buf64;
      result.assfmt("Failed to read config");
      goto done;
    }
    char *decoded = new char[base64_needed_decoded_length((size_t)len64 - 1)];
    int decoded_len = ndb_base64_decode(buf64, len64 - 1, decoded, NULL);
    delete[] buf64;
    if (decoded_len == -1) {
      result.assfmt("Failed to decode config");
      delete[] decoded;
      goto done;
    }

    ConfigValuesFactory cvf;
    bool ret = v2 ? cvf.unpack_v2((const Uint32 *)decoded, decoded_len)
                  : cvf.unpack_v1((const Uint32 *)decoded, decoded_len);
    if (!ret) {
      delete[] decoded;
      result.assfmt("Failed to unpack config, error: %u",cvf.get_error_code());
      goto done;
    }
    delete[] decoded;

    Config new_config(cvf.getConfigValues());

    // Remove any dynamic ports from the new config
    if (!clear_dynamic_ports_from_config(&new_config)) {
      result.assfmt(
          "INTERNAL ERROR: Failed to clear dynamic "
          "ports from config");
      goto done;
    }

    (void)m_mgmsrv.change_config(new_config, result);
  }

done:

  m_output->println("set config reply");
  m_output->println("result: %s", result.c_str());
  m_output->println("%s", "");
}

void MgmApiSession::showConfig(Parser_t::Context &ctx, Properties const &args) {
  const char *section = NULL;
  const char *name = NULL;
  Uint32 nodeid = 0;

  args.get("Section", &section);
  args.get("NodeId", &nodeid);
  args.get("Name", &name);

  NdbOut socket_out(*m_output, false /* turn off autoflush */);
  m_output->println("show config reply");
  m_mgmsrv.print_config(section, nodeid, name, socket_out);
  m_output->println("%s", "");
}

void MgmApiSession::reloadConfig(Parser_t::Context &,
                                 const class Properties &args) {
  const char *config_filename = NULL;
  Uint32 mycnf = 0;

  args.get("config_filename", &config_filename);
  args.get("mycnf", &mycnf);

  g_eventLogger->debug("config_filename: %s, mycnf: %s",
                       str_null(config_filename), yes_no(mycnf));

  m_output->println("reload config reply");

  BaseString msg;
  if (!m_mgmsrv.reload_config(config_filename, (mycnf != 0), msg))
    m_output->println("result: %s", msg.c_str());
  else
    m_output->println("result: Ok");

  m_output->println("%s", "");
}

void MgmApiSession::show_variables(Parser_t::Context &,
                                   const class Properties &args) {
  m_output->println("show variables reply");
  NdbOut socket_out(*m_output, false /* turn off autoflush */);
  m_mgmsrv.show_variables(socket_out);
  m_output->println("%s", "");
}

static bool valid_nodes(const NdbNodeBitmask &nodes, unsigned max_nodeid) {
  unsigned nodeid = 0;
  while ((nodeid = nodes.find(nodeid)) != NdbNodeBitmask::NotFound) {
    if (nodeid == 0 || nodeid > max_nodeid) return false;
    nodeid++;
  }
  return true;
}

#include <signaldata/DumpStateOrd.hpp>
#include "../common/util/parse_mask.hpp"

static const struct dump_request {
  Ndb_logevent_type type;
  DumpStateOrd::DumpStateType dump_type;
  // Number of reports to wait for from each node
  Uint32 reports_per_node;
} dump_requests[] = {{NDB_LE_BackupStatus, DumpStateOrd::BackupStatus, 1},

                     {NDB_LE_MemoryUsage, DumpStateOrd::DumpPageMemory, 2},

                     {NDB_LE_SavedEvent, DumpStateOrd::DumpEventLog, 0},

                     {NDB_LE_ILLEGAL_TYPE, (DumpStateOrd::DumpStateType)0, 0}};

void MgmApiSession::dump_events(Parser_t::Context &,
                                const class Properties &args) {
  m_output->println("dump events reply");

  // Check "type" argument
  Uint32 type;
  args.get("type", &type);

  const dump_request *request = dump_requests;

  for (; request->type != NDB_LE_ILLEGAL_TYPE; request++) {
    if (request->type == (Ndb_logevent_type)type) break;
  }

  if (request->type == NDB_LE_ILLEGAL_TYPE) {
    m_output->println("result: ndb_logevent_type %u not supported", type);
    m_output->println("%s", "");
    return;
  }

  // Check "nodes" argument
  NdbNodeBitmask nodes;
  const char *nodes_str = NULL;
  args.get("nodes", &nodes_str);
  if (nodes_str) {
    int res = parse_mask(nodes_str, nodes);
    if (res < 0 || !valid_nodes(nodes, ABS_MAX_NDB_NODES - 1)) {
      m_output->println("result: invalid nodes: '%s'", nodes_str);
      m_output->println("%s", "");
      return;
    }
  }

  // Request the events
  Vector<SimpleSignal> events;
  if (!m_mgmsrv.request_events(nodes, request->reports_per_node,
                               request->dump_type, request->type, events)) {
    m_output->println("result: failed to dump events");
    m_output->println("%s", "");
    return;
  }

  // Return result
  m_output->println("result: Ok");
  m_output->println("events: %u", events.size());
  m_output->println("%s", "");  // Empty line between header and first event
  for (unsigned i = 0; i < events.size(); i++) {
    const EventReport *const event =
        (const EventReport *)events[i].getDataPtrSend();
    const NodeId nodeid = refToNode(events[i].header.theSendersBlockRef);

    // Check correct EVENT_REP type returned
    assert(event->getEventType() == request->type);

    BaseString str;
    char pretty_text[512];
    Uint32 tmpData[256];
    const Uint32 *dataPtr = events[i].getDataPtr();
    Uint32 dataLen = events[i].getLength();
    if (events[i].header.m_noOfSections == 1) {
      if (dataLen + events[i].ptr[0].sz > NDB_ARRAY_SIZE(tmpData)) {
        events[i].ptr[0].sz = NDB_ARRAY_SIZE(tmpData) - dataLen;
      }
      memcpy(tmpData, dataPtr, 4 * dataLen);
      memcpy(tmpData + dataLen, events[i].ptr[0].p, 4 * events[i].ptr[0].sz);
      dataPtr = tmpData;
      dataLen += events[i].ptr[0].sz;
    }
    logevent2str(str, event->getEventType(), dataPtr, dataLen, nodeid, 0,
                 pretty_text, sizeof(pretty_text));

    m_output->println("%s", str.c_str());
  }
}

/*
  Read and discard the "bulk data" until
   - nothing more to read
   - empty line found

  When error detected, the command part is already read, but the bulk data
  is still pending on the socket, it need to be consumed(read and discarded).

  Example:
  set ports
  nodeid: 1 // << Error detected here
  num_ports: 2
  <new_line> // Parser always reads to first new line
  bulk line 1
  bulk line 2
  <new line> // discard_bulk_data() discards until here
*/

static void discard_bulk_data(InputStream *in) {
  char buf[256];
  while (true) {
    if (in->gets(buf, sizeof(buf)) == 0) {
      // Nothing more to read
      break;
    }

    if (buf[0] == 0) {
      // Got eof
      break;
    }

    if (buf[0] == '\n') {
      // Found empty line
      break;
    }
  }
  return;
}

static bool read_dynamic_ports(InputStream *in, Uint32 num_ports,
                               MgmtSrvr::DynPortSpec ports[],
                               Uint32 &ports_read, BaseString &msg) {
  char buf[256];
  Uint32 counter = 0;
  while (counter < num_ports) {
    if (in->gets(buf, sizeof(buf)) == 0) {
      msg.assign("Read of ports failed");
      return false;
    }

    if (buf[0] == 0) {
      msg.assign("Got eof instead of port");
      return false;
    }

    if (buf[0] == '\n') {
      // Found empty line, list of ports ended too early
      msg.assign("Failed to parse line, expected name=value pair");
      return false;
    }

    int node, port;
    if (sscanf(buf, "%d=%d", &node, &port) != 2) {
      msg.assign("Failed to parse line, expected name=value pair");
      discard_bulk_data(in);
      return false;
    }

    ports[counter].port = port;
    ports[counter].node = node;
    counter++;
  }

  // Read ending empty line
  if (in->gets(buf, sizeof(buf)) == 0) {
    msg.assign("Read of ending empty line failed");
    return false;
  }

  if (buf[0] == 0) {
    msg.assign("Got eof instead of ending new line");
    return false;
  }

  if (buf[0] != '\n') {
    msg.assign("Failed to parse line, expected empty line");
    discard_bulk_data(in);
    return false;
  }

  ports_read = counter;
  return true;
}

void MgmApiSession::set_ports(Parser_t::Context &, Properties const &args) {
  m_output->println("set ports reply");

  // Check node argument
  Uint32 node;
  args.get("node", &node);
  if (node == 0 || node >= ABS_MAX_NODES) {
    m_output->println("result: Illegal value for argument node: %u", node);
    m_output->println("%s", "");
    discard_bulk_data(m_input);
    return;
  }

  Uint32 num_ports;
  args.get("num_ports", &num_ports);
  if (num_ports == 0 || num_ports >= ABS_MAX_NODES) {
    m_output->println("result: Illegal value for argument num_ports: %u",
                      num_ports);
    m_output->println("%s", "");
    discard_bulk_data(m_input);
    return;
  }

  // Read the name value pair list of ports to set from bulk data
  MgmtSrvr::DynPortSpec ports[ABS_MAX_NODES];
  {
    Uint32 ports_read;
    BaseString msg;
    if (!read_dynamic_ports(m_input, num_ports, ports, ports_read, msg)) {
      m_output->println("result: %s", msg.c_str());
      m_output->println("%s", "");
      return;
    }

    if (ports_read != num_ports) {
      m_output->println("result: Only read %d ports of expected %d", ports_read,
                        num_ports);
      m_output->println("%s", "");
      return;
    }
  }
  // All bulk data consumed!

  // Set all the received ports
  BaseString msg;
  if (!m_mgmsrv.setDynamicPorts(node, ports, num_ports, msg)) {
    m_output->println("result: %s", msg.c_str());
    m_output->println("%s", "");
    return;
  }

  m_output->println("result: Ok");
  m_output->println("%s", "");
  return;
}

template class MutexVector<int>;
template class Vector<ParserRow<MgmApiSession> const *>;
template class Vector<ndb_socket_t>;
template class Vector<SimpleSignal>;
