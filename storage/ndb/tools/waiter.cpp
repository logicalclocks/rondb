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

#include <ndb_global.h>
#include <ndb_opts.h>
#include <time.h>
#include "util/require.h"

#include <ConfigValues.hpp>
#include <NdbSleep.h>
#include <NdbTick.h>
#include <mgmapi.h>
#include <portlib/ndb_localtime.h>
#include <../src/mgmapi/mgmapi_configuration.hpp>
#include <NdbOut.hpp>
#include "portlib/ssl_applink.h"

#include "util/TlsKeyManager.hpp"

#include <NdbToolsProgramExitCodes.hpp>

#include <kernel/NodeBitmask.hpp>

#include "my_alloc.h"

static int waitClusterStatus(const char *_addr,
                             const ndb_mgm_node_status _status);
static int printNodesStatus(const ndb_mgm_node_status _status);

static int _no_contact = 0;
static int _allow_partial_start = 0;
static int _not_started = 0;
static int _single_user = 0;
static int _timeout = 120;  // Seconds
static const char *_wait_nodes = 0;
static const char *_nowait_nodes = 0;
typedef Bitmask<(ABS_MAX_NODES + 31) / 32> WaiterNodeBitmask;
static WaiterNodeBitmask nowait_nodes_bitmask;
/* Data nodes that are inactive in the config, these are not waited for */
static WaiterNodeBitmask inactive_nodes_bitmask;
static int _verbose = 1;

static TlsKeyManager tlsKeyManager;

static struct my_option my_long_options[] = {
    NdbStdOpt::usage,
    NdbStdOpt::help,
    NdbStdOpt::version,
    NdbStdOpt::ndb_connectstring,
    NdbStdOpt::mgmd_host,
    NdbStdOpt::connectstring,
    NdbStdOpt::connect_retry_delay,
    NdbStdOpt::connect_retries,
    NdbStdOpt::tls_search_path,
    NdbStdOpt::mgm_tls,
    NDB_STD_OPT_DEBUG{"no-contact", 'n', "Wait for cluster no contact",
                      &_no_contact, nullptr, nullptr, GET_BOOL, NO_ARG, 0, 0, 0,
                      nullptr, 0, nullptr},
    {"not-started", NDB_OPT_NOSHORT, "Wait for cluster not started",
     &_not_started, nullptr, nullptr, GET_BOOL, NO_ARG, 0, 0, 0, nullptr, 0,
     nullptr},
    {"single-user", NDB_OPT_NOSHORT,
     "Wait for cluster to enter single user mode", &_single_user, nullptr,
     nullptr, GET_BOOL, NO_ARG, 0, 0, 0, nullptr, 0, nullptr},
    {"timeout", 't', "Timeout to wait in seconds", &_timeout, nullptr, nullptr,
     GET_INT, REQUIRED_ARG, 120, 0, 0, nullptr, 0, nullptr},
    {"wait-nodes", 'w',
     "Node ids to wait on, e.g. '1,2-4' (only wait for active data nodes "
     "among the specified)",
     &_wait_nodes, nullptr, nullptr, GET_STR, REQUIRED_ARG, 0, 0, 0, nullptr,
     0, nullptr},
    {"nowait-nodes", NDB_OPT_NOSHORT,
     "Nodes that will not be waited for, e.g. '2,3,4-7' (wait for all active "
     "data nodes not specified)",
     &_nowait_nodes, nullptr, nullptr, GET_STR, REQUIRED_ARG, 0, 0, 0, nullptr,
     0, nullptr},
    {"allow-partial-start", NDB_OPT_NOSHORT,
     "Wait for cluster started, allow partial start",
     &_allow_partial_start, nullptr, nullptr,
     GET_BOOL, NO_ARG, 0, 0, 0, nullptr, 0, nullptr }, 
    {"verbose", 'v', "Control the amount of printout", &_verbose, nullptr,
     nullptr, GET_INT, REQUIRED_ARG, 1, 0, 2, nullptr, 0, nullptr},
    NdbStdOpt::end_of_options
};

extern "C"
void catch_signal(int signum)
{
}

#include "../src/common/util/parse_mask.hpp"

/**
 * Read the cluster config from the management server and update the set of
 * inactive data nodes from it. Inactive nodes are not waited for.
 *
 * A node can be activated or deactivated while we wait, so this is called
 * again during the wait. Only nodes that changed are reported, the first
 * call thus reports all inactive nodes.
 *
 * Returns false if the config could not be read, the set is then left as it
 * was. *changed, if given, is set to whether the set changed.
 */
static bool
update_inactive_nodes(NdbMgmHandle mgmsrv, bool *changed)
{
  int ret;
  ndb_mgm_configuration * conf = ndb_mgm_get_configuration(mgmsrv, NDB_VERSION);
  if (conf == 0)
  {
    return false;
  }
  WaiterNodeBitmask data_nodes;
  WaiterNodeBitmask inactive_nodes;
  ConfigValues::Iterator iter(conf->m_config_values);
  for (Uint32 i = 0; i < ABS_MAX_NODES; i++)
  {
    if (!iter.openSection(CFG_SECTION_NODE, i))
      continue;
    Uint32 check_type;
    ret = iter.get(CFG_TYPE_OF_SECTION, &check_type);
    if (ret == 0)
    {
      ndbout_c("Failed to get type of section");
      ndb_mgm_destroy_configuration(conf);
      return false;
    }
    if (check_type == NDB_MGM_NODE_TYPE_NDB)
    {
      Uint32 nodeId;
      ret = iter.get(CFG_NODE_ID, &nodeId);
      if (ret == 0)
      {
        ndbout_c("Failed to get node id");
        ndb_mgm_destroy_configuration(conf);
        return false;
      }
      Uint32 is_active = 1;
      ret = iter.get(CFG_NODE_ACTIVE, &is_active);
      if (ret == 0)
      {
        ndbout_c("Failed to node active status");
        ndb_mgm_destroy_configuration(conf);
        return false;
      }
      data_nodes.set(nodeId);
      if (!is_active)
      {
        inactive_nodes.set(nodeId);
      }
    }
    iter.closeSection();
  }
  ndb_mgm_destroy_configuration(conf);

  bool any_change = false;
  for (Uint32 nodeId = 1; nodeId < ABS_MAX_NODES; nodeId++)
  {
    const bool is_inactive = inactive_nodes.get(nodeId);
    if (is_inactive == inactive_nodes_bitmask.get(nodeId))
      continue;
    any_change = true;
    if (_verbose > 0)
    {
      if (is_inactive)
        ndbout_c("Node %u: INACTIVE", nodeId);
      else if (data_nodes.get(nodeId))
        ndbout_c("Node %u: ACTIVE", nodeId);
    }
  }
  inactive_nodes_bitmask.assign(inactive_nodes);
  if (changed != nullptr)
    *changed = any_change;
  return true;
}

int main(int argc, char** argv){
  NDB_INIT(argv[0]);
  const char *groups[] = {"mysql_cluster", "ndb_waiter", nullptr};
  Ndb_opts opts(argc, argv, my_long_options, groups);

#ifndef NDEBUG
  opt_debug = "d:t:O,/tmp/ndb_waiter.trace";
#endif

#ifndef _WIN32
  // Catching signal to allow testing of EINTR safeness
  // with "while killall -USR1 ndbwaiter; do true; done"
  signal(SIGUSR1, catch_signal);
#endif

  if (opts.handle_options()) return NdbToolsProgramExitCode::WRONG_ARGS;

  const char *connect_string = argv[0];
  if (connect_string == 0) connect_string = opt_ndb_connectstring;

  enum ndb_mgm_node_status wait_status;
  if (_no_contact) {
    wait_status = NDB_MGM_NODE_STATUS_NO_CONTACT;
  } else if (_not_started) {
    wait_status = NDB_MGM_NODE_STATUS_NOT_STARTED;
  } else if (_single_user) {
    wait_status = NDB_MGM_NODE_STATUS_SINGLEUSER;
  } else {
    wait_status = NDB_MGM_NODE_STATUS_STARTED;
  }

  if (_nowait_nodes) {
    int res = parse_mask(_nowait_nodes, nowait_nodes_bitmask);
    if (res == -2 || (res > 0 && nowait_nodes_bitmask.get(0))) {
      ndbout_c("Invalid nodeid specified in nowait-nodes: %s", _nowait_nodes);
      return NdbToolsProgramExitCode::WRONG_ARGS;
    } else if (res < 0) {
      ndbout_c("Unable to parse nowait-nodes argument: %s", _nowait_nodes);
      return NdbToolsProgramExitCode::WRONG_ARGS;
    }
  }

  if (_wait_nodes) {
    if (_nowait_nodes) {
      ndbout_c("Can not set both wait-nodes and nowait-nodes.");
      return NdbToolsProgramExitCode::WRONG_ARGS;
    }

    int res = parse_mask(_wait_nodes, nowait_nodes_bitmask);
    if (res == -2 || (res > 0 && nowait_nodes_bitmask.get(0))) {
      ndbout_c("Invalid nodeid specified in wait-nodes: %s", _wait_nodes);
      return NdbToolsProgramExitCode::WRONG_ARGS;
    } else if (res < 0) {
      ndbout_c("Unable to parse wait-nodes argument: %s", _wait_nodes);
      return NdbToolsProgramExitCode::WRONG_ARGS;
    }
    // Don't wait for any other nodes than the ones we have set explicitly
    nowait_nodes_bitmask.bitNOT();
  }

  tlsKeyManager.init_mgm_client(opt_tls_search_path);

  int retval = waitClusterStatus(connect_string, wait_status);
  if (retval == -3) {
    return 3;  // Connect to mgmd failed
  }
  if (retval == 0 && _verbose == 1) {
    /*
     * Only print and check final node status for verbose=1.
     * If verbose=0 nothing should be printed.
     * If verbose>1 node status will be printed each time status is checked,
     * no need to print it once again at end.
     * A failed wait must not have its status overwritten here: with an
     * empty node list printNodesStatus() reports success.
     */
    retval = printNodesStatus(wait_status);
  }
  if (retval != 0) {
    if (_verbose > 0)
      ndberr << "Failed waiting for cluster to enter state "
             << ndb_mgm_get_node_status_string(wait_status) << endl;
    return NdbToolsProgramExitCode::FAILED;
  }

  return NdbToolsProgramExitCode::OK;
}

#define MGMERR(h)                                            \
  if (_verbose > 1)                                          \
    ndbout << "latest_error=" << ndb_mgm_get_latest_error(h) \
           << ", line=" << ndb_mgm_get_latest_error_line(h) << endl;

NdbMgmHandle handle = nullptr;

Vector<ndb_mgm_node_state> ndbNodes;

/* Pause before the next poll when a status request failed after a reconnect */
static const int RECONNECT_PAUSE_MILLIS = 1000;

int getStatus() {
  struct ndb_mgm_cluster_state *status;

  ndbNodes.clear();

  status = ndb_mgm_get_status(handle);
  if (status == nullptr) {
    MGMERR(handle);
    if (ndb_mgm_get_latest_error(handle) == NDB_MGM_SERVER_NOT_READY) {
      /* Mgmd refuses commands until arbitrator selection has settled,
       * but keeps the session open; retry on the same connection. */
      return -2;
    }
    ndb_mgm_disconnect(handle);
    if (ndb_mgm_connect_tls(handle, opt_connect_retries - 1,
                            opt_connect_retry_delay, _verbose > 1,
                            opt_mgm_tls)) {
      MGMERR(handle);
      if (_verbose > 1) ndberr << "Reconnect failed" << endl;
      return -3;
    }
    if (_verbose > 1) ndbout << "Connect succeeded" << endl;
    status = ndb_mgm_get_status(handle);
    if (status == nullptr) {
      MGMERR(handle);
      /**
       * The management server we reconnected to is not ready (it waits for
       * arbitrator selection), or it is on its way down: a server that is
       * shutting down can still accept a connection and then drop it. That
       * is no reason to give up. Poll again. The wait is still bounded by
       * the timeout.
       *
       * A server that is not ready keeps the session open and the next poll
       * uses it. After any other error the next poll makes a new connection.
       * Pause before that: the polls are 100 ms apart, and each of them
       * would connect again to a server that just failed.
       */
      if (ndb_mgm_get_latest_error(handle) != NDB_MGM_SERVER_NOT_READY) {
        NdbSleep_MilliSleep(RECONNECT_PAUSE_MILLIS);
      }
      return -2;
    }
  }

  int count = status->no_of_nodes;
  for (int i = 0; i < count; i++) {
    struct ndb_mgm_node_state *node;
    node = &status->node_states[i];
    switch (node->node_type) {
      case NDB_MGM_NODE_TYPE_NDB:
        if (!nowait_nodes_bitmask.get(node->node_id) &&
            !inactive_nodes_bitmask.get(node->node_id))
          ndbNodes.push_back(*node);
        break;
      case NDB_MGM_NODE_TYPE_MGM:
        /* Don't care about MGM nodes */
        break;
      case NDB_MGM_NODE_TYPE_API:
        /* Don't care about API nodes */
        break;
      default:
        if (node->node_status == NDB_MGM_NODE_STATUS_UNKNOWN ||
            node->node_status == NDB_MGM_NODE_STATUS_NO_CONTACT) {
          ndbNodes.clear();
          free(status);
          return -3;
        }
        abort();
        break;
    }
  }
  free(status);
  return 0;
}

static char *getTimeAsString(char *pStr, size_t len) {
  // Get current time
  time_t now;
  time(&now);

  // Convert to local timezone
  tm tm_buf;
  ndb_localtime_r(&now, &tm_buf);

  // Print to string buffer
  BaseString::snprintf(pStr, len, "%02d:%02d:%02d", tm_buf.tm_hour,
                       tm_buf.tm_min, tm_buf.tm_sec);
  return pStr;
}

int printNodesStatus(const ndb_mgm_node_status _status) {
  int mismatches = 0;
  for (unsigned n = 0; n < ndbNodes.size(); n++) {
    ndb_mgm_node_state *ndbNode = &ndbNodes[n];

    require(ndbNode != nullptr);

    ndbout << "Node " << ndbNode->node_id << ": "
           << ndb_mgm_get_node_status_string(ndbNode->node_status);
    if (ndbNode->node_status != _status) {
      mismatches++;
      ndbout << " (waited for " << ndb_mgm_get_node_status_string(_status)
             << ")";
    }
    ndbout << endl;
  }
  return (mismatches == 0) ? 0 : -1;
}

int waitClusterStatus(const char *_addr, const ndb_mgm_node_status _status) {
  int _startphase = -1;

#ifndef _WIN32
  /* Ignore SIGPIPE */
  signal(SIGPIPE, SIG_IGN);
#endif

  handle = ndb_mgm_create_handle();
  if (handle == nullptr) {
    ndberr << "Could not create ndb_mgm handle" << endl;
    return -3;
  }
  /**
   * The management API prints its own error messages to stdout by default.
   * Send them to stderr, so that stdout has the node states only. The
   * config is read again and again during the wait, a management server
   * that refuses it would otherwise print into the node states each time.
   */
  ndb_mgm_set_error_stream(handle, stderr);

  if (ndb_mgm_set_connectstring(handle, _addr)) {
    MGMERR(handle);
    if (_addr != nullptr) {
      ndberr << "Connectstring " << _addr << " is invalid" << endl;
    } else {
      ndberr << "Connectstring is invalid" << endl;
    }
    return -3;
  }
  ndb_mgm_set_ssl_ctx(handle, tlsKeyManager.ctx());

  const char *tls_mode;
  if (opt_mgm_tls == 1)
    tls_mode = " (using TLS)";
  else if (tlsKeyManager.ctx())
    tls_mode = " (trying TLS)";
  else
    tls_mode = " (using cleartext)";

  char buf[1024];
  if (_verbose > 1)
    ndbout << "Connecting to management server at "
           << ndb_mgm_get_connectstring(handle, buf, sizeof(buf)) << tls_mode
           << endl;
  if (ndb_mgm_connect_tls(handle, opt_connect_retries - 1,
                          opt_connect_retry_delay, _verbose > 1, opt_mgm_tls)) {
    MGMERR(handle);
    ndberr << "Connection to "
           << ndb_mgm_get_connectstring(handle, buf, sizeof(buf)) << " failed"
           << endl;
    return -3;
  }

  if (!update_inactive_nodes(handle, nullptr))
  {
    ndbout_c("Could not get configuration from MGM Server, exiting");
    MGMERR(handle);
    exit(-1);
  }
  int attempts = 0;
  int resetAttempts = 0;
  const int MAX_RESET_ATTEMPTS = 10;
  /**
   * Time between two reads of the config. The config read is the full
   * config, with all its connections, so it is not read at each poll.
   */
  const Uint64 CONFIG_REFRESH_MILLIS = 5000;
  bool allInState = false;

  NDB_TICKS start = NdbTick_getCurrentTicks();
  NDB_TICKS now = start;
  /* When the set of inactive nodes was last read, or an attempt was made */
  NDB_TICKS config_read = start;

  while (allInState == false) {
    if (_timeout > 0 &&
        NdbTick_Elapsed(start, now).seconds() > (Uint64)_timeout) {
      /**
       * Timeout has expired waiting for the nodes to enter
       * the state we want
       */
      bool waitMore = false;
      /**
       * Make special check if we are waiting for
       * cluster to become started.  Requires actual node status;
       * an empty ndbNodes (status not yet obtainable) must not
       * extend the wait.
       */
      if (_status == NDB_MGM_NODE_STATUS_STARTED && ndbNodes.size() > 0) {
        waitMore = true;
        /**
         * First check if any node is not starting
         * then it's no idea to wait anymore
         */
        for (unsigned n = 0; n < ndbNodes.size(); n++) {
          if (ndbNodes[n].node_status != NDB_MGM_NODE_STATUS_STARTED &&
              ndbNodes[n].node_status != NDB_MGM_NODE_STATUS_STARTING) {
            waitMore = false;
            break;
          }
        }
      }

      if (!waitMore || resetAttempts > MAX_RESET_ATTEMPTS) {
        if (_verbose > 1)
          ndberr << "waitNodeState(" << ndb_mgm_get_node_status_string(_status)
                 << ", " << _startphase << ")"
                 << " timeout after " << attempts << " attempts" << endl;
        return -1;
      }

      if (_verbose > 1)
        ndberr << "waitNodeState(" << ndb_mgm_get_node_status_string(_status)
               << ", " << _startphase << ")"
               << " resetting timeout " << resetAttempts << endl;

      start = now;

      resetAttempts++;
    }

    if (attempts > 0) NdbSleep_MilliSleep(100);

    /**
     * A node can be activated or deactivated while we wait, so read the set
     * of inactive nodes again every 5 seconds. If that fails we go on
     * with the set we have and try again later. If it failed because the
     * connection to the management server was lost, getStatus() below
     * reconnects.
     */
    bool config_is_fresh = (attempts == 0);
    if (NdbTick_Elapsed(config_read, now).milliSec() >=
        CONFIG_REFRESH_MILLIS) {
      config_is_fresh = update_inactive_nodes(handle, nullptr);
      if (!config_is_fresh) {
        MGMERR(handle);
      }
      config_read = NdbTick_getCurrentTicks();
    }
    int retval = getStatus();
    if (retval == -3) {
      ndberr << "Connection to "
             << ndb_mgm_get_connectstring(handle, buf, sizeof(buf)) << " failed"
             << endl;
      return -3;
    }
    if (retval == -2) {
      /* Not ready yet (waiting for arbitrator selection); ndbNodes is
       * empty so we fall through and poll again until ready or timeout. */
      if (_verbose > 1)
        ndbout << "Management server not ready, retrying" << endl;
    } else if (retval != 0) {
      return retval;
    }

    /* Assume all nodes are in state(if there is any) */
    allInState = (ndbNodes.size() > 0);

    /* Loop through all nodes and check their state */
    bool any_started = false;
    for (unsigned n = 0; n < ndbNodes.size(); n++) {
      ndb_mgm_node_state *ndbNode = &ndbNodes[n];

      require(ndbNode != nullptr);

      if (_verbose > 1)
        ndbout << "Node " << ndbNode->node_id << ": "
               << ndb_mgm_get_node_status_string(ndbNode->node_status) << endl;

      if (ndbNode->node_status !=  _status)
	  allInState = false;
      if (ndbNode->node_status == NDB_MGM_NODE_STATUS_STARTED)
      {
        any_started = true;
      }
    }

    if (_status == NDB_MGM_NODE_STATUS_STARTED &&
        any_started &&
        _allow_partial_start)
    {
      allInState = true;
    }
    if (allInState && !config_is_fresh) {
      /**
       * The nodes we wait for are all in the wanted state, but the set of
       * inactive nodes can be up to 5 seconds old. Read it again and end the
       * wait only if it is unchanged, otherwise check the nodes again.
       */
      bool changed = false;
      const bool config_ok = update_inactive_nodes(handle, &changed);
      if (!config_ok) {
        MGMERR(handle);
      }
      config_read = NdbTick_getCurrentTicks();
      if (!config_ok || changed) allInState = false;
    }
    if (_verbose > 1 && !allInState) {
      char timestamp[9];
      ndbout << "[" << getTimeAsString(timestamp, sizeof(timestamp)) << "] "
             << "Waiting for cluster enter state "
             << ndb_mgm_get_node_status_string(_status) << endl;
    }

    attempts++;

    now = NdbTick_getCurrentTicks();
  }
  if (!allInState) return -1;
  return 0;
}

template class Vector<ndb_mgm_node_state>;
