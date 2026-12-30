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

#ifndef MgmtSrvr_H
#define MgmtSrvr_H

#include <atomic>

#include "Config.hpp"
#include "ConfigSubscriber.hpp"

#include <mgmapi.h>
#include <ndb_version.h>
#include <EventLogger.hpp>
#include <NodeBitmask.hpp>
#include <Vector.hpp>
#include "portlib/ndb_sockaddr.h"

#include <SignalSender.hpp>

#define MGM_ERROR_MAX_INJECT_SESSION_ONLY 10000

class Ndb_mgmd_event_service : public EventLoggerBase {
  friend class MgmtSrvr;

 public:
  struct Event_listener : public EventLoggerBase {
    Event_listener() {}
    NdbSocket *m_socket_ptr{nullptr};
    Uint32 m_parsable;
  };

 private:
  class MgmtSrvr *m_mgmsrv;
  MutexVector<Event_listener> m_clients;

 public:
  Ndb_mgmd_event_service(class MgmtSrvr *m) : m_clients(5) { m_mgmsrv = m; }

  ~Ndb_mgmd_event_service() { stop_sessions(); }

  void add_listener(Event_listener &, NdbSocket &&);
  void check_listeners();
  void update_max_log_level(const LogLevel &);
  void update_log_level(const LogLevel &);

  void log(int eventType, const Uint32 *theData, Uint32 len, NodeId nodeId);

  void stop_sessions();

  Event_listener &operator[](unsigned i) { return m_clients[i]; }
  const Event_listener &operator[](unsigned i) const { return m_clients[i]; }
  void lock() { m_clients.lock(); }
  void unlock() { m_clients.unlock(); }
};

/**
  @class MgmtSrvr
  @brief Main class for the management server.
 */
class MgmtSrvr : private ConfigSubscriber, public trp_client {
 public:
  /**
   *   This enum specifies the different signal loggig modes possible to set
   *   with the setSignalLoggingMode method.
   */
  enum LogMode { In, Out, InOut, Off };

  enum TlsStats { accepted, upgraded, current, tls, authfail };

  /**
     @struct MgmtOpts
     @brief Options used to control how the management server is started
  */

  struct MgmtOpts {
    int daemon;
    int non_interactive;
    int interactive;
    const char *config_filename;
    int mycnf;
    const char *cluster_config_suffix;
    int config_cache;
    const char *bind_address;
    int nodeid_check_addr;
    int print_full_config;
    const char *configdir;
    int verbose;
    int reload;
    int initial;
    NodeBitmask nowait_nodes;
    const char *tls_search_path;
    int mgm_tls;

    MgmtOpts()
        : configdir(MYSQLCLUSTERDIR), tls_search_path(NDB_TLS_SEARCH_PATH) {}
  };

  MgmtSrvr();                  // Not implemented
  MgmtSrvr(const MgmtSrvr &);  // Not implemented
  MgmtSrvr(const MgmtOpts &);

  ~MgmtSrvr() override;

 private:
  /* Function used from 'init' */
  const char *check_configdir() const;

 public:
  /*
    To be called after constructor.
  */
  bool init();

  /*
    To be called after 'init', starts up the services
    this server will expose
   */
  bool start(void);

 private:
  /* Functions used from 'start' */
  bool start_transporter(const Config *);
  bool get_connection_config(const Config *);
  bool start_mgm_service(const Config *);
  bool connect_to_self(void);
  bool is_node_active();
  /*
   * Block normal MGM clients until this ndb_mgmd has accepted the
   * arbitrator role and sent ARBIT_STARTCONF back to Qmgr, or until
   * ArbitrationRankWait ms have elapsed.  Returns true in either
   * case; startup is never aborted by this gate.
   */
  bool wait_until_arbitrator();

 public:
  bool is_arbitrator_startup_gate_enabled() const {
    return m_arbitrator_startup_gate_enabled.load();
  }

  NodeId getOwnNodeId() const { return _ownNodeId; }
  NodeId get_max_node_id();

  /**
   * Get status on a node.
   * address may point to a common area (e.g. from inet_addr)
   * There is no guarantee that it is preserved across calls.
   * Copy the string if you are not going to use it immediately.
   */
  int status(int nodeId, ndb_mgm_node_status *status, Uint32 *version,
             Uint32 *mysql_version, Uint32 *phase, bool *systemShutdown,
             Uint32 *dynamicId, Uint32 *nodeGroup, Uint32 *connectCount,
             const char **address, char *addr_buf, size_t addr_buf_size,
             bool *is_single_user);

  /**
   *   Stop a list of nodes
   */
  int stopNodes(const Vector<NodeId> &node_ids, int *stopCount, bool abort,
                bool force, int *stopSelf);

  int shutdownMGM(int *stopCount, bool abort, int *stopSelf);

  /**
   * shutdown the DB nodes
   */
  int shutdownDB(int *cnt = 0, bool abort = false);

  /**
   *   Maintenance on the system
   */
  int enterSingleUser(int *cnt = 0, Uint32 singleuserNodeId = 0);

  /**
   *   Resume from maintenance on the system
   */
  int exitSingleUser(int *cnt = 0, bool abort = false);

  /**
   *   Start DB process by sending START_ORD to it.
   *   @param   processId  Id of the DB process to start
   *   @return 0 if succeeded, otherwise: error code
   */
  int sendSTART_ORD(int processId);


  /**
   * Get node id of MGM server
   */
  NodeId get_mgm_nodeid_request();

  /**
   * Set a new location domain id on a deactivated node.
   *   @param         processId  Id of the DB process to change
   *   @new_location_domain_id  new location domain id for the node
   *   @return 0 if succeeded, otherwise: error code
   */
  int set_location_domain_id_request(int processId,
                                     const int new_location_domain_id);

  /**
   * Set a new hostname on a deactivated node.
   *   @param         processId  Id of the DB process to change hostname
   *   @new_hostname  new hostname for the node
   *   @return 0 if succeeded, otherwise: error code
   */
  int set_hostname_request(int processId, const char *new_hostname);

  /**
   * Activate a node such that it can be started and join cluster.
   *   @param   processId  Id of the DB process to activate
   *   @return 0 if succeeded, otherwise: error code
   */
  int activate_request(int processId);

  /**
   * Deactivate a node such that it cannot be part of cluster.
   *   @param   processId  Id of the DB process to deactivate 
   *   @return 0 if succeeded, otherwise: error code
   */
  int deactivate_request(int processId);

  /**
   * Set a configuration parameter on a running data node.
   *   @param  nodeId      Id of the DB node (0 = all data nodes)
   *   @param  configKey   Configuration parameter key (CFG_DB_*)
   *   @param  configValue New value for the parameter
   *   @return 0 if succeeded, otherwise: error code
   */
  int set_config_param_request(int nodeId, Uint32 configKey,
                               Uint64 configValue);

  /**
   * Save the switch key, ActivateRateLimits or ActivateQuotas, for every
   * data node in the configuration of every mgmd, then apply it to the
   * running data nodes.
   *   @return 0 if both succeeded. CONFIG_CHANGE_FAILED with saved false
   *           and the reason in msg when the save failed; nothing is
   *           applied then. FAILED_SET_CONFIG_PARAM_REQUEST with saved
   *           true and the data nodes in msg when a connected data node
   *           did not apply it (apply_activate_switch).
   */
  int set_activate_switch(Uint32 key, Uint32 active, bool &saved,
                          BaseString &msg);

  /**
   * Send the switch key to the connected data nodes, or to only_node when
   * it is not 0. A data node that is not connected reads the saved value
   * when it starts and is left out. not_applied gets every connected data
   * node that did not take the value: not yet confirmed, on a release
   * without the runtime switch, a failed send, a refusal, or a failure
   * while waiting.
   *   @return 0 when not_applied is empty, else
   *           FAILED_SET_CONFIG_PARAM_REQUEST
   */
  int apply_activate_switch(Uint32 key, NodeId only_node, Uint32 active,
                            NodeBitmask &not_applied);

  /**
   * Send the saved ActivateRateLimits and ActivateQuotas to a data node
   * that connected while it starts: it may have fetched its configuration
   * before a set saved a new value and been confirmed only after that
   * set's apply.
   *   @return -1 when the node is to be tried again
   */
  int push_activate_switches(NodeId nodeId);

  /**
   * The saved value of the switch key: 1 when any data node's is 1, so
   * that a configuration that differs per node never reads as switched
   * off.
   */
  Uint32 get_activate_switch(Uint32 key);

  /**
   *   Restart a list of nodes
   */
  int restartNodes(const Vector<NodeId> &node_ids, int *stopCount, bool nostart,
                   bool initialStart, bool abort, bool force, int *stopSelf,
                   unsigned int num_secs_to_wait_for_node = 120);

  /**
   *   Restart all DB nodes
   */
  int restartDB(bool nostart, bool initialStart, bool abort = false,
                int *stopCount = 0,
                unsigned int num_secs_to_wait_for_node = 120);

  /**
   * Backup functionality
   */
  int startBackup(Uint32 &backupId, int waitCompleted = 2,
                  Uint32 input_backupId = 0, Uint32 backuppoint = 0,
                  const char *encryption_password = nullptr,
                  Uint32 password_length = 0);
  int abortBackup(Uint32 backupId);
  int performBackup(Uint32 *backupId);

  //**************************************************************************
  // Description: Set event report level for a DB process
  // Parameters:
  //  processId: Id of the DB process
  //  level: Event report level
  //  isResend: Flag to indicate for resending log levels during node restart
  // Returns: 0 if succeeded, otherwise: as stated above, plus:
  //  INVALID_LEVEL
  //**************************************************************************

  int setEventReportingLevelImpl(int processId, const EventSubscribeReq &ll);

  /**
   *   Insert an error in a DB process.
   *   @param   processId  Id of the DB process
   *   @param   errorNo    The error number. > 0.
   *   @return  0 if succeeded, otherwise: as stated above, plus:
   *            INVALID_ERROR_NUMBER
   */
  int insertError(int processId, int errorNo, Uint32 *extra = 0);

  int setTraceNo(int processId, int traceNo);
  //**************************************************************************
  // Description: Set trace number in a DB process.
  // Parameters:
  //  processId: Id of the DB process
  //  trace: Trace number
  // Returns: 0 if succeeded, otherwise: as stated above, plus:
  //  INVALID_TRACE_NUMBER
  //**************************************************************************

  int setSignalLoggingMode(int processId, LogMode mode,
                           const Vector<BaseString> &blocks);

  int setSignalLoggingMode(int processId, LogMode mode, BaseString &block) {
    Vector<BaseString> v;
    v.push_back(block);
    return setSignalLoggingMode(processId, mode, v);
  }
  //**************************************************************************
  // Description: Set signal logging mode for blocks in a DB process.
  // Parameters:
  //  processId: Id of the DB process
  //  mode: The log mode
  //  blocks: Which blocks to be affected (container of strings)
  // Returns: 0 if succeeded, otherwise: as stated above, plus:
  //  INVALID_BLOCK_NAME
  //**************************************************************************

  int startSignalTracing(int processId);
  //**************************************************************************
  // Description: Start signal tracing for a DB process.
  // Parameters:
  //  processId: Id of the DB process
  // Returns: 0 if succeeded, otherwise: as stated above.
  //**************************************************************************

  int stopSignalTracing(int processId);
  //**************************************************************************
  // Description: Stop signal tracing for a DB process.
  // Parameters:
  //  processId: Id of the DB process
  // Returns: 0 if succeeded, otherwise: as stated above.
  //**************************************************************************

  /**
   *   Dump State
   */
  int dumpStateSelf(const Uint32 args[], Uint32 no);
  int dumpState(int processId, const Uint32 args[], Uint32 argNo);
  int dumpState(int processId, const char *args);

  /**
   * Get next node id (node id gt than _nodeId)
   *  of specified type and save it in _nodeId
   *
   *   @return false if none found
   */
  bool getNextNodeId(NodeId *_nodeId, enum ndb_mgm_node_type type) const;

  bool change_config(Config &new_config, BaseString &msg);

  /**
   *   Get error text
   *
   *   @param   errorCode  Error code to get a match error text for.
   *   @return  The error text.
   */
  const char *getErrorText(int errorCode, char *buf, int buf_sz);

  void tls_stat_increment(unsigned int idx);
  void tls_stat_decrement(unsigned int idx);

 private:
  void config_changed(NodeId, const Config *) override;
  void setClusterLog(const Config *conf);
  void configure_eventlogger(const BaseString &logdestination) const;

 public:
  /**
   * Returns the port number where MgmApiService is started
   * @return port number.
   */
  int getPort() const { return m_port; }

  int setDbParameter(int node, int parameter, const char *value, BaseString &);
  int setConnectionDbParameter(int node1, int node2, int param, int value,
                               BaseString &msg);

  struct DynPortSpec {
    int node; /* The node which should use below port */
    int port; /* The port to use */
  };
  bool setDynamicPorts(int node, DynPortSpec ports[], unsigned num_ports,
                       BaseString &msg);
  int getConnectionDbParameter(int node1, int node2, int param, int *value,
                               BaseString &msg);

  bool transporter_connect(NdbSocket &&socket, BaseString &errormsg,
                           bool &log_failure);

  SocketServer *get_socket_server() { return &m_socket_server; }

  int createNodegroup(int *nodes, int count, int *ng);
  int dropNodegroup(unsigned ng);

  int startSchemaTrans(SignalSender& ss, NodeId & out_nodeId,
                       Uint32 transId, Uint32 & out_transKey);
  int endSchemaTrans(SignalSender& ss, NodeId nodeId,
                     Uint32 transId, Uint32 transKey, Uint32 flags);

private:
  int guess_master_node(SignalSender&);

  void status_api(int nodeId,
                  ndb_mgm_node_status& node_status,
                  Uint32& version, Uint32& mysql_version,
                  const char **address,
                  char *addr_buf,
                  size_t addr_buf_size,
                  bool& is_single_user);
  void status_mgmd(NodeId node_id,
                   ndb_mgm_node_status& node_status,
                   Uint32& version, Uint32& mysql_version,
                   const char **address,
                   char *addr_buf,
                   size_t addr_buf_size,
                   bool& is_single_user);

  int sendVersionReq(int processId,
                     Uint32 &version,
                     Uint32& mysql_version,
                     const char **address,
                     char *addr_buf,
                     size_t addr_buf_size,
                     bool& is_single_user);

  int sendStopMgmd(NodeId nodeId,
                   bool abort,
                   bool stop,
                   bool restart,
                   bool nostart,
                   bool initialStart,
                   bool isShutdown);

  int sendall_STOP_REQ(NodeBitmask &stoppedNodes,
                       bool abort,
                       bool stop,
                       bool restart,
                       bool nostart,
                       bool initialStart);

  int sendSTOP_REQ(const Vector<NodeId> &node_ids,
		   NodeBitmask &stoppedNodes,
		   bool abort,
		   bool stop,
		   bool restart,
		   bool nostart,
		   bool initialStart,
                   int *stopSelf);

  /**
   *   Check if it is possible to send a signal to a (DB) process
   *
   *   @param   nodeId  Id of the node to send to
   *   @return  0 OK, 1 process dead, 2 API or MGMT process, 3 not configured
   */
  int okToSendTo(NodeId nodeId, bool unCond = false);

  bool is_any_node_starting(void);
  bool is_any_node_stopping(void);
  bool is_any_node_alive(void);
  bool is_any_node_in_started_state(void);
  bool is_cluster_single_user(void);
  bool are_all_nodes_in_cmvmi_state(void);
  bool isTimeUp(const NDB_TICKS startTime, const Uint64 delay,
                const Uint64 startInterval);

  //**************************************************************************

  const MgmtOpts &m_opts;
  BlockNumber _blockNumber;
  NodeId _ownNodeId;
  Uint32 m_port;
  SocketServer m_socket_server;

  NdbMutex *m_local_config_mutex;
  const Config *m_local_config;

  /**
   * Held across the save and the apply of set_activate_switch, so that the
   * value applied last is the value saved last, and while
   * push_activate_switches reads and sends the saved values. One set of
   * either switch runs at a time. Taken before any other lock.
   */
  NdbMutex *m_activate_switch_mutex;

  BlockReference _ownReference;

  class ConfigManager *m_config_manager;

  const char *m_tls_search_path{nullptr};

  int m_client_tls_req;       // TLS requirement level as MGM client ...
  bool m_require_tls{false};  // ... and as MGM server.
  bool m_require_cert{false};
  std::atomic<bool> m_arbitrator_startup_gate_enabled{false};

  TlsKeyManager *tlsKeyManager() const {
    return theFacade->get_registry()->getTlsKeyManager();
  }

  bool m_need_restart;

  ndb_sockaddr m_connect_address[ABS_MAX_NODES];
  const char *get_connect_address(NodeId node_id, char *addr_buf,
                                  size_t addr_buf_size);
  void clear_connect_address_cache(NodeId nodeid);

  /**
   * trp_client interface
   */
  void trp_deliver_signal(const NdbApiSignal *signal,
                          const struct LinearSectionPtr ptr[3]) override;
  virtual void trp_node_status(Uint32 nodeId, Uint32 event);

  /**
   * An event from <i>nodeId</i> has arrived
   */
  void eventReport(const Uint32 *theSignalData, Uint32 len,
                   const Uint32 *theData);

  class TransporterFacade *theFacade;

  bool _isStopThread;
  int _logLevelThreadSleep;
  MutexVector<NodeId> m_started_nodes;
  MutexVector<EventSubscribeReq> m_log_level_requests;
  LogLevel m_nodeLogLevel[ABS_MAX_NODES];
  enum ndb_mgm_node_type nodeTypes[ABS_MAX_NODES];
  friend class MgmApiSession;
  friend class Ndb_mgmd_event_service;
  Ndb_mgmd_event_service m_event_listner;

  NodeId m_master_node;

  ndb_mgm_node_type getNodeType(NodeId) const;

  /**
   * Handles the thread which upon a 'Node is started' event will
   * set the node's previous loglevel settings.
   */
  struct NdbThread *_logLevelThread;
  static void *logLevelThread_C(void *);
  void logLevelThreadRun();
  void report_unknown_signal(SimpleSignal *signal);

  void make_sync_req(SignalSender &ss, Uint32 nodeId);

 public:
  /* Get copy of configuration packed with base64 */
  bool get_packed_config(ndb_mgm_node_type nodetype, BaseString &buf64,
                         BaseString &error, bool v2, Uint32 node_id);

  /* Get copy of configuration packed with base64 from node nodeid */
  bool get_packed_config_from_node(NodeId nodeid, BaseString &buf64,
                                   BaseString &error, bool v2);

  void print_config(const char *section_filter = NULL, NodeId nodeid_filter = 0,
                    const char *param_filter = NULL, NdbOut &out = ndbout);

  bool reload_config(const char *config_filename, bool mycnf, BaseString &msg);

  void show_variables(NdbOut &out = ndbout);

  bool require_tls() const { return m_require_tls; }
  bool require_cert() const { return m_require_tls || m_require_cert; }

 private:
  class NodeIdReservations {
    struct Reservation {
      NDB_TICKS m_start;
      unsigned m_timeout;  // Milliseconds
    };
    Reservation m_reservations[ABS_MAX_NODES];

   public:
    // Timeout of a reservation that only clear() ends
    static constexpr unsigned NoTimeout = ~0U;

    NodeIdReservations();
    void check_array(NodeId n) const;
    bool get(NodeId n) const;
    void set(NodeId n, unsigned timeout);
    void restart(NodeId n, unsigned timeout);
    void clear(NodeId n);
    // True while a request checks the nodeid in the data nodes
    bool is_checking(NodeId n) const;
    BaseString pretty_str() const;
    bool has_timedout(NodeId n, NDB_TICKS now) const;
  } m_reserved_nodes;
  NdbMutex *m_reserved_nodes_mutex;

  int check_quota_version(bool is_user);
  int check_user_alias_version(NodeId &unsupported_node);
  int set_quotas(const char *database_name,
                 bool is_user,
                 Uint32 in_memory_size,
                 Uint32 on_disk_size,
                 Uint32 rate_per_sec,
                 Uint32 max_transaction_size,
                 Uint32 max_parallel_transactions,
                 Uint32 max_parallel_complex_queries,
                 NdbOut& out);

  int alter_quotas(const char *database_name,
                   bool is_user,
                   Uint32 in_memory_size,
                   Uint32 on_disk_size,
                   Uint32 rate_per_sec,
                   Uint32 max_transaction_size,
                   Uint32 max_parallel_transactions,
                   Uint32 max_parallel_complex_queries,
                   NdbOut& out);

  int drop_quotas(const char *database_name, bool is_user, NdbOut& out);
  void get_quotas(const char *database_name, bool is_user, NdbOut& out);
  void list_quotas(Uint32 nextDatabaseId, bool is_user, NdbOut& out);
  void backup_quotas(Uint32 nextDatabaseId, bool is_user, NdbOut& out);

  /* The error a quota or user command returns on a too old cluster. */
  static constexpr int QUOTAS_NOT_SUPPORTED = 4572;
  int set_user_alias(const char *alias_name, const char *target_name);
  int drop_user_alias(const char *alias_name);
  void get_user_alias(const char *alias_name, NdbOut& out);
  void list_user_aliases(Uint32 nextAliasId, NdbOut& out);
  void backup_user_aliases(Uint32 nextAliasId, NdbOut& out);
  void user_alias_page(Uint32 nextAliasId, bool backup_line, NdbOut& out);
  int user_alias_schema_op(Uint32 req_gsn,
                           const char *alias_name,
                           const char *target_name);
  void get_user_capacity(NdbOut& out);

  void release_local_nodeid_reservation(NodeId nodeid);
  void release_failed_nodeid_reservation(NodeId nodeid);
  struct PossibleNode {
    unsigned id;
    BaseString host;
    bool exact_match;
  };
  int alloc_node_id_req(NodeId free_node_id, ndb_mgm_node_type type,
                        Uint32 timeout_ms);
  int try_alloc(NodeId id, ndb_mgm_node_type type, Uint32 timeout_ms,
                int &error_code, BaseString &error_string);
  int try_alloc_from_list(NodeId &nodeid, ndb_mgm_node_type type,
                          Uint32 timeout_ms,
                          const Vector<PossibleNode> &nodes_info,
                          int &error_code, BaseString &error_string);
  unsigned alloc_scan_offset(ndb_mgm_node_type type, unsigned count);
  /**
   * Round robin token used by alloc_scan_offset() to rotate the start
   * position of wildcard API node id scans. Lock free: concurrent MGM
   * session threads only need distinct values, no ordering is implied.
   */
  std::atomic<uint32_t> m_alloc_scan_token{0};
  struct ConfigNode {
    unsigned nodeid;
    BaseString hostname;
  };
  bool check_node_support_activate();
  bool check_node_support_set_location_domain_id();
public:
  bool build_node_type_list_from_config(NodeId node_id, ndb_mgm_node_type type,
                                        Vector<ConfigNode> &config_nodes,
                                        int &error_code,
                                        BaseString &error_string) const;
  void match_client_addr_to_config_nodes(NodeId nodeid, ndb_mgm_node_type type,
                                         const ndb_sockaddr *client_addr,
                                         const Vector<ConfigNode> &config_nodes,
                                         Vector<PossibleNode> &nodes);
  bool alloc_node_id_impl(NodeId &nodeid, ndb_mgm_node_type type,
                          const ndb_sockaddr *client_addr, int &error_code,
                          BaseString &error_string, Uint32 timeout_s = 20);

  std::atomic<uint32_t> m_tls_stats[5]{0};

 public:
  /*
    Nodeid allocation
    - MGM will never allocate a nodeid since either there is
      only one(and thus it's nodeid is well known by looking
      in config) or when running with two or more, they will
      have nodeid specified on command line when starting.
    - API nodes will always allocate a nodeid in the data nodes
      since those have transporter connections with hearbeat
      mechanism and can thus detect when the allocation should
      be cleared.
    - NDB nodes will prefer to allocate a nodeid in the data nodes
      since the allocations will then be known by all connected
      nodes(as well as hearbeat). But in order to startup a
      nodeid can also be reserved locally in the mgmtsrvr node
      only, such a reservations is cleared as soon as the
      data node has connected via transporter to the mgmtsrvr.
   */
  bool alloc_node_id(NodeId &nodeid, ndb_mgm_node_type type,
                     const ndb_sockaddr *client_addr, int &error_code,
                     BaseString &error_string, bool log_event = true,
                     Uint32 timeout_s = 20);

 private:
  BaseString m_version_string;

 public:
  const char *get_version_string(void) const {
    return m_version_string.c_str();
  }

  bool request_events(NdbNodeBitmask nodes, Uint32 reports_per_node,
                      Uint32 dump_type, Uint32 event_type,
                      Vector<SimpleSignal> &events);
};

#endif  // MgmtSrvr_H
