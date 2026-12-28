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

#ifndef QMGR_H
#define QMGR_H

#include <NdbGetRUsage.h>
#include <NdbTick.h>
#include <NodeStartLog.hpp>
#include <NodeBitmask.hpp>
#include <ProcessInfo.hpp>
#include <SignalCounter.hpp>
#include <SimulatedBlock.hpp>
#include <cstring>
#include <pc.hpp>

#include <signaldata/AllocNodeId.hpp>
#include <signaldata/ApiRegSignalData.hpp>
#include <signaldata/ArbitSignalData.hpp>
#include <signaldata/CmRegSignalData.hpp>
#include <signaldata/EventReport.hpp>
#include <signaldata/FailRep.hpp>

#include <ndb_limits.h>
#include <RequestTracker.hpp>
#include <signaldata/StopReq.hpp>
#include "../ndbcntr/Ndbcntr.hpp"

#include "timer.hpp"
#include <kernel/ViolationType.hpp>

#define JAM_FILE_ID 362

#ifdef QMGR_C

/* Delay values, ms -----------------------------*/
#define ZDELAY_REGREQ 1000
/**
 * A starting node sends CM_REGREQ again every ZREGREQ_LOOP_DELAY until
 * the president includes it.
 */
#define ZREGREQ_LOOP_DELAY 3000
/**
 * The prepare phase of an inclusion has to complete within
 * ZINCLUSION_TIME_LIMIT, see Qmgr::regreqMasterTimeLimitLab. A starting
 * node that the president accepts has a transporter connection to it and
 * reconnects to a node every 100 ms within the 3 s connect timeout, so it
 * either reaches every member within a few seconds or not at all.
 */
#define ZINCLUSION_TIME_LIMIT 10000
/**
 * The president includes a node whose inclusion it aborted again only
 * when ZINCLUSION_RETRY_DELAY has passed: two CM_REGREQ rounds, in which
 * every other starting node asks at least once and is included.
 */
#define ZINCLUSION_RETRY_DELAY (2 * ZREGREQ_LOOP_DELAY)
/**
 * A node that has got SIGTERM checks this often that its graceful stop is
 * under way, and requests it if not, see Qmgr::request_graceful_shutdown.
 */
#define ZGRACEFUL_SHUTDOWN_RETRY_DELAY 1000

/* Type of refuse in CM_NODEINFOREF -------------*/
#define ZNOT_RUNNING 0

/* Type of continue in CONTINUEB ----------------*/
#define ZREGREQ_TIMELIMIT 0
#define ZHB_HANDLING 1
#define ZREGREQ_MASTER_TIMELIMIT 2
#define ZAPI_HB_HANDLING 3
#define ZTIMER_HANDLING 4
#define ZARBIT_HANDLING 5
#define ZSTART_FAILURE_LIMIT 6
#define ZNOTIFY_STATE_CHANGE 7
#define ZCHECK_MULTI_TRP_CONNECT 8
#define ZRESEND_GET_NUM_MULTI_TRP_REQ 9
#define ZSWITCH_MULTI_TRP 10
#define ZSEND_TRP_KEEP_ALIVE 11
#define ZNSL_JOIN_REPORT 12

/* Error Codes ------------------------------*/
#define ZERRTOOMANY 1101
#define ZERRALREADYREG 1102
#define ZERRNHMISSING 1103
#define ZERRNLMISSING 1104
#define ZERRAPPMISSING 1105
#define ZERROR_NOT_IN_CFGFILE 1106
#define ZERROR_TIMEOUT 1107
#define ZERROR_NOT_ZINIT 1108
#define ZERROR_NODEINFOREF 1109
#define ZERROR_NOTLOCALQMGR 1110
#define ZERROR_NOTRUNNING 1111
#define ZCOULD_NOT_OCCUR_ERROR 1112
#define ZTIME_OUT_ERROR 1113
#define ZERROR_NOT_DEAD 1114
#define ZDECLARED_FAIL_ERROR 1115
#define ZOWN_NODE_ERROR 1116
#define ZWRONG_STATE_ERROR 1117
#define ZNODE_ZERO_ERROR 1118
#define ZWRONG_NODE_ERROR 1119
#define ZSET_DOMAIN_ID_BUSY_ERROR 1120

#endif

#define QMGR_MAX_FAIL_STATE_BLOCKS 5

class Qmgr : public SimulatedBlock {
 public:
  // State values
  enum QmgrState { Q_NOT_ACTIVE = 0, Q_ACTIVE = 1 };

  enum FailState {
    NORMAL = 0,
    WAITING_FOR_CLOSECOMCONF_ACTIVE = 1,    /* Node had phase ZAPI_ACTIVE */
    WAITING_FOR_CLOSECOMCONF_NOTACTIVE = 2, /* Node had phase != ZAPI_ACTIVE */
    WAITING_FOR_API_FAILCONF = 3,
    WAITING_FOR_NDB_FAILCONF = 6
  };

  enum Phase {
    ZINIT = 1,                  /* All nodes start in phase INIT         */
    ZSTARTING = 2,              /* Node is connecting to cluster         */
    ZRUNNING = 3,               /* Node is running in the cluster        */
    ZPREPARE_FAIL = 4,          /* PREPARATION FOR FAILURE               */
    ZFAIL_CLOSING = 5,          /* API/NDB IS DISCONNECTING              */
    ZAPI_ACTIVE = 6,            /* API IS RUNNING IN NODE                */
    ZAPI_INACTIVE = 7,          /* Inactive API */
    ZAPI_ACTIVATION_ONGOING = 8 /* API is being activated */
  };

  struct StartRecord {
    StartRecord() {}
    void reset() {
      m_startKey++;
      m_startNode = 0;
      m_committing = false;
      m_gsn = RNIL;
      m_nodes.clearWaitingFor();
    }
    Uint32 m_startKey;
    Uint32 m_startNode;
    Uint64 m_startTimeout;
    /**
     * President: when the time supervision of the inclusion of
     * m_startNode started, see regreqMasterTimeLimitLab.
     */
    NDB_TICKS m_startNodeTime;
    /**
     * President: every node has prepared the inclusion of m_startNode,
     * the commit has started. The node counts as joined from here on.
     */
    bool m_committing;

    Uint32 m_gsn;
    SignalCounter m_nodes;
    Uint32 m_latest_gci;

    Uint32 m_start_type;
    NdbNodeBitmask m_skip_nodes;
    NdbNodeBitmask m_starting_nodes;
    NdbNodeBitmask m_starting_nodes_w_log;
    NdbNodeBitmask m_no_nodegroup_nodes;

    Uint16 m_president_candidate;
    Uint32 m_president_candidate_gci;
    Uint16 m_regReqReqSent;
    Uint16 m_regReqReqRecv;
    Uint32 m_node_gci[ABS_MAX_NDB_NODES];
  } c_start;

  NdbNodeBitmask c_definedNodes;  // DB nodes in config
  NdbNodeBitmask c_clusterNodes;  // DB nodes in cluster
  NodeBitmask c_connectedNodes;   // All kinds of connected nodes

  /**
   * Nodes which we're checking for partitioned cluster
   *
   * i.e. nodes that connect to use, when we already have elected president
   */
  NdbNodeBitmask c_readnodes_nodes;

  Uint32 c_maxDynamicId;

  struct ConnectCheckRec {
    bool m_enabled;                      // Config set && all node version OK
    bool m_active;                       // Connectivity check underway?
    Timer m_timer;                       // Check timer object
    Uint32 m_currentRound;               // Last round started
    Uint32 m_tick;                       // Periods elapsed in current check
    NdbNodeBitmask m_nodesPinged;        // Nodes sent a NodePingReq in round
    NdbNodeBitmask m_nodesWaiting;       // Nodes which have not sent a response
    NdbNodeBitmask m_nodesFailedDuring;  // Nodes which failed during check
    NdbNodeBitmask m_nodesSuspect;       // Nodes with suspect connectivity

    ConnectCheckRec() {
      m_enabled = false;
      m_active = false;
      m_currentRound = 0;
      m_tick = 0;
      m_nodesPinged.clear();
      m_nodesWaiting.clear();
      m_nodesFailedDuring.clear();
      m_nodesSuspect.clear();
    }

    void reportNodeConnect(Uint32 nodeId);
    /* reportNodeFailure.
     * return code true means the connect check is completed
     */
    bool reportNodeFailure(Uint32 nodeId);

    bool getEnabled() const {
      if (m_enabled) {
        assert(m_timer.getDelay() > 0);
      }
      return m_enabled;
    }
  };

  ConnectCheckRec m_connectivity_check;

  // Records
  struct NodeRec {
    /*
     * Dynamic id is received from president.  Lower half is next
     * c_maxDynamicId and upper half is hbOrder.  Heartbeat circle is
     * ordered by full dynamic id.  When president fails, only the lower
     * half of dynamic id is used by other nodes to agree on next
     * president (the one with minimum value).
     */
    UintR ndynamicId;
    /*
     * HeartbeatOrder from config.ini.  Takes effect when this node
     * becomes president and starts handing out dynamic ids to starting
     * nodes.  To define a new order, two rolling restarts is required.
     */
    Uint32 hbOrder;
    Phase phase;

    /**
     * Is the initial multi transporters setup yet. Set to false when
     * SET_UP_MULTI_TRP_REQ is sent. Set to true when setup to all
     * nodes during restart.
     *
     * Multi transporters can still be setup later when a node restarts
     * even if this variable is set to true.
     *
     * This variable is set for each node in SET_UP_MULTI_TRP_REQ.
     */
    bool m_initial_set_up_multi_trp_done;

    /**
     * Set before starting setup of multi transporters. True if the
     * node is part of the same node group as our node.
     */
    bool m_is_in_same_nodegroup;

    /**
     * Set to true when the multi transporters are connected.
     * Set to false again when we start switching to the new
     * multi transporter setup.
     */
    bool m_is_multi_trp_setup;

    /**
     * The node is using multi sockets in its communication.
     * Set when the setup starts and reset when node fails.
     *
     * Normally reset when GET_NUM_MULTI_TRP_CONF/REF is received.
     */
    bool m_is_get_num_multi_trp_active;

    /**
     * Is set to true after receiving ACTIVATE_TRP_REQ from the other
     * node whereby we switch over the receiving to the multi
     * transporter.
     *
     * Set to false when switch is fully completed.
     */
    bool m_is_activate_trp_ready_for_me;

    /**
     * This is set to true when we receive ACTIVATE_TRP_CONF from
     * the other node indicating that the activation signal have
     * been received on the other side.
     *
     * Set to false when switch is fully completed.
     */
    bool m_is_activate_trp_ready_for_other;

    /**
     * When the switch over is completed this variable will be set to
     * true. It will be reset again we have received ACTIVATE_TRP_REQ
     * from the other node and ACTIVATE_TRP_CONF from the other node
     * indicating that our ACTIVATE_TRP_REQ have been handled on the
     * other side. When this is cleared the switch is fully completed.
     */
    bool m_is_freeze_thread_completed;

    /**
     * This variable is set when we start up the switch by either
     * sending SWITCH_MULTI_TRP_REQ or receiving this signal. It is
     * received by the node with the lower node id of the two nodes
     * connecting.
     *
     * In response to this signal we will either get
     * SWITCH_MULTI_TRP_REF or SWITCH_MULTI_TRP_REQ followed by
     * SWITCH_MULTI_TRP_CONF. This ensures that both sides execute
     * both the REQ and CONF code.
     *
     * If we receive SWITCH_MULTI_TRP_REF we will continue retrying
     * every 100ms until we are allowed to switch over to the
     * multi transporters.
     *
     * This variable is reset when the switch over starts.
     */
    bool m_is_ready_to_switch_trp;

    /**
     * This variable is set to true when we start connecting the multi
     * transporters.
     * Set to false when we start switching to new multi transporters that
     * have been connected.
     */
    bool m_is_preparing_switch_trp;

    /**
     * Set after completing all parts of the switch over, reset after node
     * failure.
     */
    bool m_is_using_multi_trp;

    /**
     * This variable is set when we send GET_NUM_MULTI_REQ to the other
     * node asking for the number of multi sockets to use for this node
     * communication. Set in the node starting up the setup of multi
     * sockets.
     *
     * Reset when the entire multi socket setup is completed for the node.
     */
    bool m_set_up_multi_trp_started;

    /**
     * We have sent an activate request (either of ACTIVATE_REQ,
     * DEACTIVATE_REQ or SET_HOSTNAME_REQ) and are still waiting
     * for the response to this request.
     */
    bool m_activate_ongoing;

    /**
     * The number of multi sockets used to communicate with this node.
     * Negotiated in the setup phase in the GET_NUM_MULTI_TRP messages.
     */
    Uint16 m_used_num_multi_trps;

    /**
     * Received in ACTIVATE_TRP_REQ from other node and recalled to
     * use in ACTIVATE_TRP_REQ to TRPMANs.
     */
    Uint32 m_num_activated_trps;

    /**
     * Remember the senders reference of ACTIVATE_TRP_REQ to use in
     * sending ACTIVATE_TRP_CONF.
     */
    BlockReference m_multi_trp_blockref;

    /**
     * Loop counter to check that we have connected at least within 30
     * minutes to the node, if not something must be wrong and we
     * fail the node.
     */
    Uint32 m_check_multi_trp_connect_loop_count;

    /**
     * Count the number of GET_NUM_MULTI_TRP_REFs, if we receive more than
     * 60 we will stop sending GET_NUM_MULTI_TRP_REQ and rely on that other
     * node will send GET_NUM_MULTI_TRP_REQ when it is ready.
     *
     * We will resend each 500ms, thus we will resend for 30 seconds.
     * Reset when we receive GET_NUM_MULTI_TRP_CONF and when we receive
     * the 61th response with refuse.
     */
    Uint32 m_count_multi_trp_ref;

    QmgrState sendPrepFailReqStatus;
    QmgrState sendCommitFailReqStatus;
    QmgrState sendPresToStatus;
    FailState failState;
    BlockReference blockRef;
    Uint64 m_secret;
    NDB_TICKS m_alloc_timeout;
    Uint16 m_failconf_blocks[QMGR_MAX_FAIL_STATE_BLOCKS];

    NodeRec() { std::memset(m_failconf_blocks, 0, sizeof(m_failconf_blocks)); }
  }; /* p2c: size = 52 bytes */

  typedef Ptr<NodeRec> NodeRecPtr;

  enum ArbitState {
    ARBIT_NULL = 0,
    ARBIT_INIT = 1,    // create new ticket
    ARBIT_FIND = 2,    // find candidate arbitrator node
    ARBIT_PREP1 = 3,   // PREP db nodes with null ticket
    ARBIT_PREP2 = 4,   // PREP db nodes with current ticket
    ARBIT_START = 5,   // START arbitrator API thread
    ARBIT_RUN = 6,     // running with arbitrator
    ARBIT_CHOOSE = 7,  // ask arbitrator after network partition
    ARBIT_CRASH = 8    // crash ourselves
  };

  struct ArbitRec {
    ArbitRec() {}

    enum Method {
      DISABLED = ARBIT_METHOD_DISABLED,       // Arbitration disabled
      METHOD_DEFAULT = ARBIT_METHOD_DEFAULT,  // Default arbitration
      // Delay commit to give "external" time to arbitrate
      METHOD_EXTERNAL = ARBIT_METHOD_WAITEXTERNAL
    } method;

    ArbitState state;            // state
    bool newstate;               // flag to initialize new state
    unsigned thread;             // identifies a continueB "thread"
    NodeId node;                 // current arbitrator candidate
    ArbitTicket ticket;          // ticket
    NodeBitmask apiMask[1 + 2];  // arbitrators 0=all 1,2=per rank
    NdbNodeBitmask newMask;      // new nodes to process in RUN state
    Uint8 sendCount;             // control send/recv of signals
    Uint8 recvCount;
    NdbNodeBitmask recvMask;  // left to recv
    Uint32 code;              // code field from signal
    Uint32 failureNr;         // cfailureNr at arbitration start
    Uint32 timeout;           // timeout for CHOOSE state
    NDB_TICKS timestamp;      // timestamp for checking timeouts

    /*
     * Time to wait for a rank-1 arbitrator (e.g. ndb_mgmd) to become
     * ZAPI_ACTIVE before falling back to a rank-2 candidate.  0 disables
     * the wait and restores the pre-RONDB-1058 behaviour of picking
     * rank 2 immediately when no rank 1 is currently available.
     */
    Uint32 rankWait;             // from CFG_DB_ARBIT_RANK_WAIT (ms)
    NDB_TICKS findStartTime;     // when current ARBIT_FIND state began

    inline bool match(ArbitSignalData *sd) {
      return node == sd->node && ticket.match(sd->ticket);
    }

    inline void setTimestamp() { timestamp = NdbTick_getCurrentTicks(); }

    inline Uint64 getTimediff() {
      const NDB_TICKS now = NdbTick_getCurrentTicks();
      return NdbTick_Elapsed(timestamp, now).milliSec();
    }

    inline bool rankWaitExpired() const {
      if (rankWait == 0) return true;
      const NDB_TICKS now = NdbTick_getCurrentTicks();
      return NdbTick_Elapsed(findStartTime, now).milliSec() >= rankWait;
    }
  };

  /* State values for handling ENABLE_COMREQ / ENABLE_COMCONF. */
  enum EnableComState {
    ENABLE_COM_CM_ADD_COMMIT = 0,
    ENABLE_COM_CM_COMMIT_NEW = 1,
    ENABLE_COM_API_REGREQ = 2
  };

  struct NodeFailRec {
    NdbNodeBitmask nodes;
    Uint32 failureNr;
    Uint16 president;
  };

  enum ApiFailureCause { AFC_Heartbeat, AFC_Disconnect, AFC_Notification };

 public:
  Qmgr(Block_context &);
  ~Qmgr() override;

  /**
   * Is this node, as president, including a starting node in the cluster?
   * DBDIH shares QMGR's main thread and asks before it permits a node to
   * stop gracefully, see Dbdih::execSTOP_PERM_REQ().
   */
  bool is_including_node() const;

 private:
  BLOCK_DEFINES(Qmgr);

  // Transit signals
  void execDEBUG_SIG(Signal *signal);
  void execCONTINUEB(Signal *signal);
  void execCM_HEARTBEAT(Signal *signal);
  void execCM_ADD(Signal *signal);
  void execCM_ACKADD(Signal *signal);
  void execCM_REGREQ(Signal *signal);
  void execCM_REGCONF(Signal *signal);
  void execCM_REGREF(Signal *signal);
  void execCM_NODEINFOREQ(Signal *signal);
  void execCM_NODEINFOCONF(Signal *signal);
  void execCM_NODEINFOREF(Signal *signal);
  void execPREP_FAILREQ(Signal *signal);
  void execPREP_FAILCONF(Signal *signal);
  void execPREP_FAILREF(Signal *signal);
  void execCOMMIT_FAILREQ(Signal *signal);
  void execCOMMIT_FAILCONF(Signal *signal);
  void execFAIL_REP(Signal *signal);
  void execPRES_TOREQ(Signal *signal);
  void execPRES_TOCONF(Signal *signal);
  void execDISCONNECT_REP(Signal *signal);
  void execSYSTEM_ERROR(Signal *signal);
  void execSTOP_REQ(Signal *signal);

  // Received signals
  void execDUMP_STATE_ORD(Signal *signal);
  void execCONNECT_REP(Signal *signal);
  void execNDB_FAILCONF(Signal *signal);
  void execNF_COMPLETEREP(Signal *);
  void execREAD_CONFIG_REQ(Signal *signal);
  void execSTTOR(Signal *signal);
  void execCM_INFOCONF(Signal *signal);
  void execCLOSE_COMCONF(Signal *signal);
  void execAPI_REGREQ(Signal *signal);
  void execAPI_FAILCONF(Signal *signal);
  void execREAD_NODESREQ(Signal *signal);
  void execAPI_FAILREQ(Signal *signal);

  void execREAD_NODESREF(Signal *signal);
  void execREAD_NODESCONF(Signal *signal);

  void execDIH_RESTARTREF(Signal *signal);
  void execDIH_RESTARTCONF(Signal *signal);

  void execSET_UP_MULTI_TRP_REQ(Signal *);
  void execGET_NUM_MULTI_TRP_REQ(Signal *);
  void execGET_NUM_MULTI_TRP_CONF(Signal *);
  void execGET_NUM_MULTI_TRP_REF(Signal *);
  void execFREEZE_ACTION_REQ(Signal *);
  void execFREEZE_THREAD_CONF(Signal *);
  void execACTIVATE_TRP_REQ(Signal *);
  void execACTIVATE_TRP_CONF(Signal *);
  void execSWITCH_MULTI_TRP_REQ(Signal *);
  void execSWITCH_MULTI_TRP_CONF(Signal *);
  void execSWITCH_MULTI_TRP_REF(Signal *);

  void execAPI_VERSION_REQ(Signal *signal);
  void execAPI_BROADCAST_REP(Signal *signal);
  void execTRP_KEEP_ALIVE(Signal *signal);

  void execNODE_FAILREP(Signal *);
  void execALLOC_NODEID_REQ(Signal *);
  void execALLOC_NODEID_CONF(Signal *);
  void execALLOC_NODEID_REF(Signal *);
  void completeAllocNodeIdReq(Signal *);
  void execENABLE_COMCONF(Signal *signal);
  void handleEnableComAddCommit(Signal *signal, Uint32 node);
  void handleEnableComCommitNew(Signal *signal);
  void handleEnableComApiRegreq(Signal *signal, Uint32 node);
  void sendApiRegConf(Signal *signal, Uint32 node);

  void execSTART_ORD(Signal *);
  void execSYNC_THREAD_VIA_CONF(Signal *);

  void execACTIVATE_REQ(Signal*);
  void execACTIVATE_CONF(Signal*);
  void execACTIVATE_REF(Signal*);

  void execDEACTIVATE_REQ(Signal*);
  void execDEACTIVATE_CONF(Signal*);
  void execDEACTIVATE_REF(Signal*);

  void execSET_DOMAIN_ID_REQ(Signal*);
  void execSET_DOMAIN_ID_CONF(Signal*);
  void execSET_DOMAIN_ID_REF(Signal*);

  void sendSET_DOMAIN_ID_REQ(Signal*, Uint32, Uint32, NodeId, Uint32);
  void sendSET_DOMAIN_ID_CONF(Signal*, Uint32, Uint32, NodeId, Uint32);
  void sendSET_DOMAIN_ID_REF(Signal*, Uint32, Uint32, NodeId, Uint32, Uint32);

  void execSET_HOSTNAME_REQ(Signal*);
  // Online SET of an API node parameter (SetConfigParamReq::forApiNodes)
  void execSET_CONFIG_PARAM_REQ(Signal*);
  void execSET_CONFIG_PARAM_CONF(Signal*);
  void execSET_CONFIG_PARAM_REF(Signal*);
  void execSET_HOSTNAME_CONF(Signal*);
  void execSET_HOSTNAME_REF(Signal*);

  void sendACTIVATE_REQ(Signal*, Uint32, NodeId);
  void sendACTIVATE_CONF(Signal*, Uint32, NodeId);
  void sendACTIVATE_REF(Signal*, Uint32, NodeId);

  void sendDEACTIVATE_REQ(Signal*, Uint32, NodeId);
  void sendDEACTIVATE_CONF(Signal*, Uint32, NodeId);
  void sendDEACTIVATE_REF(Signal*, Uint32, NodeId);

  void sendSET_HOSTNAME_REQ(Signal*, Uint32, NodeId, SectionHandle*);
  void sendSET_HOSTNAME_CONF(Signal*, Uint32, NodeId);
  void sendSET_HOSTNAME_REF(Signal*, Uint32, NodeId);

  void handle_activate_failed_node(Signal*, NodeRecPtr);
  bool send_activate_node(NodeRecPtr nodePtr);
  bool send_location_domain_id_node(NodeRecPtr nodePtr);
  bool send_api_config_param_node(NodeRecPtr nodePtr);
  bool accept_api_config_param_reply(Signal*, Uint32 senderNodeId);
  void sendSET_CONFIG_PARAM_REF(Signal*, Uint32 ref, Uint32 key,
                                Uint32 errorCode);
  void handle_activate_receive(Uint32, Uint32);

  void check_activate_finished(Signal*);
  void check_deactivate_finished(Signal*);
  void check_set_hostname_finished(Signal*);
  void check_set_location_domain_id_finished(Signal*);
  void check_set_api_config_param_finished(Signal*);

  enum ActivateState
  {
    IDLE = 0,
    HANDLE_ACTIVATE = 1,
    HANDLE_DEACTIVATE = 2,
    HANDLE_SET_HOSTNAME = 3,
    HANDLE_SET_DOMAIN_ID = 4,
    HANDLE_SET_API_CONFIG_PARAM = 5
  };
  ActivateState m_activate_state;

  /**
   * Number of outstanding activate requests at this time.
   */
  Uint32 m_activate_outstanding;

  /**
   * The block number of the MGM server sending the activate
   * request.
   */
  BlockReference m_activate_ref;

  /**
   * The node id being activated, deactivated or changing hostname.
   */
  NodeId m_activate_node_id;

  Uint32 m_activate_sender_id;
  Uint32 m_activate_location_domain_id;

  /**
   * Did we fully succeed with the operation.
   */
  bool m_activate_success;

  Uint32 m_activate_error_code;

  /**
   * HANDLE_SET_API_CONFIG_PARAM: the parameter being set on the API
   * nodes (m_activate_node_id is the target, 0 for all) and how many
   * of them have taken the value so far.
   */
  Uint32 m_set_api_param_key;
  Uint32 m_set_api_param_applied;

  // Arbitration signals
  void execARBIT_CFG(Signal *signal, NodeBitmaskPOD);
  void execARBIT_PREPREQ(Signal *signal);
  void execARBIT_PREPCONF(Signal *signal);
  void execARBIT_PREPREF(Signal *signal);
  void execARBIT_STARTCONF(Signal *signal);
  void execARBIT_STARTREF(Signal *signal);
  void execARBIT_CHOOSECONF(Signal *signal);
  void execARBIT_CHOOSEREF(Signal *signal);
  void execARBIT_STOPREP(Signal *signal);

  void execUPGRADE_PROTOCOL_ORD(Signal *);

  // Connectivity check signals
  void execNODE_PINGREQ(Signal *signal);
  void execNODE_PINGCONF(Signal *signal);

  // Ndbinfo signal
  void execDBINFO_SCANREQ(Signal *signal);

  // ProcessInfo Report signal
  void execPROCESSINFO_REP(Signal *signal);

  // NDBCNTR informing us our node is fully started
  void execNODE_STARTED_REP(Signal *signal);

  // NDBCNTR node state change
  void execNODE_STATE_REP(Signal *signal);
  void handleStateChange(Signal *signal, const Uint32 nodeId);

  // Statement blocks
  void check_readnodes_reply(Signal *signal, Uint32 nodeId, Uint32 gsn);
  Uint32 check_startup(Signal *signal);

  void api_failed(Signal *signal, Uint32 aFailedNode, ApiFailureCause afc,
                  Uint32 senderRef);
  void node_failed(Signal *signal, Uint16 aFailedNode);

  /**
   * Data node security (tiered_response_policy.md): QMGR receives malicious-
   * signal reports from any block and owns the per-violation counters and the
   * disconnect decision. Tier A → disconnect; Tier B → count and log only. A
   * Tier B report from a data-node sender is escalated to Tier A (override
   * rule). Time-series analysis is handled externally (Prometheus).
   *
   * The SECURITY_EVENT cluster-log emission is rate-capped to bound MGM load: a
   * connected client can cheaply trigger a high rate of Tier B violations, and
   * each unthrottled event is an EVENT_REP to every MGM subscriber. The counters
   * below (m_securityEvent*) implement a single GLOBAL per-second window on the
   * *log emission only* — m_violationCounts is always incremented, so
   * ndbinfo.security_violation_counts stays exact. Tier A is never suppressed
   * (it self-limits: the offender is disconnected on first strike).
   */
  void execMALICIOUS_SIGNAL_REPORT(Signal *signal);
  void securityDisconnectNode(Signal *signal, Uint32 nodeId);

  // Per-violation-type cumulative strike counters. One Uint64 per catalog entry;
  // ~240 bytes total. Zero-initialised at construction; never reset at runtime.
  // Indexed by ViolationType enum value; out-of-range → VT_UNKNOWN bucket.
  // Exposed via ndbinfo.security_violation_counts for Prometheus scraping.
  Uint64 m_violationCounts[NUM_VIOLATION_TYPES];

  // Global per-second cap on SECURITY_EVENT log emission (Tier B flood → MGM
  // DoS). Only the cluster-log EVENT_REP is throttled; counting is unconditional.
  static constexpr Uint32 MAX_SECURITY_EVENTS_PER_SEC = 10;
  NDB_TICKS m_securityEventWindowStart;  // start of current 1s window
  Uint32 m_securityEventsInWindow;       // Tier B events emitted this window
  Uint32 m_securityEventsSuppressed;     // Tier B events suppressed this window

  void checkStartInterface(Signal *signal, NDB_TICKS now);
  void failReport(Signal *signal, Uint16 aFailedNode, UintR aSendFailRep,
                  FailRep::FailCause failCause, Uint16 sourceNode);
  void findNeighbours(Signal *signal, Uint32 from);
  Uint16 translateDynamicIdToNodeId(Signal *signal, UintR TdynamicId);

  void initData(Signal *signal);
  void sendCloseComReq(Signal *signal, BlockReference TBRef, Uint16 TfailNo);
  void sendPrepFailReq(Signal *signal, Uint16 aNode);
  void sendApiFailReq(Signal *signal, Uint16 aFailedNode, bool sumaOnly);
  void sendApiRegRef(Signal *, Uint32 ref, ApiRegRef::ErrorCode);

  // Generated statement blocks
  void startphase1(Signal *signal);
  void electionWon(Signal *signal);
  void cmInfoconf010Lab(Signal *signal);

  void apiHbHandlingLab(Signal *signal, Uint32 nodeId, NDB_TICKS now);
  void timerHandlingLab(Signal *signal);
  void hbReceivedLab(Signal *signal);
  void sendCmRegrefLab(Signal *signal, BlockReference ref, CmRegRef::ErrorCode,
                       Uint32 remote_node_version);
  void systemErrorBecauseOtherNodeFailed(Signal *signal, Uint32 line, NodeId);
  [[noreturn]] void systemErrorLab(Signal *signal, Uint32 line,
                                   const char *message = NULL);
  void prepFailReqLab(Signal *signal);
  void prepFailConfLab(Signal *signal);
  void prepFailRefLab(Signal *signal);
  void commitFailReqLab(Signal *signal);
  void commitFailConfLab(Signal *signal);
  void failReportLab(Signal *signal, Uint16 aFailedNode,
                     FailRep::FailCause aFailCause, Uint16 sourceNode);
  void sendCommitFailReq(Signal *signal);
  void presToConfLab(Signal *signal);
  void sendSttorryLab(Signal *signal, bool first_phase);
  void sttor020Lab(Signal *signal);
  void closeComConfLab(Signal *signal);
  void apiRegReqLab(Signal *signal);
  void regreqTimeLimitLab(Signal *signal);
  void regreqMasterTimeLimitLab(Signal *signal);
  bool check_start_without_node(Signal *signal, Uint32 nodeId, char *reason,
                                size_t reason_len);
  bool start_waits_for_node(Uint32 nodeId) const;
  bool is_initial_start() const;
  void abort_starting_node(Signal *signal, NodeRecPtr addNodePtr);
  void forget_aborted_inclusion(NodeRecPtr nodePtr, Uint32 dynamicId);
  void cm_add_abort_starting_node(Signal *signal);
  bool all_support_cm_add_abort(Uint32 startingNodeId) const;
  bool start_survives_disconnect(Uint32 nodeId) const;
  NdbNodeBitmask get_leaving_nodes() const;
  bool lost_starting_node(Signal *signal, NodeRecPtr nodePtr);
  void fail_starting_nodes(Signal *signal);
  void cmRegreq010Lab(Signal *signal);
  void cmRegconf010Lab(Signal *signal);
  void sttor010Lab(Signal *signal);
  void sendHeartbeat(Signal *signal);
  void checkHeartbeat(Signal *signal);
  void setHbDelay(UintR aHbDelay);
  void setHbApiDelay(Uint32 nodeId, UintR aHbApiDelay);
  void setArbitTimeout(UintR aArbitTimeout);
  void setCCDelay(UintR aCCDelay);
  void send_trp_keep_alive_start(Signal *signal);
  void send_trp_keep_alive(Signal *signal);
  void setTrpKeepAliveSendDelay(Uint32 delay);

  // Interface to arbitration module
  void handleArbitStart(Signal *signal);
  void handleArbitApiFail(Signal *signal, Uint16 nodeId);
  void handleArbitApiPromotion(Signal *signal);
  void handleArbitNdbAdd(Signal *signal, Uint16 nodeId);
  void handleArbitCheck(Signal *signal);

  // Private arbitration routines
  Uint32 getArbitDelay();
  Uint32 getArbitTimeout();
  bool arbitRunHasArbitrator();
  void startArbitThread(Signal *signal);
  void runArbitThread(Signal *signal);
  void stateArbitInit(Signal *signal);
  void stateArbitFind(Signal *signal);
  void stateArbitPrep(Signal *signal);
  void stateArbitStart(Signal *signal);
  void stateArbitRun(Signal *signal);
  void stateArbitChoose(Signal *signal);
  void stateArbitCrash(Signal *signal);
  Uint32 count_previously_alive_nodes();
  void computeArbitNdbMask(NodeBitmaskPOD &aMask);
  void computeArbitNdbMask(NdbNodeBitmaskPOD &aMask);
  void computeBeforeFailNdbMask(NdbNodeBitmaskPOD &aMask);
  void computeNonDiedNdbMask(NdbNodeBitmaskPOD &aMask);
  void reportArbitEvent(Signal *signal, Ndb_logevent_type type,
                        const NdbNodeBitmask mask = NdbNodeBitmask());

  // Interface to Connectivity Check
  void startConnectivityCheck(Signal *signal, Uint32 reason, Uint32 node);
  void checkConnectivityTimeSignal(Signal *signal);
  void connectivityCheckCompleted(Signal *signal);
  bool isNodeConnectivitySuspect(Uint32 nodeId) const;
  void handleFailFromSuspect(Signal *signal, Uint32 reason, Uint16 aFailedNode,
                             Uint16 sourceNode);

  // Initialisation
  void initData();
  void initRecords();

  // Transit signals
  // Variables

  bool checkAPIVersion(NodeId, Uint32 nodeVersion, Uint32 ownVersion) const;
  bool checkNDBVersion(NodeId, Uint32 nodeVersion, Uint32 ownVersion) const;

  void cmAddPrepare(Signal *signal, NodeRecPtr nodePtr, const NodeRec *self);
  void sendCmAckAdd(Signal *, Uint32 nodeId, CmAdd::RequestType);
  void joinedCluster(Signal *signal, NodeRecPtr nodePtr);
  void sendCmRegReq(Signal *signal, Uint32 nodeId);
  void sendCmNodeInfoReq(Signal *signal, Uint32 nodeId, const NodeRec *self);
  ProcessInfo *getProcessInfo(Uint32 nodeId);

 private:
  void sendPrepFailReqRef(Signal *signal, Uint32 dstBlockRef,
                          GlobalSignalNumber gsn, Uint32 blockRef,
                          Uint32 failNo, const NdbNodeBitmask &nodes);

  void handleApiCloseComConf(Signal *signal);
  void add_failconf_block(NodeRecPtr, Uint32 block);
  bool remove_failconf_block(NodeRecPtr, Uint32 block);
  bool is_empty_failconf_block(NodeRecPtr) const;

  /* Wait this time until we try to join the       */
  /* cluster again                                 */

  /**** Common stored variables ****/

  NodeRec *nodeRec;
  ArbitRec arbitRec;
  static constexpr Uint32 MAX_DATA_NODE_FAILURES = MAX_DATA_NODE_ID;
  NodeFailRec *nodeFailRec;

  /* Block references ------------------------------*/
  BlockReference cpdistref; /* Dist. ref of president   */

  /* Node numbers. ---------------------------------*/
  Uint16 cneighbourl; /* Node no. of lower neighbour  */
  Uint16 cneighbourh; /* Node no. of higher neighbour */
  Uint16 cpresident;  /* Node no. of president        */

  /* Counters --------------------------------------*/
  Uint16 cnoOfNodes; /* Static node counter          */
  /* Status flags ----------------------------------*/

  Uint32 c_restartPartialTimeout;
  Uint32 c_restartPartitionedTimeout;
  Uint32 c_restartFailureTimeout;
  Uint32 c_restartNoNodegroupTimeout;
  NDB_TICKS c_start_election_time;
  Uint32 c_apiFailureTimeoutSecs;

  /**
   * [NODE-START] step 2 (join) logging, see vm/NodeStartLog.hpp.
   * The last CM_REGREF received is remembered so that the periodic
   * waiting report can say why the join has not completed yet.
   * c_nsl_last_regref_node == 0 means no refusal seen yet. Once the
   * president is known the 3 s CM_REGREQ loop stops, so a ZNSL_JOIN_REPORT
   * CONTINUEB chain keeps the waiting heartbeat through the inclusion
   * protocol (CM_NODEINFOREQ / CM_ADD) until the step completes.
   */
  NodeStartLogTimer c_nsl_join_timer;
  Uint16 c_nsl_last_regref_node;
  Uint32 c_nsl_last_regref_code;
  bool c_nsl_join_tick_armed;
  void nsl_report_inclusion_wait();
  void nsl_arm_join_tick(Signal *signal);

  /**
   * Inclusions of starting data nodes that the president aborted with
   * CM_ADD(Abort), see regreqMasterTimeLimitLab. A late CM_NODEINFOREQ
   * of an aborted attempt is recognised by its dynamic id and ignored,
   * as is a late CM_ACKADD on the president. The president includes the
   * node again when ZINCLUSION_RETRY_DELAY has passed since the abort, so
   * the other starting nodes are not kept waiting behind it.
   */
  NdbNodeBitmask c_aborted_inclusions;
  Uint32 c_aborted_inclusion_dynamic_id[ABS_MAX_NDB_NODES];
  NDB_TICKS c_aborted_inclusion_time[ABS_MAX_NDB_NODES];
  /* Starting node: the president that aborted our inclusion, 0 if none */
  Uint16 c_inclusion_aborted_by;
  /**
   * Starting node that is not a member: the president it knows of from
   * CM_REGCONF or CM_REGREF, ZNIL while there is none, see
   * start_survives_disconnect.
   */
  Uint16 c_known_president;
  /**
   * Starting node that is not a member: the connected nodes that have
   * answered CM_REGREQ as members of a cluster with a president, see
   * start_survives_disconnect.
   */
  NdbNodeBitmask c_known_members;
  /**
   * President: starting nodes that wait to be included until a member has
   * left the cluster, to log that once, see get_leaving_nodes.
   */
  NdbNodeBitmask c_waits_for_leaving_nodes;
  /**
   * Member: starting nodes that disconnected during their inclusion. The
   * president decides what happens to them, with CM_ADD(Abort), with
   * CM_ADD(AddCommit) and a node failure, or with PREP_FAILREQ, see
   * lost_starting_node.
   */
  NdbNodeBitmask c_lost_starting_nodes;

  Uint16 creadyDistCom;

  Uint16 cdelayRegreq;
  Uint16 cpresidentAlive;
  Uint16 c_allow_api_connect;

  UintR ccommitFailureNr;
  UintR cprepareFailureNr;
  UintR ctoFailureNr;
  UintR cfailureNr;

  QmgrState ctoStatus;
  bool cHbSent;
  bool c_keep_alive_send_in_progress;
  Uint32 c_keepalive_seqnum;

  Timer interface_check_timer;
  Timer hb_check_timer;
  Timer hb_send_timer;
  Timer ka_send_timer;
  Timer hb_api_timer[ABS_MAX_NODES];
  Uint32 cdefaultHbApiDelay;
  Uint32 chbApiDelay[ABS_MAX_NODES];

  Int16 processInfoNodeIndex[ABS_MAX_NODES];
  ProcessInfo *receivedProcessInfo = nullptr;
  Uint16 max_api_node_id;

  NdbNodeBitmask cfailedNodes;
  NdbNodeBitmask cprepFailedNodes;
  NdbNodeBitmask ccommitFailedNodes;

  struct OpAllocNodeIdReq {
    RequestTracker m_tracker;
    AllocNodeIdReq m_req;
    Uint32 m_connectCount;
    Uint32 m_error;
  };

  struct OpAllocNodeIdReq opAllocNodeIdReq;

  struct StopReqRec {
    Uint32 senderRef;
    Uint32 senderData;
    Uint32 requestInfo;
    NdbNodeBitmask nodes;
  };

  StopReqRec c_stopReq;
  bool check_multi_node_shutdown(Signal *signal);

  void recompute_version_info(Uint32 type);
  void recompute_version_info(Uint32 type, Uint32 version);
  void execNODE_VERSION_REP(Signal *signal);
  void sendApiVersionRep(Signal *signal, NodeRecPtr nodePtr);
  void sendVersionedDb(NodeReceiverGroup rg, GlobalSignalNumber gsn,
                       Signal *signal, Uint32 length, JobBufferLevel jbuf,
                       Uint32 minversion);
  void get_node_group_mask(Signal *, NdbNodeBitmask &);
  bool get_num_multi_trps(Signal *, bool &);
  void create_multi_transporter(NodeId);
  void connect_multi_transporter(Signal*, NodeId);
  void check_connect_multi_transporter(Signal*, NodeId);
  void send_get_num_multi_trp_req(Signal*, NodeId);
  void send_switch_multi_transporter(Signal*, NodeId, bool);
  void switch_multi_transporter(Signal*, NodeId);
  void check_switch_completed(Signal*, NodeId);
  void check_no_multi_trp(Signal*, NodeId);
  void check_more_trp_switch_nodes(Signal*, bool);
  void handle_activate_trp_req(Signal*, Uint32);
  bool check_all_multi_trp_nodes_connected();
  bool select_node_id_for_switch(NodeId &, bool);

  bool m_micro_gcp_enabled;

  // user-defined hbOrder must set all values non-zero and distinct
  int check_hb_order_config();
  bool m_hb_order_config_used;
  bool m_graceful_shutdown_started;
  NDB_TICKS m_graceful_shutdown_start_time;
  // When we last checked whether the graceful stop is under way
  NDB_TICKS m_graceful_shutdown_check_time;
  // What that check gave, the reason to wait is logged when it changes
  Ndbcntr::GracefulStopState m_graceful_shutdown_state;
  // GracefulShutdownTimeout in ms, 0 = wait forever (RONDB-1096)
  Uint32 m_graceful_shutdown_timeout_ms;

#ifdef ERROR_INSERT
  Uint32 nodeFailCount;
#endif

  struct ndb_rusage m_timer_handling_rusage;
  Uint32 m_num_multi_trps;

  /**
   * Number of GET_NUM_MULTI_TRP_REQ sent, at the moment can
   * only be sent to nodes in the same node group.
   */
  Uint32 m_get_num_multi_trps_sent;

  /**
   * Indicates that we have finished multi transporter setup
   * during restart.
   */
  bool m_initial_set_up_multi_trp_done;

  /**
   * Set to node id of the node we are currently switching over to
   * multi transporter. 0 if no switch is ongoing.
   */
  Uint32 m_current_switch_multi_trp_node;

  /**
   * This variable is set with the senders reference of the signal
   * SET_UP_MULTI_TRP_REQ. For node restarts this is sent from
   * DBDIH, otherwise it is sent from QMGR. This signal is the start of
   * the setup of multi transporters. Before this signal is received
   * we should not perform any action to set up multi transporters.
   */
  BlockReference m_ref_set_up_multi_trp_req;
  Ndbcntr *c_ndbcntr;
  class Dbdih *c_dbdih;

  Uint32 get_hb_count(Uint32 nodeId) const {
    return globalData.get_hb_count(nodeId);
  }

  Uint32 &set_hb_count(Uint32 nodeId) {
    return globalData.set_hb_count(nodeId);
  }

  void execISOLATE_ORD(Signal *signal);

  void sendReadLocalSysfile(Signal *);
  void execREAD_LOCAL_SYSFILE_CONF(Signal *);
  bool is_multi_socket_setup_active(Uint32 node_id, bool locked);
  void complete_multi_trp_setup(Signal *, bool);
  void dec_get_num_multi_trps_sent(NodeId);
  void inc_get_num_multi_trps_sent(NodeId);
  void handle_graceful_shutdown(Signal*);
  void request_graceful_shutdown(Signal*);
  void send_stop_req(Signal*, NodeId, Uint32 requestInfo, Int32 apiTimeout);
  bool check_all_nodes_support_high_node_ids(Uint32 highest_node_id);
};
#undef JAM_FILE_ID

#endif
