/*
   Copyright (c) 2003, 2026, Oracle and/or its affiliates.
   Copyright (c) 2022, 2026, Hopsworks and/or its affiliates.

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

#ifndef NDBCNTR_H
#define NDBCNTR_H

#include <ndb_limits.h>
#include <SimulatedBlock.hpp>
#include <pc.hpp>
#include <signaldata/CheckNodeGroups.hpp>
#include <signaldata/CntrStart.hpp>
#include <signaldata/DictTabInfo.hpp>
#include <signaldata/LocalSysfile.hpp>
#include <signaldata/RedoStateRep.hpp>
#include <signaldata/ResumeReq.hpp>
#include <signaldata/StopReq.hpp>

#include <NdbTick.h>
#include <NodeStartLog.hpp>
#include <NodeState.hpp>

#define JAM_FILE_ID 457

#ifdef NDBCNTR_C
/*
2.1 GLOBAL SYMBOLS
------------------
*/
/*
2.2 LOCAL SYMBOLS
-----------------
*/
#define ZNO_NDB_BLOCKS 6           /* ACC, DICT, DIH, LQH, TC, TUP         */

#define ZNOT_AVAILABLE 913

//------- OTHERS ---------------------------------------------
#define ZSTARTUP  1
#define ZSHUTDOWN 2
#define ZBLOCK_STTOR 3

#define ZSIZE_NDB_BLOCKS_REC 16 /* MAX BLOCKS IN NDB                    */
#define ZSTART_PHASE_1 1
#define ZSTART_PHASE_2 2
#define ZSTART_PHASE_3 3
#define ZSTART_PHASE_4 4
#define ZSTART_PHASE_5 5
#define ZSTART_PHASE_6 6
#define ZSTART_PHASE_7 7
#define ZSTART_PHASE_8 8
#define ZSTART_PHASE_9 9
#define ZSTART_PHASE_110 (NodeState::RESTART_BARRIER_START_PHASE)
#define ZSTART_PHASE_END 255
#endif

class Ndbcntr : public SimulatedBlock {
 public:
  // Records

  /* FSREADREQ FSWRITEREQ         */
  /**
 * 2.3 RECORDS AND FILESIZES
 * ------------------------------------------------------------
 */

  struct StartRecord {
    StartRecord() {}
    NDB_TICKS m_startTime;
    
    void reset();
    NdbNodeBitmask m_starting;
    NdbNodeBitmask m_waiting;
    // == (m_withLog | m_withoutLog | m_withLogNotRestorable | m_waitTO)
    NdbNodeBitmask m_withLog;
    NdbNodeBitmask m_withLogNotRestorable;
    NdbNodeBitmask m_withoutLog;
    NdbNodeBitmask m_waitTO;
    Uint32 m_lastGci;
    Uint32 m_lastGciNodeId;
    Uint32 m_lastLcpId;

    // Timeouts in ms since 'm_startTime' 
    Uint64 m_startPartialTimeout;  // UNUSED!
    Uint64 m_startPartitionedTimeout;
    Uint64 m_startFailureTimeout;
    struct {
      Uint32 m_nodeId;
      Uint32 m_lastGci;
    } m_logNodes[ABS_MAX_NDB_NODES];
    Uint32 m_logNodesCount;

    Uint32 m_wait_sp[ABS_MAX_NDB_NODES];
  } c_start;

  struct LocalSysfile {
    LocalSysfile() {}
    Uint32 m_data[128];
    Uint32 m_file_pointer;
    Uint32 m_sender_data;
    Uint32 m_sender_ref;
    bool m_initial_read_done;
    bool m_last_write_done;
    bool m_initial_write_local_sysfile_ongoing;
    static constexpr Uint32 FILE_ID = 0;
    enum {
      NOT_USED = 0,
      OPEN_READ_FILE_0 = 1,
      OPEN_READ_FILE_1 = 2,
      READ_FILE_0 = 3,
      READ_FILE_1 = 4,
      CLOSE_READ_FILE = 5,
      CLOSE_READ_REF_0 = 6,
      CLOSE_READ_REF_1 = 7,
      OPEN_WRITE_FILE_0 = 8,
      OPEN_WRITE_FILE_1 = 9,
      WRITE_FILE_0 = 10,
      WRITE_FILE_1 = 11,
      CLOSE_WRITE_FILE_0 = 12,
      CLOSE_WRITE_FILE_1 = 13
    } m_state;
    Uint32 m_restorable_flag;
    Uint32 m_max_restorable_gci;
  } c_local_sysfile;

  struct SecretsFileOperationRecord {
    SecretsFileOperationRecord() {}
    Uint32 m_data[128];
    Uint32 m_file_pointer;
    Uint32 m_sender_data;
    Uint32 m_sender_ref;
    static constexpr Uint32 FILE_ID = 1;
    enum {
      NOT_USED = 0,
      OPEN_READ_FILE_0 = 1,
      READ_FILE_0 = 2,
      CLOSE_READ_FILE_0 = 3,
      OPEN_WRITE_FILE_0 = 4,
      WRITE_FILE_0 = 5,
      CLOSE_WRITE_FILE_0 = 6,
      CHECK_MISSING_0 = 7,
      WAITING = 8
    } m_state;
  } c_secretsfile;
  
  static constexpr Uint32 c_nodeMasterKeyLength = 32;
  bool c_encrypted_filesystem;

  struct NdbBlocksRec {
    BlockReference blockref;
  }; /* p2c: size = 2 bytes */
  
  typedef Ptr<NdbBlocksRec> NdbBlocksRecPtr;

  /**
   * Ndbcntr creates and initializes system tables on initial system start.
   * The tables are defined in static structs in NdbcntrSysTable.cpp.
   */
  struct SysColumn {
    unsigned pos;
    const char *name;
    // DictTabInfo
    DictTabInfo::ExtType type;
    Uint32 length;
    bool keyFlag;
    bool nullable;
  };
  struct SysTable {
    const char *name;
    unsigned columnCount;
    const SysColumn *columnList;
    // DictTabInfo
    DictTabInfo::TableType tableType;
    DictTabInfo::FragmentType fragmentType;
    bool tableLoggedFlag;
    // saved table id
    mutable Uint32 tableId;
    mutable Uint32 tableVersion;
  };
  struct SysIndex {
    const char *name;
    const SysTable *primaryTable;
    Uint32 columnCount;
    Uint32 columnList[4];
    // DictTabInfo
    DictTabInfo::TableType indexType;
    DictTabInfo::FragmentType fragmentType;
    bool indexLoggedFlag;
    // saved index table id
    mutable Uint32 indexId;
  };
  static const SysTable *g_sysTableList[];
  static const unsigned g_sysTableCount;
  // the system tables
  static const SysTable g_sysTable_SYSTAB_0;
  static SysTable g_sysTable_NDBEVENTS_0;
  // schema trans
  Uint32 c_schemaTransId;
  Uint32 c_schemaTransKey;
  // intersignal transient store of: hash_map, logfilegroup, tablesspace
  Uint32 c_objectId; 
  Uint32 c_objectVersion;

 public:
  Ndbcntr(Block_context &);
  ~Ndbcntr() override;

 private:
  BLOCK_DEFINES(Ndbcntr);

  // Transit signals
  void execAPI_START_REP(Signal *);
  void execCONTINUEB(Signal *signal);
  void execREAD_NODESCONF(Signal *signal);
  void execREAD_NODESREF(Signal *signal);
  void execCM_ADD_REP(Signal *signal);
  void execCNTR_START_REQ(Signal *signal);
  void execCNTR_START_REF(Signal *signal);
  void execCNTR_START_CONF(Signal *signal);
  void execCNTR_START_REP(Signal *signal);
  void execCNTR_WAITREP(Signal *signal);
  void execNODE_FAILREP(Signal *signal);
  void execSYSTEM_ERROR(Signal *signal);

  void execSTART_PERMREP(Signal *);

  // Received signals
  void execDUMP_STATE_ORD(Signal *signal);
  void execREAD_CONFIG_REQ(Signal *signal);
  void execSTTOR(Signal *signal);
  void execGETGCICONF(Signal *signal);
  void execDIH_RESTARTCONF(Signal *signal);
  void execDIH_RESTARTREF(Signal *signal);
  void execSET_UP_MULTI_TRP_CONF(Signal *);
  void execSCHEMA_TRANS_BEGIN_CONF(Signal *signal);
  void execSCHEMA_TRANS_BEGIN_REF(Signal *signal);
  void execSCHEMA_TRANS_END_CONF(Signal *signal);
  void execSCHEMA_TRANS_END_REF(Signal *signal);
  void execCREATE_TABLE_REF(Signal *signal);
  void execCREATE_TABLE_CONF(Signal *signal);
  void execCREATE_HASH_MAP_REF(Signal *signal);
  void execCREATE_HASH_MAP_CONF(Signal *signal);
  void execCREATE_FILEGROUP_REF(Signal *signal);
  void execCREATE_FILEGROUP_CONF(Signal *signal);
  void execCREATE_FILE_REF(Signal *signal);
  void execCREATE_FILE_CONF(Signal *signal);
  void execNDB_STTORRY(Signal *signal);
  void execNDB_STARTCONF(Signal *signal);
  void execREAD_NODESREQ(Signal *signal);
  void execNDB_STARTREF(Signal *signal);

  void execSTOP_PERM_REF(Signal *signal);
  void execSTOP_PERM_CONF(Signal *signal);

  /**
   * Ask DIH for permission to stop gracefully, and hand the permission
   * back when the stop is abandoned (RONDB-1096).
   */
  void request_stop_permission(Signal *signal);
  void release_stop_permission(Signal *signal);
  bool use_early_stop_permission() const;

  void execSTOP_ME_REF(Signal *signal);
  void execSTOP_ME_CONF(Signal *signal);
  
  void execWAIT_GCP_REF(Signal *signal);
  void execWAIT_GCP_CONF(Signal *signal);

  void execREDO_STATE_REP(Signal *signal);

  void execSTOP_REQ(Signal *signal);
  void execSTOP_CONF(Signal *signal);
  void execRESUME_REQ(Signal *signal);

  void execCHANGE_NODE_STATE_CONF(Signal *signal);

  void execABORT_ALL_REF(Signal *signal);
  void execABORT_ALL_CONF(Signal *signal);

  // Statement blocks
  void beginSchemaTransLab(Signal *signal);
  void endSchemaTransLab(Signal *signal);
  void sendCreateTabReq(Signal *signal, const char *buffer, Uint32 bufLen);
  void initData(Signal *signal);
  void resetStartVariables(Signal *signal);
  void sendCntrStartReq(Signal *signal);
  void sendCntrStartRef(Signal *, Uint32 nodeId, CntrStartRef::ErrorCode);
  void sendNdbSttor(Signal *signal);
  void sendSttorry(Signal *signal, Uint32 delayed = 0);

  bool trySystemRestart(Signal *signal);
  void startWaitingNodes(Signal *signal);
  CheckNodeGroups::Output checkNodeGroups(Signal *, const NdbNodeBitmask &);
  
  // Generated statement blocks
  [[noreturn]] void systemErrorLab(Signal *signal, int line);

  void createHashMap(Signal *, Uint32 index);
  void createSystableLab(Signal *signal, unsigned index);
  void createDDObjects(Signal *, unsigned index);

  void startPhase1Lab(Signal *signal);
  void startPhase2Lab(Signal *signal);
  void startPhase3Lab(Signal *signal);
  void startPhase4Lab(Signal *signal);
  void startPhase5Lab(Signal *signal);
  // jump 2 to resync phase counters
  void startPhase8Lab(Signal *signal);
  void startPhase9Lab(Signal *signal);
  void ph2ALab(Signal *signal);
  void ph2CLab(Signal *signal);
  void ph2ELab(Signal *signal);
  void ph2FLab(Signal *signal);
  void ph2GLab(Signal *signal);
  void ph3ALab(Signal *signal);
  void ph4ALab(Signal *signal);
  void ph4BLab(Signal *signal);
  void ph4CLab(Signal *signal);
  void ph5ALab(Signal *signal);
  void ph6ALab(Signal *signal);
  void ph6BLab(Signal *signal);
  void ph7ALab(Signal *signal);
  void ph8ALab(Signal *signal);

  void waitpoint41Lab(Signal *signal);
  void waitpoint51Lab(Signal *signal);
  void waitpoint52Lab(Signal *signal);
  void waitpoint61Lab(Signal *signal);
  void waitpoint71Lab(Signal *signal);
  void waitpoint42To(Signal *signal);

  /**
   * Wait before starting sp
   *   so that all nodes in cluster is waiting for >= sp
   */
  bool wait_sp(Signal *, Uint32 sp);
  void wait_sp_rep(Signal *);

  /**
   * Restart barrier in start phase 110 (RONDB-1096): a node restart
   * parks fully recovered, before reporting started, until all
   * concurrently restarting nodes have completed their recovery.
   * The barrier release is coordinated by the NDBCNTR master.
   */
  void handle_start_phase_110(Signal *);
  void restart_barrier_rep(Signal *);
  void check_restart_barrier(Signal *);
  void leave_restart_barrier(Signal *, const char *reason);

  void execSTART_COPYREF(Signal *);
  void execSTART_COPYCONF(Signal *);

  void execCREATE_NODEGROUP_IMPL_REQ(Signal *);
  void execDROP_NODEGROUP_IMPL_REQ(Signal *);

  /* Local Sysfile stuff */
  void execREAD_LOCAL_SYSFILE_REQ(Signal *);
  void execWRITE_LOCAL_SYSFILE_REQ(Signal *);
  void execREAD_LOCAL_SYSFILE_CONF(Signal *);
  void execWRITE_LOCAL_SYSFILE_CONF(Signal *);
  void execFSOPENREF(Signal *);
  void execFSOPENCONF(Signal *);
  void execFSREADREF(Signal *);
  void execFSREADCONF(Signal *);
  void execFSWRITECONF(Signal *);
  void execFSWRITEREF(Signal *);
  void execFSAPPENDREF(Signal *);
  void execFSAPPENDCONF(Signal *);
  void execFSCLOSEREF(Signal *);
  void execFSCLOSECONF(Signal *);

  void sendReadLocalSysfile(Signal *signal);
  void sendWriteLocalSysfile_initial(Signal *signal);
  void update_withLog();

  void alloc_local_bat();

  void init_local_sysfile();
  void init_local_sysfile_vars();
  void open_local_sysfile(Signal *, Uint32, bool);
  void read_local_sysfile(Signal *);
  void read_local_sysfile_data(Signal *);
  void write_local_sysfile(Signal *);
  void handle_read_refuse(Signal *);
  void close_local_sysfile(Signal *);
  void sendReadLocalSysfileConf(Signal *, BlockReference, Uint32);
  void sendWriteLocalSysfileConf(Signal *);

  void updateNodeState(Signal *signal, const NodeState &newState) const;
  void getNodeGroup(Signal *signal);

  void send_node_started_rep(Signal *signal);

  /* Secrets file stuff */

  void init_secretsfile();
  void init_secretsfile_vars();
  void create_secrets_file(Signal *signal);
  void open_secretsfile(Signal *signal, Uint32 secretsfile_num,
                        bool open_for_read, bool check_file_exists);
  void write_secretsfile(Signal *signal);
  void read_secretsfile(Signal *signal);
  void read_secretsfile_data(Signal *signal);
  void close_secretsfile(Signal *signal);

  // Initialisation
  void initData();
  void initRecords();

  // Variables
  /**------------------------------------------------------------------------
   * CONTAIN INFO ABOUT ALL NODES IN CLUSTER. NODE_PTR ARE USED AS NODE NUMBER
   * IF THE STATE ARE ZDELETE THEN THE NODE DOESN'T EXIST. NODES ARE ALLOWED 
   * TO REGISTER (ZADD) DURING RESTART.
   *------------------------------------------------------------------------*/
  NdbBlocksRec *ndbBlocksRec;

  /*
    2.4 COMMON STORED VARIABLES
  */
  UintR cnoWaitrep6;
  UintR cnoWaitrep7;
  UintR ctcReqInfo;

  Uint8 cstartPhase;
  Uint16 cinternalStartphase;

  bool m_cntr_start_conf;
  Uint16 cmasterNodeId;
  Uint16 cndbBlocksCount;
  Uint16 cnoStartNodes;
  UintR cnoWaitrep;
  NodeState::StartType ctypeOfStart;
  NodeState::StartType cdihStartType;
  Uint16 cdynamicNodeId;

  Uint32 c_fsRemoveCount;
  Uint32 c_nodeGroup;
  void clearFilesystem(Signal *signal);
  void execFSREMOVECONF(Signal *signal);

  NdbNodeBitmask c_allDefinedNodes;
  NdbNodeBitmask c_clusterNodes; // All members of qmgr cluster
  /**
   * c_cntr_startedNodeSet contains the nodes that have been allowed
   * to start in CNTR_START_CONF. This is establised in phase 2 of the
   * start.
   *
   * c_startedNodeSet contains the nodes that have completed the
   * start and passed all start phases.
   */
  NdbNodeBitmask c_cntr_startedNodeSet;
  NdbNodeBitmask c_startedNodeSet;

  /**
   * c_recoveredNodeSet contains the nodes that have reported reaching
   * the restart barrier in start phase 110, i.e. nodes that have
   * completed the database recovery of a node restart but have not
   * necessarily completed the start yet (RONDB-1096). Bits are cleared
   * when a node fails or begins a new restart. The set is maintained
   * on all nodes so that a new master taking over has the reports of
   * all barrier waiters without any re-registration.
   */
  NdbNodeBitmask c_recoveredNodeSet;
  bool m_restart_barrier_waiting;
  NDB_TICKS m_restart_barrier_entry_time;
  Uint32 c_restart_barrier_timeout_ms;

  /**
   * GracefulShutdownTimeout, the longest a graceful stop may be delayed
   * by the cluster before it is given up. 0 = wait forever. QMGR uses
   * the same parameter to escalate a SIGTERM initiated stop into an
   * immediate stop; here it bounds the wait for stop permission so that
   * a stop requested over the MGM API cannot wait forever either.
   */
  Uint32 c_graceful_stop_timeout_ms;

  /**
   * [NODE-START] uniform start-step logging, see vm/NodeStartLog.hpp.
   * The admission timer covers step 3 (waiting for the NDBCNTR master
   * to grant our start in CNTR_START_CONF), c_nsl_start_ticks anchors
   * the total elapsed time reported when the node has started,
   * c_nsl_activate_start the step 14 (activate) elapsed time: from
   * NDB start phase 6 to the end of start phase 100 (Missra).
   */
  NodeStartLogTimer c_nsl_admission_timer;
  bool c_nsl_waiting_admission;
  NDB_TICKS c_nsl_start_ticks;
  NDB_TICKS c_nsl_activate_start;
  NDB_TICKS c_nsl_wait_lcp_start; /* non-master IS/SR: step 13 started at wp 5.2 */
  NDB_TICKS c_nsl_read_config_start; /* step 1 sub-step 4 started (Missra START_ORD) */
  NodeStartLogTimer c_nsl_barrier_timer;

  /**
   * [NODE-START] heartbeat for the cluster-wide wait points of an
   * initial or system restart, where this node is parked in NDBCNTR
   * until the master or every node has reached a point: the start
   * phase barrier (wait_sp), wait points 4.1, 5.2, 6.1 and 7.1 on a
   * non-master, and the master's waits for the 5.2, 6.1 and 7.1
   * reports. Reported from the ZSTARTUP tick, see nsl_report_park().
   */
  enum NslPark {
    NSL_PARK_NONE = 0,
    NSL_PARK_WAIT_SP = 1,
    NSL_PARK_WP_4_1 = 2,
    NSL_PARK_WP_5_2 = 3,
    NSL_PARK_WP_6_1 = 4,
    NSL_PARK_WP_7_1 = 5,
    NSL_PARK_MASTER_5_2 = 6,
    NSL_PARK_MASTER_6_1 = 7,
    NSL_PARK_MASTER_7_1 = 8
  };
  Uint32 c_nsl_park;
  Uint32 c_nsl_park_sp;
  NodeStartLogTimer c_nsl_park_timer;
  void nsl_register_hooks(); /* GlobalData::theNodeStartLogHooks */
  void nsl_park(Uint32 park, Uint32 sp = 0);
  void nsl_unpark();
  void nsl_report_park();
 public:
  /**
   * [NODE-START] step 12 sub-step 3 (read by DBDIH in the same thread):
   * the state of the local-checkpoint barrier that precedes the REDO
   * logging of the copied fragments, see nsl_cntr_local_lcp_barrier() in
   * vm/NodeStartLog.hpp.
   */
  Uint32 nsl_local_lcp_barrier(Uint32 &ldms_done, Uint32 &ldms,
                               Uint32 &gci_needed, Uint32 &gci_done) const;
  struct StopRecord {
  public:
    StopRecord(Ndbcntr &_cntr) : cntr(_cntr) {
      stopReq.senderRef = 0;
      m_stop_perm = SP_NONE;
      m_stop_perm_polling = false;
      m_stop_perm_request_id = 0;
      m_stop_perm_ref_logged = false;
    }

    Ndbcntr &cntr;
    StopReq stopReq;          // Signal data
    NDB_TICKS stopInitiatedTime; // When was the stop initiated

    /**
     * Graceful stop permission state (RONDB-1096). In either non-NONE
     * state the permission must be handed back with STOP_PERM_REL if the
     * stop is abandoned, otherwise the master keeps this node in
     * c_stopPermMaster.stoppingNodes until it fails, which blocks every
     * later graceful stop in the cluster.
     */
    enum StopPermState {
      SP_NONE = 0,      // No permission asked for
      SP_REQUESTED = 1, // STOP_PERM_REQ outstanding, or being retried
      SP_GRANTED = 2    // STOP_PERM_CONF received, permission held
    } m_stop_perm;

    /**
     * True while the ZSHUTDOWN CONTINUEB is policing the wait for stop
     * permission from SL_STARTED. Exactly one CONTINUEB chain must be in
     * flight, so whoever leaves SL_STARTED takes the chain over rather
     * than starting a second one.
     */
    bool m_stop_perm_polling;

    /**
     * Sent as senderData in STOP_PERM_REQ, a new one for each stop attempt.
     * When a stop is given up, its last request may still wait in the delay
     * queue. If a new stop begins before that one is answered, the refusal
     * of the old request must not be taken for one of the new stop.
     */
    Uint32 m_stop_perm_request_id;

    /**
     * A refusal is retried every 100 ms, so only the first one of a stop
     * attempt is logged; the retries themselves say nothing new.
     */
    bool m_stop_perm_ref_logged;

    bool checkNodeFail(Signal *signal);
    void checkTimeout(Signal *signal);
    void checkStopPermTimeout(Signal *signal);
    void checkApiTimeout(Signal *signal);
    void checkTcTimeout(Signal *signal);
    void checkLqhTimeout_1(Signal *signal);
    void checkLqhTimeout_2(Signal *signal);
    
    BlockNumber number() const { return cntr.number(); }
    EmulatedJamBuffer *jamBuffer() const { return cntr.jamBuffer(); }
    [[noreturn]] void progError(int line, int cause, const char *extra,
                                const char *check) {
      cntr.progError(line, cause, extra, check);
    }

    enum StopNodesStep {
      SR_BLOCK_GCP_START_GCP = 0,
      SR_WAIT_COMPLETE_GCP = 1,
      SR_UNBLOCK_GCP_START_GCP = 2,
      SR_QMGR_STOP_REQ = 3,
      SR_WAIT_NODE_FAILURES = 4,
      SR_CLUSTER_SHUTDOWN = 12
    } m_state;
    SignalCounter m_stop_req_counter;
  };
  bool is_node_started(NodeId);
  bool is_node_starting(NodeId);
  bool is_node_restarting(NodeId);

  /**
   * Is any node restart still below the restart barrier in start
   * phase 110, i.e. actively recovering and not yet able to survive
   * the stop of another node. Nodes queued waiting to start are not
   * counted (RONDB-1096).
   */
  bool is_any_node_below_restart_barrier();

  /**
   * Can this node, which is started, begin a graceful stop right now? QMGR
   * asks when the node has got SIGTERM, before it sends STOP_REQ, and asks
   * again later if it cannot. STOP_REQ itself is no way to find out: it
   * asks the master for stop permission. While that is held no other node
   * can stop and no starting node is included in the cluster, not even the
   * one that this node may be waiting for.
   */
  enum GracefulStopState {
    GSS_POSSIBLE = 0,
    GSS_IN_PROGRESS = 1,     // A stop is under way, whoever asked for it
    GSS_NODE_STARTING = 2,   // Master, and another data node is starting
    GSS_NODE_GROUP_LOST = 3, // The last started node of its node group
    GSS_ONLY_REPLICA = 4     // The only node of its node group, the
                             // cluster can only stop as a whole
  };
  GracefulStopState get_graceful_stop_state(Signal *signal);

 private:
  bool node_groups_survive(Signal *signal, const NdbNodeBitmask &nodes);
  static bool restart_after_stop(Uint32 requestInfo);

  /**
   * The current data-node members that do not support the restart
   * barrier protocol (RONDB-1096). Non-empty in a mixed-version
   * cluster, typically during a rolling upgrade from a pre-barrier
   * release.
   */
  void get_barrier_incapable_nodes(NdbNodeBitmask &incapable);

  bool is_nodegroup_starting(Signal *, NodeId);
  void get_node_group_mask(Signal *, NodeId, NdbNodeBitmask &);

  StopRecord c_stopRec;
  friend struct StopRecord;

  struct Missra {
    Missra(Ndbcntr &ref) : cntr(ref) {}

    Uint32 currentBlockIndex;
    Uint32 currentStartPhase;

    void execSTART_ORD(Signal *signal);
    void execSTTORRY(Signal *signal);
    void sendNextSTTOR(Signal *signal);
    void execREAD_CONFIG_CONF(Signal *signal);
    void sendNextREAD_CONFIG_REQ(Signal *signal);
    
    BlockNumber number() const { return cntr.number(); }
    EmulatedJamBuffer *jamBuffer() const { return cntr.jamBuffer(); }
    [[noreturn]] void progError(int line, int cause, const char *extra,
                                const char *check) {
      cntr.progError(line, cause, extra, check);
    }
    Ndbcntr &cntr;
  };

  Missra c_missra;
  friend struct Missra;

  void execSTTORRY(Signal *signal);
  void execSTART_ORD(Signal *signal);
  void execREAD_CONFIG_CONF(Signal *);

  void send_restorable_gci_rep_to_backup(Signal *, Uint32);

  bool m_received_wait_all;
  bool m_any_lcp_started;
  bool m_initial_local_lcp_started;
  bool m_local_lcp_started;
  bool m_local_lcp_completed;
  bool m_full_local_lcp_started;
  bool m_distributed_lcp_started;
  bool m_first_distributed_lcp_started;
  bool m_ready_to_cut_log_tail;
  bool m_wait_cut_undo_log_tail;
  bool m_copy_fragment_in_progress;
  Uint32 m_distributed_lcp_id;
  Uint32 m_set_local_lcp_id_reqs;
  Uint32 m_outstanding_wait_lcp;
  Uint32 m_outstanding_wait_cut_redo_log_tail;
  Uint32 m_max_gci_in_lcp;
  Uint32 m_max_keep_gci;
  Uint32 m_max_completed_gci;

  Uint32 m_lcp_id;
  Uint32 m_local_lcp_id;
  RedoStateRep::RedoAlertState m_global_redo_alert_state;
  RedoStateRep::RedoAlertState m_node_redo_alert_state;
  RedoStateRep::RedoAlertState m_redo_alert_state[MAX_NDBMT_LQH_WORKERS];

  RedoStateRep::RedoAlertState get_node_redo_alert_state();
  Uint32 send_to_all_lqh(Signal *, Uint32 gsn, Uint32 sig_len);
  Uint32 send_to_all_backup(Signal *, Uint32 gsn, Uint32 sig_len);
  void send_cut_log_tail(Signal *);
  void check_cut_log_tail_completed(Signal *);
  bool is_ready_to_cut_log_tail();
  void sendWAIT_ALL_COMPLETE_LCP_CONF(Signal *);
  void sendLCP_ALL_COMPLETE_CONF(Signal *);
  void sendSTART_FULL_LOCAL_LCP_ORD(Signal *);
  void sendSTART_LOCAL_LCP_ORD(Signal *);
  void sendSET_LOCAL_LCP_ID_CONF(Signal *);
  void sendWriteLocalSysfile_startLcp(Signal *, Uint32);
  void write_local_sysfile_start_lcp_done(Signal *);
  const char *get_restorable_flag_string(Uint32);

  void execCOPY_FRAG_IN_PROGRESS_REP(Signal *);
  void execCOPY_FRAG_NOT_IN_PROGRESS_REP(Signal *);
  void execUNDO_LOG_LEVEL_REP(Signal *);
  void execSTART_LOCAL_LCP_ORD(Signal *);
  void execSET_LOCAL_LCP_ID_REQ(Signal *);
  void execWAIT_ALL_COMPLETE_LCP_REQ(Signal *);
  void execWAIT_COMPLETE_LCP_CONF(Signal *);

  void execSTART_DISTRIBUTED_LCP_ORD(Signal *);
  void execLCP_ALL_COMPLETE_REQ(Signal *);

  void execCUT_UNDO_LOG_TAIL_CONF(Signal *);
  void execCUT_REDO_LOG_TAIL_CONF(Signal *);

  void execRESTORABLE_GCI_REP(Signal *);
};

#undef JAM_FILE_ID

#endif
