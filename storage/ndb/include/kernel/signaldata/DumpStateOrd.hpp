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

#ifndef DUMP_STATE_ORD_HPP
#define DUMP_STATE_ORD_HPP

#include "SignalData.hpp"

#define JAM_FILE_ID 137

/**
 * DumpStateOrd is sent by the mgmtsrvr to CMVMI.
 * CMVMI the redirect the signal to all blocks.
 *
 * The implementation of the DumpStateOrd should dump state information
 * (typically using the infoEvent-function)
 */
class DumpStateOrd {
  /**
   * Sender/Reciver
   */
  friend class Cmvmi;

  /**
   * Sender(s)
   */
  friend class MgmtSrvr;

  /**
   * Reciver(s)
   */
  friend class Dbacc;
  friend class Dblqh;
  friend class Dbtup;
  friend class Dbtc;
  friend class Ndbcntr;
  friend class Qmgr;
  friend class Dbdih;
  friend class Dbdict;
  friend class Ndbfs;

 public:
  enum DumpStateType {
    /* any dumps above this value should go to one block only */
    OneBlockOnly = 100000,

    _BackupMin   = 100000,
    BackupStatus = 100000,
    BackupMinWriteSpeed32 = 100001,
    BackupMaxWriteSpeed32 = 100002,
    BackupMaxWriteSpeedOtherNodeRestart32 = 100003,
    BackupMinWriteSpeed64 = 100004,
    BackupMaxWriteSpeed64 = 100005,
    BackupMaxWriteSpeedOtherNodeRestart64 = 100006,
    BackupEncryptionRequired = 100007,
    BackupDumpLcpExtraDebug = 100008,
    _BackupMax = 100999,

    _TCMin       = 101000,
    TCSetSchedNumLqhKeyReqCount = 101000,
    TCSetSchedNumScanFragReqCount = 101001,
    TCSetLoadRefreshCount = 101002,
    _TCMax       = 101999,

    _LQHMin = 102000,
    LQHLogFileInitStatus = 102000,
    _LQHMax = 102999,

    _CMVMIMin = 103000,
    SetSchedulerResponsiveness = 103000,
    EnableEventLoggerDebug = 103001,
    DisableEventLoggerDebug = 103002,
    CmvmiRelayDumpStateOrd = 103003,
    CmvmiDummySignal = 103004,
    CmvmiSendDummySignal = 103005,
    CmvmiSetMaxSendDelay = 103006,
    CmvmiSetMinSendDelay = 103007, /* Deprecated */
    CmvmiSetMaxSendBufferSizeDelay = 103008, /* Deprecated */
    CmvmiSetMaxNumExtendedDelay = 103009,
    CmvmiSetExtendDelay = 103010,
    CmvmiSetMaxSignalsBeforeWakeupOther = 103011,
    CmvmiSetMaxSignalsBeforeWakeupTc = 103012,
    CmvmiSetMaxSignalsBeforeWakeupReceiver = 103013,
    CmvmiSetMaxSignalsBeforeFlushOther = 103014,
    CmvmiSetMaxSignalsBeforeFlushTc = 103015,
    CmvmiSetMaxSignalsBeforeFlushReceiver = 103016,
    // The signals a receive thread executes before it polls its
    // sockets.  RONDB-1124: only a build with DEBUG_SIGNAL_LOOP_TIME
    // (SignalLoopTime.hpp) takes a new value; a production binary keeps
    // what the node started with and says so in the node log.
    CmvmiSetMaxSignalsPerJBBReceive = 103017,
    CmvmiSetTcQueryThreadDistance = 103018,
    CmvmiSetRecvQueryThreadDistance = 103019,
    CmvmiSetRdmaLogLevel = 103020,

    _CMVMIMax = 103099,

    _THRMANMin = 104000,
    SetSchedulerSpinTimerAll = 104000,
    SetSchedulerSpinTimerThread = 104001,
    SetAllowedSpinOverhead = 104002,
    SetSpintimePerCall = 104003,
    EnableAdaptiveSpinning = 104004,
    // Every block thread leaves one emptied lc pool segment cached for
    // QUERY_MEMORY and TRANSACTION_MEMORY, so idle levels measured
    // afterwards include the cache (memory-leak tests)
    PrimeLcSegmentCache = 104005,
    // RONDB-1124: the parallel scans number THRMAN keeps from the CPU
    // usage of the block threads.  DUMP 104006 prints the CPU usage, the
    // level and the number in the node log; DUMP 104006 <0..3> also
    // forces that level, any other value goes back to the CPU usage
    ParallelScansLevel = 104006,
    // DUMP 104007 1 makes THRMAN print each change of that level in the
    // node log, with the CPU usage that caused it; DUMP 104007 0 stops
    // it.  For finding out how the level moves under a load; the level
    // can change every 100 ms, so it is off unless asked for
    ParallelScansLogChanges = 104007,
    _THRMANMax = 104999,

    _TRIXMin = 105000,
    EnableDebugInsertBuild = 105000,
    DisableDebugInsertBuild = 105001,
    _TRIXMax = 105999,

    // 1 QMGR Dump information about phase 1 variables
    // 13 CMVMI Dump signal counter
    // 13 NDBCNTR Dump start phase information
    // 13 NDBCNTR_REF  Dump start phase information
    CommitAckMarkersSize = 14, // TC+LQH Dump free size in commitAckMarkerP
    CommitAckMarkersDump = 15, // TC+LQH Dump info in commitAckMarkerPool
    DihDumpNodeRestartInfo = 16, // 16 DIH Dump node restart info
    DihDumpNodeStatusInfo = 17,     // 17 DIH Dump node status info
    DihPrintFragmentation = 18,     // 18 DIH Print fragmentation
    DihPrintOneFragmentation = 19,  // 18 DIH Print info about one fragmentation
    // 19 NDBFS Fipple with O_SYNC, O_CREATE etc.
    // 20-24 BACKUP
    NdbcntrTestStopOnError = 25,
    NdbcntrStopNodes = 70,
    NdbcntrStallStartPhase = 71,
    // Set RestartBarrierTimeout (ms) at runtime, arg 1 = new value
    NdbcntrSetRestartBarrierTimeout = 72,
    // 100-105 TUP and ACC
    // 200-240 UTIL
    // 300-305 TRIX
    QmgrErr935 = 935,
    QmgrSetNodeInactive = 936,
    // Test only: set the low 16 bits of one data node's dynamic ID.
    QmgrSetDynamicId = 937,
    NdbfsDumpFileStat = 400,
    NdbfsDumpAllFiles = 401,
    NdbfsDumpOpenFiles = 402,
    NdbfsDumpIdleFiles = 403,
    NdbfsDumpRequests = 406,
    CmvmiSchedulerExecutionTimer = 502,
    CmvmiRealtimeScheduler = 503,
    CmvmiExecuteLockCPU = 504,
    CmvmiMaintLockCPU = 505,
    CmvmiSchedulerSpinTimer = 506,
    // RONDB-1124: 507 [<signals>]: a round of a block thread goes on
    // with the signals the thread sent to itself (a CONTINUEB) until
    // it has executed this many signals, each look for such signals
    // counting as 2 (mt.cpp, run_own_signals).  75 unless set, which
    // is also the most; 0 turns it off.  A receive thread stops at
    // its own limit when that is lower (20 in a node with LDM
    // threads).  Without a value it prints the setting.  Only a build
    // with DEBUG_SIGNAL_LOOP_TIME (SignalLoopTime.hpp) takes a new
    // value: in a production binary it is a constant.
    CmvmiSchedulerOwnSignals = 507,
    TupSetTransientPoolMaxSize = 1214,
    TupResetTransientPoolMaxSize = 1215,
    // 1222-1225 DICT
    DictDumpLockQueue = 1228,
    DictDumpGetTabInfoQueue = 1229,
    DictDumpSchemaTransactions = 1230,
    LqhDumpAllDefinedTabs = 1332,
    LqhDumpNoLogPages = 1333,
    LqhDumpOneScanRec = 2300,
    LqhDumpAllScanRec = 2301,
    LqhDumpAllActiveScanRec = 2302,
    LqhDumpLcpState = 2303,
    LqhSystemError = 2304,
    LqhFailedHandlingGCP_SAVEREQ = 2305,
    LqhDumpAllTcRec = 2306,
    LqhDumpOneTcRec = 2307,
    // 2308 is used
    LqhDumpOneCopyTcRec = 2310,
    LqhErrorInsert5042 = 2315,
    LqhDumpPoolLevels = 2353,
    LqhReportCopyInfo = 2354,
    LqhKillAndSendToDead = 2355,
    LqhSetTransientPoolMaxSize = 2356,
    LqhResetTransientPoolMaxSize = 2357,
    LqhDumpOpRecLookup = 2358,
    LqhSkipTcNodeCheck = 2359,
    LqhRestoreTcNodeCheck = 2360,
    LqhDumpJoinAggStates = 2361,  // Verify all join agg states are released
    LqhDumpCteIterStates = 2362,  // Verify the CTE scan iterator pool is empty
    LqhDumpJoinAggIdentity = 2363,  // Verify identity table + park pool empty
    LqhDumpCteRedistPages = 2364,  // Verify all redistribution pages freed
    LqhDumpJoinAggParkStats = 2365,  // Report parks per GSN (test statistics)
    // 1 / 0: log every join aggregation's per-thread group tables at
    // COMPLETE and its merged table at CTE_READY (m3_run6_plan.md D2a)
    LqhJoinAggMemTrace = 2366,
    // GROUP BY table size hints (m3_run6_plan.md D1a): 0 = not applied
    // (still recorded), 1 = applied (the default), 2 = forget them all
    LqhGroupTableSizeHints = 2367,
    // 1 / 0: log node restart copy decisions on tables with character
    // keys and key errors 626/630 on any replica (debug and error insert
    // builds only, used by testNodeRestart -n InplaceCharPkChange*)
    LqhNrKeyDebug = 2368,
    // RONDB-1124: 2369 <ns>: the time a loop over the groups of an
    // aggregation or a CTE may execute before it takes a real-time
    // break, in nanoseconds of its own estimate (10000 unless set,
    // 2000 in a debug build, at least 1000; 1000000 is close to no
    // break).  For measuring what the breaks cost
    // (Dblqh::aggLoopBreakNs).  Without a value it prints the limit.
    // Only a build with DEBUG_SIGNAL_LOOP_TIME (SignalLoopTime.hpp)
    // takes a new value: in a production binary it is a constant.
    LqhAggLoopBreak = 2369,
    // RONDB-1124: print to the node log, and clear, the measured time of
    // the signals of the loops that take real-time breaks: the loops
    // over the groups of an aggregation or a CTE in DBLQH and the rows
    // of a CTE lookup batch reply in DBSPJ.  For each loop and thread:
    // signals, loops, time a signal and a loop, signals by time, and
    // the time from a CONTINUEB's sender to the CONTINUEB.  Measured
    // only when compiled with DEBUG_SIGNAL_LOOP_TIME
    // (SignalLoopTime.hpp), else it says so.
    LqhAggLoopTime = 2370,

    TupDumpOneScanRec = 2380,
    TupSaveCopyTupleCount = 2381,
    TupCheckCopyTupleCount = 2382,
    // RONDB-1056: log every live JIT-compiled interpreter program
    TupDumpJitPrograms = 2383,
    // <tableId>: crash when an insert or update leaves a row of this table
    // that is not what Hugo writes for its id and update count. No table
    // id: off. Debug and error insert builds only.
    TupHugoRowCheck = 2384,

    AccDumpOneScanRec = 2400,
    AccDumpAllScanRec = 2401,
    AccDumpAllActiveScanRec = 2402,
    AccDumpOneOperationRec = 2403,
    AccDumpNumOpRecs = 2404,
    AccDumpFreeOpRecs = 2405,
    AccDumpNotFreeOpRecs = 2406,
    AccSetTransientPoolMaxSize = 2407,
    AccResetTransientPoolMaxSize = 2408,
    AccDumpOneOpRecLocal = 2409,
    AccDumpOpPrecedingLocks = 2410,

    DumpPageMemory = 1000, // Acc & TUP
    DumpPageMemoryOnFail = 1001,
    TcDumpSetOfScanFragRec = 2500,
    TcDumpOneScanFragRec = 2501,
    TcDumpSetOfScanRec = 2502,
    TcDumpOneScanRec = 2504,
    TcDumpOneApiConnectRec = 2505,
    TcSetTransactionTimeout = 2507,
    TcSetApplTransactionTimeout = 2508,
    TcStartDumpIndexOpCount = 2512,
    TcDumpIndexOpCount = 2513,
    TcDumpApiConnectRecSummary = 2514,
    TcDumpSetOfApiConnectRec = 2515,
    TcDumpOneTcConnectRec = 2516,
    TcDumpSetOfTcConnectRec = 2517,
    TcDumpPoolLevels = 2555,
    TcSetTransientPoolMaxSize = 2556,
    TcResetTransientPoolMaxSize = 2557,
    TcSetTransErrorLogLevel = 2558,
    TcNdbInfoApiConnectRecFull = 2559,
    TcDumpJoinAggRecords = 2560,  // Verify join-agg records / scans released
    SpjDumpRequests = 2650,       // Verify DBSPJ request pools are empty
    /**
     * RONDB-1124: 2651 <0|1>. With 1 DBSPJ prints, when a request ends,
     * one line in the node log for each of its table scans: the batch it
     * had, the fragment requests and continuations it sent, its rounds
     * and rows, and what stopped the fragment scans that had more rows
     * (Dbspj::scanFrag_printBatchStats). With 0 it stops.
     */
    SpjBatchStats = 2651,
    /**
     * RONDB-1124: 2652 <0|1>. With 1, the default, DBSPJ chooses the
     * batch of a scan whose rows stay in the data node
     * (Dbspj::setLocalBatchSizes); with 0 it uses the batch the NDB API
     * sent. For the requests that start after the change.
     */
    SpjLocalBatchSize = 2652,
    CmvmiDumpConnections = 2600,
    CmvmiDumpLongSignalMemory = 2601,
    /**
     * Sets the type of restart when the child process crashes due to error
     * insert (see NdbRestartType).
     */
    CmvmiSetRestartOnErrorInsert = 2602,
    CmvmiTestLongSigWithDelay = 2603,
    CmvmiDumpSubscriptions = 2604, /* note: done to respective outfile
                                      to be able to debug if events
                                      for some reason does not end up
                                      in clusterlog */
    CmvmiTestLongSig = 2605,  /* Long signal testing trigger */
    DumpEventLog = 2606,

    CmvmiLongSignalMemorySnapshotStart = 2607,
    CmvmiLongSignalMemorySnapshot = 2608,
    CmvmiLongSignalMemorySnapshotCheck = 2609,
    CmvmiSetKillerWatchdog = 2610,
    CmvmiLongSignalMemorySnapshotCheck2 = 2611,

    CmvmiShowLongSignalOwnership = 2612, /* Show owners of LSM */

    CmvmiSetWatchdogInterval = 2613,     /* Set or reset interval */
    CmvmiSetErrorHandlingError = 2614,   /* Error insert for ErrorHandler */

    LCPContinue = 5900,
    // 7000 DIH
    // 7001 DIH
    // 7002 DIH
    // 7003 DIH
    // 7004 DIH
    // 7005 DIH
    // 7006 DIH
    // 7006 DIH
    // 7007 DIH
    // 7008 DIH
    // 7009 DIH
    // 7010 DIH
    // 7011 DIH
    // 7012 DIH
    DihDumpLCPState = 7013,
    DihDumpLCPMasterTakeOver = 7014,
    // 7015 DIH
    DihAllAllowNodeStart = 7016,
    DihMinTimeBetweenLCP = 7017,
    DihMaxTimeBetweenLCP = 7018,
    // Check if blocks are done with handling the failure of another node.
    LogNodeFailProgress = 7019,  // Sent to multiple block types
    // 7020
    // 7021
    // 7022
    // 7023
    /*
      Checks whether add frag failure was cleaned up.
      Should NOT be used while commands involving addFragReq
      are being performed.
      NB: This value is only intended for use in test cases. If used
      interactively, it is likely to crash the node. It should therefore
      *not* be described in end-user documentation.
    */
    DihAddFragFailCleanedUp = 7024,
    /**
     * Allows GCP stop thresholds to be set
     */
    DihSetGcpStopVals = 7026,
    DihStallLcpStart = 7027,
    DihDumpPageRecInfo = 7032,
    DihFragmentsPerNode = 7033,
    DihDisplayPauseState = 7034,
    // 7035 DIH Dump graceful stop permission state (master and proxy)
    DihDumpStopPermInfo = 7035,
    EnableUndoDelayDataWrite = 7080, // DIH+ACC+TUP
    DihSetTimeBetweenGcp = 7090,
    DihStartLcpImmediately = 7099,
    DihSaveGcpCommitLag = 7100,
    DihCheckGcpCommitLag = 7101,
    // 8000 Suma
    // 12000 Tux
    TuxLogToFile = 12001,
    TuxSetLogFlags = 12002,
    TuxMetaDataJunk = 12009,
    TuxSetTransientPoolMaxSize = 12010,
    TuxResetTransientPoolMaxSize = 12011,

    DumpTsman = 9800,

    DumpLgman = 10000,
    LgmanDumpUndoStateClusterLog = 10001,
    LgmanDumpUndoStateLocalLog = 10002,
    LgmanCheckCallbacksClear = 10003,

    DumpPgman = 11000,
    DumpBackup = 13000,
    DumpBackupSetCompressed = 13001,
    DumpBackupSetCompressedLCP = 13002,
    BackupErrorInsert = 13003,

    DumpDbinfo = 14000,
    DbinfoListTables = 14001,
    DbinfoListColumns = 14002,
    DbinfoScanTable = 14003,

    /* RONDB-1062: runtime enable/disable of proactive deadlock discovery.
     * "ALL DUMP 16000 1" enables it, "ALL DUMP 16000 0" disables it.  Handled
     * by both DBTC and DBACC (it is < OneBlockOnly so CMVMI fans it out to all
     * blocks).  Overrides the EnableProactiveDeadlockDetection config at
     * runtime until the next node (re)start. */
    DeadlockDetection = 16000,

    SchemaResourceSnapshot = 4000, // Save resource consumption
    SchemaResourceCheckLeak = 4001, // check same as snapshot

    TcResourceSnapshot = 2553,
    TcResourceCheckLeak = 2554,

    RestoreRates = 30000
  };

 public:
  Uint32 args[25];          // Generic argument
};

#undef JAM_FILE_ID

#endif
