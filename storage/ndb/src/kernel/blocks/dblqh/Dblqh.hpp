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

#ifndef DBLQH_H
#define DBLQH_H

#include <Intrusive64List.hpp>
#include <RWPool64.hpp>
#include "ArrayPool.hpp"
#include <DL64HashTable.hpp>
#include <NdbCondition.h>
#include <NdbTick.h>
#include <NodeStartLog.hpp>
#include <ndb_limits.h>
#include <ndb_version.h>
#include <DLHashTable.hpp>
#include <IntrusiveList.hpp>
#include <SectionReader.hpp>
#include <SimulatedBlock.hpp>
#include <atomic>
#include <pc.hpp>
#include "ArrayPool.hpp"

#include <NodeBitmask.hpp>
#include <signaldata/AlterDb.hpp>
#include <signaldata/CreateDb.hpp>
#include <signaldata/DropDb.hpp>
#include <signaldata/CopyActive.hpp>
#include <signaldata/CopyFrag.hpp>
#include <signaldata/CreateTab.hpp>
#include <signaldata/CteLookup.hpp>
#include <signaldata/CteScan.hpp>
#include <signaldata/DropTab.hpp>
#include <signaldata/FsOpenReq.hpp>
#include <signaldata/LCP.hpp>
#include <signaldata/LqhFrag.hpp>
#include <signaldata/LqhKey.hpp>
#include <signaldata/LqhTransConf.hpp>
#include <signaldata/NodeRecoveryStatusRep.hpp>
#include "NdbAggregationCommon.hpp"
#include "kernel/DblqhState.hpp"

// primary key is stored in TUP
#include "../dbacc/Dbacc.hpp"
#include "../dbtup/Dbtup.hpp"
#include "../restore.hpp"

#include "TransientPool.hpp"
#include "TransientSlotPool.hpp"

class Backup;
class Dbacc;
class Dbtup;
class Dbtux;
class Lgman;
class VecSearchInterpreter;

class FsReadWriteReq;

#define JAM_FILE_ID 450

#undef DEBUG_USAGE_COUNT
//#define DEBUG_USAGE_COUNT 1

/*
 * PA related
 * Turn on the DEBUG_PA
 * to trace lqh behaviors on table PA_TABLE_ID partition PA_PART_ID
 */
#undef DEBUG_PA
// #define DEBUG_PA 1

#define PA_TABLE_ID 17
#define PA_PART_ID 0

#ifdef DEBUG_PA

#define PA_NEED_PRINT(is_pa, table_id, part_id) \
  ((is_pa) && ((table_id) == PA_TABLE_ID) && ((part_id) == PA_PART_ID))

#define PA_RONDB_TRACE(is_pa, table_id, part_id, format, ...) \
  do { \
    if (PA_NEED_PRINT(is_pa, table_id, part_id)) { \
      g_eventLogger->info("[PA_RONDB_TRACE] " format, ##__VA_ARGS__); \
    } \
  } while (0)

#define PA_RONDB_TRACE_2(print, format, ...) \
  do { \
    if (print) { \
      g_eventLogger->info("[PA_RONDB_TRACE] " format, ##__VA_ARGS__); \
    } \
  } while (0)

#define VS_NEED_PRINT(scanPtr) \
  ((scanPtr != nullptr) && (scanPtr->m_vs_interpreter != nullptr) && \
   (scanPtr->m_vs_interpreter->table_id() == PA_TABLE_ID) && \
   (scanPtr->m_vs_interpreter->frag_id() == PA_PART_ID))

#define VS_RONDB_TRACE(scanPtr, format, ...) \
  do { \
    if (VS_NEED_PRINT(scanPtr)) { \
      g_eventLogger->info("[VS_RONDB_TRACE] " format, ##__VA_ARGS__); \
    } \
  } while (0)


#else

#define PA_NEED_PRINT(is_pa, table_id, part_id) (false)
#define PA_RONDB_TRACE(is_pa, table_id, part_id, format, ...) do {} while (0)
#define PA_RONDB_TRACE_2(print, format, ...) do {} while (0)
#define VS_NEED_PRINT(scanPtr) (false)
#define VS_RONDB_TRACE(scanPtr, format, ...) do {} while (0)

#endif // DEBUG_PA

/**
 * Debug output of node restart copy decisions on character keys and of
 * key errors (626, 630) on any replica, see Dblqh::nr_key_debug(). Compiled
 * only into debug and error insert builds, and off until DUMP 2368 1
 * (LqhNrKeyDebug) turns it on.
 */
#if defined(VM_TRACE) || defined(ERROR_INSERT)
#define DBLQH_NR_KEY_DEBUG
#endif

#define ZINVALID_SCHEMA_VERSION 1227

#ifdef DBLQH_C
// Constants
/* ------------------------------------------------------------------------- */
/*       CONSTANTS USED WHEN MASTER REQUESTS STATE OF COPY FRAGMENTS.        */
/* ------------------------------------------------------------------------- */
#define ZCOPY_CLOSING 0
#define ZCOPY_ONGOING 1
#define ZCOPY_ACTIVATION 2
/* ------------------------------------------------------------------------- */
/*       STATES FOR THE VARIABLE GCP_LOG_PART_STATE                          */
/* ------------------------------------------------------------------------- */
#define ZIDLE 0
#define ZWAIT_DISK 1
#define ZON_DISK 2
#define ZACTIVE 1
/* ------------------------------------------------------------------------- */
/*       STATES FOR THE VARIABLE CSR_PHASES_STARTED                          */
/* ------------------------------------------------------------------------- */
#define ZSR_NO_PHASE_STARTED 0
#define ZSR_PHASE1_COMPLETED 1
#define ZSR_PHASE2_COMPLETED 2
#define ZSR_BOTH_PHASES_STARTED 3
/* ------------------------------------------------------------------------- */
/*       THE NUMBER OF PAGES IN A MBYTE, THE TWO LOGARITHM OF THIS.          */
/*       THE NUMBER OF MBYTES IN A LOG FILE.                                 */
/*       THE MAX NUMBER OF PAGES READ/WRITTEN FROM/TO DISK DURING            */
/*       A WRITE OR READ.                                                    */
/* ------------------------------------------------------------------------- */
#define ZNOT_DIRTY 0
#define ZDIRTY 1
#define ZREAD_AHEAD_SIZE 8
/* ------------------------------------------------------------------------- */
/*       CONSTANTS OF THE LOG PAGES                                          */
/* ------------------------------------------------------------------------- */
#define ZPAGE_HEADER_SIZE 32
#define ZPAGE_SIZE 8192
#define ZPAGES_IN_MBYTE 32
#define ZTWOLOG_NO_PAGES_IN_MBYTE 5
#define ZTWOLOG_PAGE_SIZE 13
#define ZMAX_MM_BUFFER_SIZE 32  // Main memory window during log execution

#define ZMAX_PAGES_WRITTEN 8    // Max pages before writing to disk (=> config)
#define ZMIN_READ_BUFFER_SIZE 3       // Minimum number of pages to execute log
#define ZMIN_LOG_PAGES_OPERATION 10   // Minimum no of pages before stopping

#define ZPOS_CHECKSUM 0
#define ZPOS_LOG_LAP 1
#define ZPOS_MAX_GCI_COMPLETED 2
#define ZPOS_MAX_GCI_STARTED 3
#define ZNEXT_PAGE 4
#define ZPREV_PAGE 5
#define ZPOS_VERSION 6
#define ZPOS_NO_LOG_FILES 7
#define ZCURR_PAGE_INDEX 8
#define ZLAST_LOG_PREP_REF 10
#define ZPOS_DIRTY 11
/* A number of debug items written in the page header of all log files */
#define ZPOS_LOG_TIMER 12
#define ZPOS_PAGE_I 13
#define ZPOS_PLACE_WRITTEN_FROM 14
#define ZPOS_PAGE_NO 15
#define ZPOS_PAGE_FILE_NO 16
#define ZPOS_WORD_WRITTEN 17
#define ZPOS_IN_WRITING 18
#define ZPOS_PREV_PAGE_NO 19
#define ZPOS_IN_FREE_LIST 20

/* Specify number of log parts used to enable use of more LQH threads */
#define ZPOS_NO_LOG_PARTS 21

/* ------------------------------------------------------------------------- */
/*       CONSTANTS FOR THE VARIOUS REPLICA AND NODE TYPES.                   */
/* ------------------------------------------------------------------------- */
#define ZPRIMARY_NODE 0
#define ZBACKUP_NODE 1
#define ZSTANDBY_NODE 2
#define ZTC_NODE 3
#define ZLOG_NODE 3
/* ------------------------------------------------------------------------- */
/*       VARIOUS CONSTANTS USED AS FLAGS TO THE FILE MANAGER.                */
/* ------------------------------------------------------------------------- */
#define ZVAR_NO_LOG_PAGE_WORD 1
#define ZCLOSE_NO_DELETE 0
#define ZCLOSE_DELETE 1
#define ZPAGE_ZERO 0
/* ------------------------------------------------------------------------- */
/*       THE FOLLOWING CONSTANTS ARE USED TO DESCRIBE THE TYPES OF           */
/*       LOG RECORDS, THE SIZE OF THE VARIOUS LOG RECORD TYPES AND           */
/*       THE POSITIONS WITHIN THOSE LOG RECORDS.                             */
/* ------------------------------------------------------------------------- */
/* ------------------------------------------------------------------------- */
/*       THESE CONSTANTS DESCRIBE THE SIZES OF VARIOUS TYPES OF LOG REORDS.  */
/*       NEXT_LOG_SIZE IS ACTUALLY ONE. THE REASON WE SET IT TO 2 IS TO      */
/*       SIMPLIFY THE CODE SINCE OTHERWISE HAVE TO USE A SPECIAL VERSION     */
/*       OF READ_LOGWORD WHEN READING LOG RECORD TYPE                        */
/*       SINCE NEXT MBYTE TYPE COULD BE THE VERY LAST WORD IN THE MBYTE.     */
/*       BY SETTING IT TO 2 WE ENSURE IT IS NEVER THE VERY LAST WORD         */
/*       IN THE MBYTE.                                                       */
/* ------------------------------------------------------------------------- */
#define ZFD_HEADER_SIZE 3
#define ZFD_MBYTE_SIZE 3
#define ZLOG_HEAD_SIZE 8
#define ZNEXT_LOG_SIZE 2
#define ZABORT_LOG_SIZE 3
#define ZCOMMIT_LOG_SIZE 9
#define ZCOMPLETED_GCI_LOG_SIZE 2
/* ------------------------------------------------------------------------- */
/*       THESE CONSTANTS DESCRIBE THE TYPE OF A LOG RECORD.                  */
/*       THIS IS THE FIRST WORD OF A LOG RECORD.                             */
/* ------------------------------------------------------------------------- */
#define ZNEW_PREP_OP_TYPE 0
#define ZPREP_OP_TYPE 1
#define ZCOMMIT_TYPE 2
#define ZABORT_TYPE 3
#define ZFD_TYPE 4
#define ZFRAG_SPLIT_TYPE 5
#define ZNEXT_LOG_RECORD_TYPE 6
#define ZNEXT_MBYTE_TYPE 7
#define ZCOMPLETED_GCI_TYPE 8
#define ZINVALID_COMMIT_TYPE 9
/* ------------------------------------------------------------------------- */
/*       THE POSITIONS OF LOGGED DATA IN A FILE DESCRIPTOR LOG RECORD HEADER.*/
/*       ALSO THE MAXIMUM NUMBER OF FILE DESCRIPTORS IN A LOG RECORD.        */
/* ------------------------------------------------------------------------- */
#define ZPOS_LOG_TYPE 0
#define ZPOS_NO_FD 1
#define ZPOS_FILE_NO 2
/* ------------------------------------------------------------------------- */
/*       THE POSITIONS WITHIN A PREPARE LOG RECORD AND A NEW PREPARE         */
/*       LOG RECORD.                                                         */
/* ------------------------------------------------------------------------- */
#define ZPOS_HASH_VALUE 2
#define ZPOS_SCHEMA_VERSION 3
#define ZPOS_TRANS_TICKET 4
#define ZPOS_OP_TYPE 5
#define ZPOS_NO_ATTRINFO 6
#define ZPOS_NO_KEYINFO 7
/* ------------------------------------------------------------------------- */
/*       THE POSITIONS WITHIN A COMMIT LOG RECORD.                           */
/* ------------------------------------------------------------------------- */
#define ZPOS_COMMIT_TRANSID1 1
#define ZPOS_COMMIT_TRANSID2 2
#define ZPOS_COMMIT_GCI 3
#define ZPOS_COMMIT_TABLE_REF 4
#define ZPOS_COMMIT_FRAGID 5
#define ZPOS_COMMIT_FILE_NO 6
#define ZPOS_COMMIT_START_PAGE_NO 7
#define ZPOS_COMMIT_START_PAGE_INDEX 8
#define ZPOS_COMMIT_STOP_PAGE_NO 9
/* ------------------------------------------------------------------------- */
/*       THE POSITIONS WITHIN A ABORT LOG RECORD.                            */
/* ------------------------------------------------------------------------- */
#define ZPOS_ABORT_TRANSID1 1
#define ZPOS_ABORT_TRANSID2 2
/* ------------------------------------------------------------------------- */
/*       THE POSITION WITHIN A COMPLETED GCI LOG RECORD.                     */
/* ------------------------------------------------------------------------- */
#define ZPOS_COMPLETED_GCI 1
/* ------------------------------------------------------------------------- */
/*       THE POSITIONS WITHIN A NEW PREPARE LOG RECORD.                      */
/* ------------------------------------------------------------------------- */
#define ZPOS_NEW_PREP_FILE_NO 8
#define ZPOS_NEW_PREP_PAGE_REF 9

#define ZLAST_WRITE_IN_FILE 1
#define ZENFORCE_WRITE 2
/* ------------------------------------------------------------------------- */
/*       CONSTANTS USED AS INPUT TO SUBROUTINE WRITE_LOG_PAGES AMONG OTHERS. */
/* ------------------------------------------------------------------------- */
#define ZNORMAL 0
#define ZINIT 1
/* ------------------------------------------------------------------------- */
/*       CONSTANTS USED BY CONTINUEB TO DEDUCE WHICH CONTINUE SIGNAL IS TO   */
/*       BE EXECUTED AS A RESULT OF THIS CONTINUEB SIGNAL.                   */
/* ------------------------------------------------------------------------- */
#define ZLOG_LQHKEYREQ 0
#define ZPACK_LQHKEYREQ 1
#define ZSEND_ATTRINFO 2
#define ZSR_GCI_LIMITS 3
#define ZSR_LOG_LIMITS 4
#define ZSEND_EXEC_CONF 5
#define ZEXEC_SR 6
#define ZSR_FOURTH_COMP 7
#define ZINIT_FOURTH 8
#define ZTIME_SUPERVISION 9
#define ZSR_PHASE3_START 10
#define ZLQH_TRANS_NEXT 11
#define ZLQH_RELEASE_AT_NODE_FAILURE 12
#define ZSCAN_TC_CONNECT 13
#define ZINITIALISE_RECORDS 14
#define ZINIT_GCP_REC 15
#define ZCHECK_LCP_STOP_BLOCKED 17
#define ZSCAN_MARKERS 18
#define ZOPERATION_EVENT_REP 19
#define ZDROP_TABLE_WAIT_USAGE 20
#define ZENABLE_EXPAND_CHECK 21
#define ZRETRY_TCKEYREF 22
#define ZWAIT_REORG_SUMA_FILTER_ENABLED 23
#define ZREBUILD_ORDERED_INDEXES 24
#define ZWAIT_READONLY 25
#define ZLCP_FRAG_WATCHDOG 26
#if defined ERROR_INSERT
#define ZDELAY_FS_OPEN 27
#endif
#define ZSTART_LOCAL_LCP 28
#define ZCHECK_SYSTEM_SCANS 29
#define ZSTART_QUEUED_SCAN 30
#define ZLQH_SHRINK_TRANSIENT_POOLS 31
#define ZLQH_TRANSIENT_POOL_STAT 32
#define ZPGMAN_PREP_LCP_ACTIVE_CHECK 33
#define ZCONTINUE_SR_GCI_LIMITS 34
#define ZCONTINUE_REDO_LOG_EXEC_COMPLETED 35
#define ZCONTINUE_SR_FOURTH_COMP 36
#define ZCONTINUE_PHASE3_START 37
#define ZCONTINUE_WRITE_LOG 38
#define ZSTART_SEND_EXEC_CONF 39
#define ZPRINT_MUTEX_STATS 40
#define ZPRINT_CONNECT_DEBUG 41
#define ZHANDLE_TC_FAILED_SCANS 42
#define ZRESUME_BLOCKED_COPY_FRAGMENT 43
#define ZUPDATE_CPU_USAGE 44
#if defined ERROR_INSERT
/**
 * Timing-only test aid (ERROR_INSERT 5113): delayed continuation of one
 * NR copy fragment process, used to slow down the copy scan of TTL-table
 * fragments without changing any protocol state transition.
 * The reentry flag lets the delayed CONTINUEB run the real nextRecordCopy
 * body instead of parking itself again (member defined in the Dblqh class).
 */
#define ZDELAY_NEXT_COPY_ROW 45
#endif
#define ZNSL_REPORT 46
/* 46 is ZNSL_REPORT in released 25.10 (on an id conflict the lower
 * version always wins): ZCONTINUE_JOIN_AGG_SEND moved 46 -> 61 in the
 * 26.10 merge of 2026-09-18. */
#define ZCONTINUE_JOIN_AGG_SEND 61
#define ZCONTINUE_JOIN_AGG_MERGE 47
#define ZCONTINUE_JOIN_AGG_REDISTRIBUTE 48
#define ZCONTINUE_CTE_REDIST_DRAIN 49
#define ZCONTINUE_CTE_SCAN_AGG_FEED 50
#define ZCONTINUE_AGG_INTERP_TEARDOWN 51
#define ZCONTINUE_CTE_AVG_FINALIZE 52
#define ZCONTINUE_CTE_LIMIT_FINALIZE 53
/* RONDB-1120 P2: ZCONTINUE_JOIN_AGG_PARK_SWEEP (54) and
 * ZCONTINUE_JOIN_AGG_FLUSH_PARKED (55) live in
 * JoinAggregationState.hpp — DblqhProxy sends the flush tag to Dblqh
 * instances, and this define region is DBLQH_C-guarded. */
#define ZCONTINUE_CTE_NODE_FAILURE 56
#define ZCONTINUE_CTE_SCAN_NODE_FAILURE 57
#define ZCONTINUE_FREE_CTE_REDIST_PAGES 58
/* Test hook 5147: a CTE_SCAN_CONF held for a local requester. */
#define ZCONTINUE_CTE_SCAN_CONF_HELD 59
/* D-4: sliced erase of the groups whose kOpDropZeroCount COUNT is 0.
 * 60 is ZCONTINUE_JOIN_AGG_FLUSH_HELD, 61 ZCONTINUE_JOIN_AGG_SEND. */
#define ZCONTINUE_CTE_DROP_ZERO_FINALIZE 62
/* RONDB-1124: a CTE scan that sends rows goes on after a real-time break
 * in a batch (continueCteScanEmit). */
#define ZCONTINUE_CTE_SCAN_EMIT 63
/* RONDB-1124: a batch of CTE lookups goes on after a real-time break
 * (continueCteLookupBatch). */
#define ZCONTINUE_CTE_LOOKUP_BATCH 64
#ifdef ERROR_INSERT
/* Test hooks 5150 / 5161: one timer per instance re-checks the held
 * replays. */
#define ZCONTINUE_JOIN_AGG_FLUSH_HELD 60
#endif

/* ------------------------------------------------------------------------- */
/*        NODE STATE DURING SYSTEM RESTART, VARIABLES CNODES_SR_STATE        */
/*        AND CNODES_EXEC_SR_STATE.                                          */
/* ------------------------------------------------------------------------- */
#define ZSTART_SR 1
#define ZEXEC_SR_COMPLETED 2
/* ------------------------------------------------------------------------- */
/*       CONSTANTS USED BY NODE STATUS TO DEDUCE THE STATUS OF A NODE.       */
/* ------------------------------------------------------------------------- */
#define ZNODE_UP 0
#define ZNODE_DOWN 1
/* ------------------------------------------------------------------------- */
/*       START PHASES                                                        */
/* ------------------------------------------------------------------------- */
#define ZLAST_START_PHASE 255
#define ZSTART_PHASE1 1
#define ZSTART_PHASE2 2
#define ZSTART_PHASE3 3
#define ZSTART_PHASE4 4
#define ZSTART_PHASE6 6
/* ------------------------------------------------------------------------- */
/*       CONSTANTS USED BY SCAN AND COPY FRAGMENT PROCEDURES                 */
/* ------------------------------------------------------------------------- */
#define ZSTORED_PROC_SCAN 0
#define ZSTORED_PROC_COPY 2
#define ZDELETE_STORED_PROC_ID 3
#define ZWRITE_LOCK 1
#define ZSCAN_FRAG_CLOSED 2
#define ZNUM_RESERVED_TC_CONNECT_RECORDS 3
#define ZNUM_RESERVED_UTIL_CONNECT_RECORDS 100
/* ------------------------------------------------------------------------- */
/*       ERROR CODES ADDED IN VERSION 0.1 AND 0.2                            */
/* ------------------------------------------------------------------------- */
#define ZNOT_FOUND 1  // Not an error code, a return value
#define ZNO_FREE_LQH_CONNECTION 414
#define ZGET_DATAREC_ERROR 418
#define ZGET_ATTRINBUF_ERROR 419
#define ZNO_FREE_FRAGMENTREC 460  // Insert new fragment error code
#define ZTAB_FILE_SIZE 464   // Insert new fragment error code + Start kernel
#define ZNO_ADD_FRAGREC 465  // Insert new fragment error code
/* ------------------------------------------------------------------------- */
/*       ERROR CODES ADDED IN VERSION 0.3                                    */
/* ------------------------------------------------------------------------- */
#define ZTAIL_PROBLEM_IN_LOG_ERROR 410
#define ZGCI_TOO_LOW_ERROR 429  // GCP_SAVEREF error code
#define ZTAB_STATE_ERROR 474    // Insert new fragment error code
#define ZTOO_NEW_GCI_ERROR 479  // LCP Start error
/* ------------------------------------------------------------------------- */
/*       ERROR CODES ADDED IN VERSION 0.4                                    */
/* ------------------------------------------------------------------------- */

#define ZNO_FREE_FRAG_SCAN_REC_ERROR 490  // SCAN_FRAGREF error code
#define ZCOPY_NO_FRAGMENT_ERROR 491       // COPY_FRAGREF error code
#define ZTAKE_OVER_ERROR 499
#define ZTO_OP_STATE_ERROR 631  // Same as in Dbacc.hpp
#define ZCOPY_NODE_ERROR 1204
#define ZTOO_MANY_COPY_ACTIVE_ERROR 1208  // COPY_FRAG and COPY_ACTIVEREF code
#define ZCOPY_ACTIVE_ERROR 1210           // COPY_ACTIVEREF error code
#define ZNO_TC_CONNECT_ERROR 1217         // Simple Read + SCAN
#define ZTRANSPORTER_OVERLOADED_ERROR 1218
/* ------------------------------------------------------------------------- */
/*       ERROR CODES ADDED IN VERSION 1.X                                    */
/* ------------------------------------------------------------------------- */
// #define ZSCAN_BOOK_ACC_OP_ERROR 1219   // SCAN_FRAGREF error code
#define ZFILE_CHANGE_PROBLEM_IN_LOG_ERROR 1220
#define ZTEMPORARY_REDO_LOG_FAILURE 1221
#define ZNO_FREE_MARKER_RECORDS_ERROR 1222
#define ZNODE_SHUTDOWN_IN_PROGRESS 1223
#define ZTOO_MANY_FRAGMENTS 1224
#define ZTABLE_NOT_DEFINED 1225
#define ZDROP_TABLE_IN_PROGRESS 1226
#define ZTABLE_READ_ONLY 1233
#define ZREDO_IO_PROBLEM 1234
#define ZNO_SUCH_FRAGMENT_ID 1235
#define ZKEYINFO_NOT_COMPLETED_BEFORE_ATTRINFO 1236
#define ZLQHKEY_PROTOCOL_ERROR 1237
/**
 * A non-primary replica found the affected row at a different rowid than the
 * one the primary attached to the forwarded LQHKEYREQ: the replica layouts
 * have diverged (TTL error 899 hardening; permanent error, classified IE in
 * ndberror.cpp). 1238-1244 are already taken by API-level codes.
 */
#define ZREPLICA_ROWID_MISMATCH 1245
#define ZDISK_GET_PAGE_ERROR 932

/* ------------------------------------------------------------------------- */
/*       ERROR CODES ADDED IN VERSION 2.X                                    */
/* ------------------------------------------------------------------------- */
#define ZNODE_FAILURE_ERROR 400
#define ZBAD_UNLOCK_STATE 416
#define ZBAD_OP_REF 417
/* ------------------------------------------------------------------------- */
/*       ERROR CODES FROM ACC                                                */
/* ------------------------------------------------------------------------- */
#define ZNO_TUPLE_FOUND 626
#define ZTUPLE_ALREADY_EXIST 630
/* ------------------------------------------------------------------------- */
/*       ERROR CODES FROM TUP                                                */
/* ------------------------------------------------------------------------- */
/**
 * 899 would be returned by an interpreted program such as a scan filter. New
 * such programs should use 626 instead, but 899 will also be supported to
 * remain backwards compatible. 899 is problematic since it is also used as
 * "Rowid already allocated" (cf. ndberror.c).
 */
#define ZUSER_SEARCH_CONDITION_FALSE_CODE 899

/* ------------------------------------------------------------------------- */
/*       ERROR CODES FROM DBTC                                               */
/* ------------------------------------------------------------------------- */
#define ZMEMORY_QUOTA_OVERFLOW_ERROR 239
#define ZMEM_NOMEM_ERROR 827
#define ZTIME_OUT_ERROR 266
#define ZSCAN_CONTINOUS_SCAN_LOCK_ERROR 2202
#endif

/* Node failure error code — same value as DBTC's ZNODEFAIL_BEFORE_COMMIT */
#define ZNODEFAIL_BEFORE_COMMIT 286

/* CONTINUEB codes used by DblqhProxy (outside DBLQH_C) */
#define ZCONTINUE_FREE_REDIST_PAGES 49
#define ZCONTINUE_JOIN_AGG_TEARDOWN 50
#ifdef ERROR_INSERT
#define ZCONTINUE_JOIN_AGG_SETUP_REF 51
/* DBLQH error inserts from this code on are delivered to the query-thread
 * LQH instances (DBQLQH) as well as to the LDM instances: DblqhProxy
 * forwards their NDB_TAMPER to DbqlqhProxy.  TRPMAN routes V_QUERY-
 * addressed LQHKEYREQ, SCAN_FRAGREQ, CTE_LOOKUP_REQ and
 * JOIN_AGG_NULL_ROW_REQ to either kind of instance, so a hook that acts
 * on whichever instance runs the request (the RONDB-1120 hooks) is
 * incomplete on the LDMs alone. */
#define ZFIRST_QUERY_THREAD_ERROR_INSERT 5128
#endif

#ifdef ERROR_INSERT
/* Node-wide one-shot error inserts 5155 (read LQHKEYREQ), 5156
 * (SCAN_FRAGREQ) and 5157 (SCAN_NEXTREQ): every LQH instance of the node,
 * LDM or query worker, is armed (the codes are >=
 * ZFIRST_QUERY_THREAD_ERROR_INSERT), but only the first instance that
 * meets such a request after the arming acts on it, by setting its own
 * one-shot 5047, 5055 or 5030 for the code that follows.  A nonzero extra
 * value ("<node> ERROR 5155 <table id>") limits the insert to requests on
 * that table: other traffic on the node (mysqld, RDRS background reads)
 * then can neither take the token nor clear the insert.  DblqhProxy arms
 * one token per node when it gets the NDB_TAMPER; an instance takes it
 * with lqh_take_node_one_shot_error.  In ndbd, with one LQH instance and
 * no proxy, the insert itself is the one shot.  RONDB-1124 T-4
 * (ronsql_single_table_faults): a committed read or scan may run on any
 * instance, so the LDM-only 5047, 5055 and 5030 may not fire at all. */
void lqh_arm_node_one_shot_error();
bool lqh_take_node_one_shot_error();
#endif

/* Join aggregation error codes (outside DBLQH_C for DblqhProxy) */
#define ZJOIN_AGG_STATE_ALLOC_FAILED       1250
#define ZJOIN_AGG_STATE_NOT_FOUND          1251
#define ZJOIN_AGG_INTERPRETER_INIT_FAILED  1252
#define ZJOIN_AGG_INTERPRETER_ERROR        1253
#define ZJOIN_AGG_OP_COUNT_MISMATCH        1254
#define ZJOIN_AGG_PARENT_DATA_ERROR        1255
#define ZJOIN_AGG_RESULT_TOO_LARGE         1256
#define ZJOIN_AGG_TIMEOUT                  1257
#define ZJOIN_AGG_ALREADY_FINALIZED        1258
/* RONDB-1120 P2: internal sentinel from initScanrec — the identity
 * lookup missed on an identity-authoritative scan; the caller parks
 * or aborts.  Never sent on the wire. */
#define ZJOIN_AGG_PARKED                   1279
#define ZJOIN_AGG_MUTEX_ERROR              1259
#define ZJOIN_AGG_MATCH_RANGE_OVERFLOW     1260
#define ZJOIN_AGG_INVALID_SECTION_COUNT    1261
#define ZATTRINFO_TOO_LARGE                1262
/* Aggregation-read flag on an operation that is not a committed
 * interpreted read (RONDB-1124 WP-F F1b), or an aggregation scan
 * without an interpreted program.  Same code as DBTUP's
 * ZAGG_WRONG_OPERATION, which is only visible inside DBTUP. */
#define ZAGG_READ_WRONG_OPERATION          1868
/* DBTUP's ZAGG_ALLOC_MEM_FAILED (out of query memory, temporary). */
#define ZJOIN_AGG_ALLOC_MEM_FAILED         1870
#define ZCTE_LOOKUP_GROUP_NOT_FOUND        1263
#define ZCTE_LOOKUP_STATE_NOT_READY        1264
#define ZCTE_LOOKUP_ATTRINFO_MALFORMED     1265
#define ZCTE_LOOKUP_OUTPUT_OVERFLOW        1266
#define ZCTE_EVICT_IN_CTE_LEAF             1267
#define ZCTE_LOOKUP_FILTER_ERROR           1268
#define ZCTE_AGG_FEED_SELF_REFERENCE       1269
/* 1270 = ZCTE_AGG_BATCH_PROTOCOL_ERROR (Dbtc.hpp); 1271 reserved
 * (local_execution_mode_plan.md ZLOCAL_AGG_REMOTE_READ). */
#define ZCTE_SINGLE_ROW_VIOLATION          1272
/* cte_single_group_plan.md: a CTE flagged CTE_SINGLE_GROUP (every
 * GROUP BY column equality-bound to a constant) produced more than one
 * group — a classification violation; API-controlled input, so the
 * query fails cleanly. */
#define ZCTE_SINGLE_GROUP_VIOLATION        1273
/* Temporary conditions of the RONDB-1120 identity / parking protocol,
 * which a retry of the query can survive (RonSQL retries temporary
 * errors only): the park sweeper found the SETUP still missing, and the
 * park or identity pool was exhausted. */
#define ZJOIN_AGG_SETUP_NOT_RECEIVED       1274
#define ZJOIN_AGG_PARK_POOL_EXHAUSTED      1275

/**
 * @class dblqh
 *
 * @section secIntro Introduction
 *
 * Dblqh is the coordinator of the LDM.  Dblqh is responsible for
 * performing operations on tuples.  It does this job with help of
 * Dbacc block (that manages the index structures) and Dbtup
 * (that manages the tuples).
 *
 * Dblqh also keeps track of the participants and acts as a coordinator of
 * 2-phase commits.  Logical redo logging is also handled by the Dblqh
 * block.
 *
 * @section secModules Modules
 *
 * The code is partitioned into the following modules:
 * - START / RESTART
 *   - Start phase 1: Load our block reference and our processor id
 *   - Start phase 2: Initiate all records within the block
 *                    Connect LQH with ACC and TUP.
 *   - Start phase 4: Connect LQH with LQH.  Connect every LQH with
 *                    every LQH in the database system.
 *	              If initial start, then create the fragment log files.
 *	              If system restart or node restart,
 *                    then open the fragment log files and
 *	              find the end of the log files.
 * - ADD / DELETE FRAGMENT<br>
 *     Used by dictionary to create new fragments and delete old fragments.
 *  - EXECUTION<br>
 *    handles the reception of lqhkeyreq and all processing
 *    of operations on behalf of this request.
 *    This does also involve reception of various types of attrinfo
 *    and keyinfo.
 *    It also involves communication with ACC and TUP.
 *  - LOG<br>
 *    The log module handles the reading and writing of the log.
 *    It is also responsible for handling system restart.
 *    It controls the system restart in TUP and ACC as well.
 *  - TRANSACTION<br>
 *    This module handles the commit and the complete phases.
 *  - MODULE TO HANDLE TC FAILURE<br>
 *  - SCAN<br>
 *    This module contains the code that handles a scan of a particular
 *    fragment.
 *    It operates under the control of TC and orders ACC to
 *    perform a scan of all tuples in the fragment.
 *    TUP performs the necessary search conditions
 *    to ensure that only valid tuples are returned to the application.
 *  - NODE RECOVERY<br>
 *    Used when a node has failed.
 *    It performs a copy of a fragment to a new replica of the fragment.
 *    It does also shut down all connections to the failed node.
 *  - LOCAL CHECKPOINT<br>
 *    Handles execution and control of LCPs
 *    It controls the LCPs in TUP and ACC.
 *    It also interacts with DIH to control which GCPs are recoverable.
 *  - GLOBAL CHECKPOINT<br>
 *    Helps DIH in discovering when GCPs are recoverable.
 *    It handles the request gcp_savereq that requests LQH to
 *    save a particular GCP to disk and respond when completed.
 *  - FILE HANDLING<br>
 *    With submodules:
 *    - SIGNAL RECEPTION
 *    - NORMAL OPERATION
 *    - FILE CHANGE
 *    - INITIAL START
 *    - SYSTEM RESTART PHASE ONE
 *    - SYSTEM RESTART PHASE TWO,
 *    - SYSTEM RESTART PHASE THREE
 *    - SYSTEM RESTART PHASE FOUR
 *  - ERROR
 *  - TEST
 *  - LOG
 */

class AggInterpreter;
class JoinAggInterpreter;
class Dblqh : public SimulatedBlock {
  friend class DblqhProxy;
  friend class Backup;

 public:
 private:
  Uint32 m_acc_block;
  Uint32 m_tup_block;
  Uint32 m_lqh_block;
  Uint32 m_tux_block;
  Uint32 m_backup_block;
  Uint32 m_restore_block;

 public:
  /**
   * Query threads need quick access to LDM owning thread where the
   * operation records performing writes resides that could tell us
   * if we are part of the same transaction as an updating
   * transaction.
   */
  Dblqh *m_ldm_instance_used;

  Uint32 m_rate_limits_active;
  Uint32 m_full_restart_logs;
  bool m_is_query_block;
  bool m_is_recover_block;
  bool m_is_in_query_thread;
#if defined(VM_TRACE) || defined(ERROR_INSERT)
  bool m_skip_tc_node_check;
#endif
  enum LcpCloseState {
    LCP_IDLE = 0,
    LCP_RUNNING = 1,       // LCP is running
    LCP_CLOSE_STARTED = 2  // Completion(closing of files) has started
  };

#if defined(VM_TRACE) || defined(ERROR_INSERT)
  Uint32 c_errorCounter;
#endif

  enum ExecUndoLogState {
    EULS_IDLE = 0,
    EULS_STARTED = 1,
    EULS_COMPLETED = 2
  };

  struct CopyFragRecord {
    CopyFragReq m_copy_fragreq;
    Uint32 nextPool;
    Uint32 nextList;
    Uint32 prevList;
  };
  typedef Ptr<CopyFragRecord> CopyFragRecordPtr;
#define ZCOPYFRAGREC_FILE_SIZE MAX_NDBMT_LQH_WORKERS
  typedef ArrayPool<CopyFragRecord> CopyFragRecord_pool;
  typedef DLFifoList<CopyFragRecord_pool> CopyFragRecord_fifo;

  struct CopyActiveRecord
  {
    static constexpr Uint32 TYPE_ID = RT_DBLQH_COPY_ACTIVE_RECORD;
    Uint32 m_magic;

    CopyActiveRecord() :
      m_magic(Magic::make(TYPE_ID))
    {}

    ~CopyActiveRecord()
    {}
 
    CopyActiveReq m_copy_activereq;
    Uint32 nextPool;
    Uint32 nextList;
    Uint32 prevList;
  };
  static constexpr Uint32 DBLQH_COPY_ACTIVE_RECORD_TRANSIENT_POOL_INDEX = 4;
  typedef Ptr<CopyActiveRecord> CopyActiveRecordPtr;
  typedef TransientPool<CopyActiveRecord> CopyActiveRecord_pool;
  typedef DLFifoList<CopyActiveRecord_pool> CopyActiveRecord_fifo;

  struct AddFragRecord {
    enum AddFragStatus {
      FREE = 0,
      ACC_ADDFRAG = 1,
      WAIT_TUP = 3,
      WAIT_TUX = 5,
      WAIT_ADD_ATTR = 6,
      TUP_ATTR_WAIT = 7,
      TUX_ATTR_WAIT = 9
    };
    Uint64 fragmentPtr;
    AddFragStatus addfragStatus;
    UintR nextAddfragrec;
    UintR accConnectptr;
    UintR tupConnectptr;
    UintR tuxConnectptr;

    CreateTabReq m_createTabReq;
    CreateTabOptions m_createTabOptions;
    LqhFragReq m_lqhFragReq;
    LqhAddAttrReq m_addAttrReq;
    DropFragReq m_dropFragReq;
    DropTabReq m_dropTabReq;

    Uint16 addfragErrorCode;
    Uint16 attrSentToTup;
    Uint16 attrReceived;
    Uint16 totalAttrReceived;
    Uint16 fragCopyCreation;
    Uint16 defValNextPos;
    Uint32 defValSectionI;
  };
  typedef Ptr<AddFragRecord> AddFragRecordPtr;

  struct ScanRecord {
    static constexpr Uint32 TYPE_ID = RT_DBLQH_SCAN_RECORD;
    Uint32 m_magic;

    ScanRecord() :
      m_magic(Magic::make(TYPE_ID)),
      fragPtrI(RNIL64),
      scan_acc_index(0),
      scan_acc_segments(0),
      nextHash(RNIL),
      prevHash(RNIL),
      scanTcWaiting(0),
      scanState(SCAN_FREE),
      scanType(ST_IDLE),
      m_takeOverRefCount(0),
      m_reserved(0),
      m_send_early_hbrep(0),
      m_has_pushdown(0),
      m_agg_drain_state(AGG_SCAN),
      m_agg_curr_batch_size_rows(0),
      m_agg_curr_batch_size_bytes(0),
      m_agg_n_res_recs(0),
      m_agg_interpreter(nullptr),
      m_vs_interpreter(nullptr),
      m_jit_filter_entry(nullptr),
      m_join_agg_state_key(RNIL),
      m_join_agg_evict_rows(0),
      m_rows_examined(0),
      m_local_matched_ranges(nullptr),
      m_local_matched_words(0),
      m_jit_filter_reject_code(0),
      m_outer_join_agg_scan(0),
      m_jit_filter_ineligible(0),
      m_join_agg_existence(0),
      m_route_api_signals(0),
      m_ttl_purge_window_size(0),
      m_ttl_now_us(0)
    {
    }

    ~ScanRecord();

    Uint64 fragPtrI;
    enum ScanState {
      SCAN_FREE = 0,
      WAIT_NEXT_SCAN_COPY = 1,
      WAIT_NEXT_SCAN = 2,
      WAIT_ACC_COPY = 3,
      WAIT_ACC_SCAN = 4,
      WAIT_SCAN_NEXTREQ = 5,
      WAIT_CLOSE_SCAN = 6,
      WAIT_CLOSE_COPY = 7,
      WAIT_TUPKEY_COPY = 8,
      WAIT_LQHKEY_COPY = 9,
      IN_QUEUE = 10,
      COPY_FRAG_HALTED = 11,
      WAIT_START_QUEUED_SCAN = 12,
      QUIT_START_QUEUE_SCAN = 13,
      WAIT_SCAN_NEXTREQ_ending = 14
    };
    enum ScanType { ST_IDLE = 0, SCAN = 1, COPY = 2 };
    enum ContinousScanState {
      CONTINOUS_SCAN_IDLE = 0,
      CONTINOUS_SCAN_ACTIVE = 1,
      CONTINOUS_SCAN_READY = 2,
      CONTINOUS_SCAN_CLOSE = 3
    };

    /* A single scan of each fragment can have
     * MAX_PARALLEL_OP_PER_SCAN_WITH_LOCK read operations in progress
     * at one time if we are reading with locks.
     * We must store ACC ptrs for each read operation.  They are stored
     * in SegmentedSections linked in the array below.
     * The main oddity is that the first element of scan_acc_op_ptr is
     * an ACC ptr, but all others are refs to SectionSegments containing
     * ACC ptrs.
     */
    static constexpr Uint32 MaxScanAccSegments =
        ((MAX_PARALLEL_OP_PER_SCAN_RC +
          SectionSegment::DataLength - 1) /
           SectionSegment::DataLength) + 1;

    UintR scan_acc_op_ptr[MaxScanAccSegments];
    Uint32 scan_acc_index;
    Uint32 scan_acc_segments;
    Uint32 scanApiOpPtr[4];
    Uint32 scanApiOpPtr_index;
    Local_key m_row_id;

    Uint32 m_max_batch_size_rows;
    Uint32 m_max_batch_size_bytes;

    Uint32 m_curr_batch_size_rows;
    Uint32 m_curr_batch_size_bytes;

    Uint32 m_exec_direct_batch_size_words;
    Uint32 m_def_max_batch_size;

    bool check_scan_batch_completed(bool debug_pa_print = false) const;
    
    UintR copyPtr;
    union {
      Uint32 nextPool;
      Uint32 nextList;
    };
    Uint32 prevList;
    Uint32 nextHash;
    Uint32 prevHash;
    bool equal(const ScanRecord &key) const {
      return scanNumber == key.scanNumber && fragPtrI == key.fragPtrI;
    }
    Uint32 hashValue() const { return fragPtrI ^ scanNumber; }

    UintR scanAccPtr;
    UintR scanAiLength;
    UintR scanErrorCounter;
    UintR scanSchemaVersion;
    Uint32 scanTcWaiting;  // When the request came from TC, 0 is no request

    /**
     * This is _always_ main table, even in range scan
     *   in which case scanTcrec->fragmentptr is different
     */
    Uint32 scan_check_lcp_stop;
    UintR scanStoredProcId;
    UintR scanTcrec;
    BlockReference scanApiBlockref;
    BlockReference scanBlockref;
    ScanState scanState;
    ScanType scanType;
    Uint32 scan_startLine;
    std::atomic<unsigned int> m_takeOverRefCount;
    NodeId scanNodeId;
    Uint16 scanReleaseCounter;
    Uint16 scanNumber;
    Uint16 scan_lastSeen;

    // scan source block, block object and function ACC TUX TUP
    SimulatedBlock *scanBlock;
    ExecFunction scanFunction_NEXT_SCANREQ;

    Uint8 scanCompletedStatus;
    Uint8 scanFlag;
    Uint8 scanLockHold;
    Uint8 scanLockMode;

    Uint8 readCommitted;
    Uint8 rangeScan;
    Uint8 descending;
    Uint8 tupScan;

    Uint8 lcpScan;
    Uint8 scanKeyinfoFlag;
    Uint8 m_last_row;
    Uint8 m_reserved;

    Uint8 statScan;
    Uint8 m_stop_batch;
    Uint8 prioAFlag;
    Uint8 m_first_match_flag;
    Uint8 m_send_early_hbrep;
    Uint8 m_par_ordered_scan_flag;
    Uint8 m_continous_scan_state;
    // Pushdown (aggregation or vector search)
    Uint8 m_has_pushdown;
    // A memory-pressure drain resumes the scan; a final drain closes it.
    enum AggDrainState : Uint8 {
      AGG_SCAN,
      AGG_DRAIN_MEMORY,
      AGG_DRAIN_FINAL
    };
    AggDrainState m_agg_drain_state;
    Uint32 m_agg_curr_batch_size_rows; // [0, 1], 1 indicates a "aggregation
                                       // batch completed", which means either
                                       // size of group map in aggregation
                                       // interpreter reached limitation or the
                                       // scan process on this fragment done, so
                                       // it's going to send aggregation results
                                       // to API
    Uint32 m_agg_curr_batch_size_bytes; // [0, non-0], same as up.
    Uint32 m_agg_n_res_recs; // [0, non-0], non-0 indicates that some aggregation
                             // results are cached in the interpreter which hasn't
                             // been send to the API. We use this variable to make sure
                             // that we won't send a scanfragconf with 0 completed_ops
                             // to the TC, which could cause incorrect aggregation result.
    AggInterpreter* m_agg_interpreter;
    VecSearchInterpreter* m_vs_interpreter;
    /* RONDB-1056 Phase 7: per-scan fast pointer to the JIT-compiled
     * scan filter (a JitEntry), copied from the stored procedure at
     * scan setup. nullptr means run the interpreter. Kept as void* so
     * the JIT engine types don't leak into Dblqh.hpp, mirroring how
     * m_agg_interpreter forward-declares its type.
     * m_jit_filter_reject_code is the program's EXIT_REFUSE code (also
     * copied from the stored procedure); the per-row reject path
     * TUPKEY_aborts with it so the JIT matches the interpreter.
     * m_jit_filter_ineligible is set when the bridge deliberately
     * rejected this scan's filter (e.g. EXIT_OK_LAST table-stats scans),
     * so ERROR_INSERT 4060 treats the interpreter fallback as expected
     * rather than a wiring failure. */
    void* m_jit_filter_entry;
    Uint32 m_join_agg_state_key;    // Pool index for shared join agg state (RNIL if none)
    Uint32 m_join_agg_ident_word;   // RONDB-1120 P2: identity word saved by
                                    // initScanrec for the parked-scan flow
    Uint32 m_join_agg_evict_rows;   // Evicted group rows sent to API during this scan batch
    Uint32 m_rows_examined;          // Total rows examined in this scan batch
    Uint32 *m_local_matched_ranges;  // Per-ScanRecord local bitmask (allocated per scan)
    Uint32 m_local_matched_words;    // Size of the local bitmask in words
    Uint32 m_local_matched_range_count; // Number of ranges to track
    Uint16 m_jit_filter_reject_code;
    Uint8 m_outer_join_agg_scan;     // Set from OuterJoinAggFlag in SCAN_FRAGREQ
    Uint8 m_jit_filter_ineligible;
    /* RONDB-1167: the scan is the leaf of an existence join (the existence
     * flag of the OuterJoinAgg word): a row marks its range as matched and
     * ends it, and is not given to the aggregation. */
    Uint8 m_join_agg_existence;
    // TTL
    Uint8 m_ttl_ignore;         // ignore set by API
    Uint8 m_ttl_ignore_for_ral; // ignore set by Read after lock
    Uint8 m_ttl_only_expired;   // Only be insterested in expired rows
    Uint8 m_ring_buffer_show_meta;
    /**
     * Set once per scan batch by set_scan_api_route(): the batch sends its
     * KEYINFO20 (DBLQH) and TRANSID_AI (DBTUP) routed via TC, also when the
     * connection to the API node comes up during the batch.
     */
    Uint8 m_route_api_signals;
    Uint32 m_ttl_purge_window_size;
    Uint64 m_ttl_now_us;        // wall-clock "now" (UTC microseconds since
                                // 1970) sampled once per scan batch for TTL
                                // expiry checks; 0 = unset
  };
  static constexpr Uint32 DBLQH_SCAN_RECORD_TRANSIENT_POOL_INDEX = 1;
  typedef Ptr<ScanRecord> ScanRecordPtr;
  typedef TransientPool<ScanRecord> ScanRecord_pool;
  typedef DLCList<ScanRecord_pool> ScanRecord_list;
  typedef DLCFifoList<ScanRecord_pool> ScanRecord_fifo;
  typedef LocalDLCFifoList<ScanRecord_pool> Local_ScanRecord_fifo;
  typedef DLHashTable<ScanRecord_pool> ScanRecord_hash;

  // Configurable
  ScanRecord_pool c_scanRecordPool;
  ScanRecord_list m_reserved_scans; // LCP + NR + Backup
  ScanRecord_hash c_scanTakeOverHash;
  NdbMutex c_scanTakeOverMutex;

  struct LogPartRecord;
  struct LogPageRecord;

/**
 * Constants for scan_direct_count
 * Mainly used to keep the scheduling rules.
 */
#define ZMAX_SCAN_DIRECT_COUNT 16

//#define DEBUG_FRAGMENT_LOCK 1
#define LOCK_LINE_MASK 2047
//#define LOCK_LINE_MASK 511
#define LOCK_READ_SPIN_TIME 60000
#define LOCK_WRITE_SPIN_TIME 60000
#ifdef DEBUG_FRAGMENT_LOCK
#define DEB_FRAGMENT_LOCK(frag) debug_fragment_lock(frag, __LINE__)
#else
#define DEB_FRAGMENT_LOCK(frag)
#endif

  struct MapFragRecord {
    static constexpr Uint32 TYPE_ID = RT_DBLQH_MAP_FRAGMENT;
    MapFragRecord() :
      m_magic(Magic::make(TYPE_ID)),
      fragPtrI(RNIL64)
    {}

    Uint32 m_magic;
    Uint32 nextPool;
    Uint64 fragPtrI;
  };
  static constexpr Uint32 DBLQH_MAP_FRAGMENT_RECORD_TRANSIENT_POOL_INDEX = 3;
  typedef Ptr<MapFragRecord> MapFragRecordPtr;
  typedef TransientPool<MapFragRecord> MapFragRecord_pool;
  MapFragRecord_pool c_map_fragment_pool;

  struct Fragrecord {
    static constexpr Uint32 TYPE_ID = RT_DBLQH_FRAGMENT;
    Uint32 m_magic;
    Fragrecord()
    {
      m_concurrent_scan_count = 0;
      m_concurrent_read_key_count = 0;
      m_cond_read_waiters = 0;
      m_cond_exclusive_waiters = 0;
      m_cond_write_key_waiters = 0;
      m_spin_write_key_waiters = 0;
      m_spin_exclusive_waiters = 0;
      m_write_key_locked = false;
      m_exclusive_locked = false;
      fragStatus = FREE;
    }

    Uint32 m_concurrent_scan_count;
    Uint32 m_concurrent_read_key_count;
    Uint32 m_cond_read_waiters;
    Uint32 m_cond_exclusive_waiters;
    Uint32 m_cond_write_key_waiters;
    Uint32 m_spin_exclusive_waiters;
    Uint32 m_spin_write_key_waiters;
    bool m_write_key_locked;
    bool m_exclusive_locked;

    enum ExecSrStatus { IDLE = 0, ACTIVE = 2 };
    /**
     * Possible state transitions are:
     * - FREE -> DEFINED                 Fragment record is allocated
     * - DEFINED -> ACTIVE               Add fragment is completed and
     *                                   fragment is ready to
     *                                   receive operations.
     * - DEFINED -> ACTIVE_CREATION      Add fragment is completed and
     *                                   fragment is ready to
     *                                   receive operations in parallel
     *                                   with a copy fragment
     *                                   which is performed from the
     *                                   primary replica
     * - DEFINED -> CRASH_RECOVERING     A fragment is ready to be
     *                                   recovered from a local
     *                                   checkpoint on disk
     * - ACTIVE -> REMOVING              A fragment is removed from the node
     * - CRASH_RECOVERING -> ACTIVE      A fragment has been recovered and
     *                                   are now ready for
     *                                   operations again.
     * - CRASH_RECOVERING -> REMOVING    Fragment recovery failed or
     *                                   was cancelled.
     * - ACTIVE_CREATION -> ACTIVE       A fragment is now copied and now
     *                                   is a normal fragment
     * - ACTIVE_CREATION -> REMOVING     Copying of the fragment failed
     * - REMOVING -> FREE                Removing of the fragment is
     *                                   completed and the fragment
     *                                   is now free again.
     */
    enum FragStatus {
      FREE = 0,              ///< Fragment record is currently not in use
      FSACTIVE = 1,          ///< Fragment is defined and usable for operations
      DEFINED = 2,           ///< Fragment is defined but not yet usable by
                             ///< operations
      ACTIVE_CREATION = 3,   ///< Fragment is defined and active but is under
                             ///< creation by the primary LQH.
      CRASH_RECOVERING = 4,  ///< Fragment is recovering after a crash by
                             ///< executing the fragment log and so forth.
                             ///< Will need further breakdown.
      REMOVING = 5           ///< The fragment is currently removed.
                             ///< Operations are not allowed.
    };
    enum LogFlag { STATE_TRUE = 0, STATE_FALSE = 1 };
    enum SrStatus { SS_IDLE = 0, SS_STARTED = 1, SS_COMPLETED = 2 };
    enum LcpFlag { LCP_STATE_TRUE = 0, LCP_STATE_FALSE = 1 };
    UintR lcpId[MAX_LCP_STORED];
    UintR maxGciInLcp;

    std::atomic<unsigned int> m_activeScans;  // active scans on fragment

    /**
     *       This variable contains the maximum global checkpoint
     *       identifier that exists in a certain local checkpoint.
     *       Maximum 4 local checkpoints is possible in this release.
     */
    UintR maxGciCompletedInLcp;
    /**
     *       This variable contains references to active scan and copy
     *       fragment operations on the fragment.
     *       A maximum of four concurrently active is allowed.
     */

    typedef Bitmask<8> ScanNumberMask;  // Max 255 KeyInfo20::ScanNo
    ScanNumberMask m_scanNumberMask;
    ScanRecord_fifo::Head m_queuedScans;
    ScanRecord_fifo::Head m_queuedTupScans;
    ScanRecord_fifo::Head m_queuedAccScans;

    /**
     *       The fragment pointers in TUP and TUX
     */
    Uint64 tupFragptr;
    Uint64 tuxFragptr;
    /**
     *       The fragment pointer in ACC
     */
    Uint64 accFragptr;

    /**
     *       Reference to the next fragment record in a free list of fragment 
     *       records.              
     */
    union {
      Uint64 nextPool;
      Uint64 nextList;
    };
    Uint64 prevList;
    /**
     *       For ordered index fragment, i-value of corresponding
     *       fragment in primary table.
     */
    Uint64 tableFragptr;
 
    /**
     * Log part
     */
    LogPartRecord *m_log_part_ptr_p;

    /**
     *       The GCI when the table was created
     */
    Uint32 createGci;

    /**
     *       This variable keeps track of how many operations that are
     *       active that have skipped writing the log but not yet committed
     *       or aborted.  This is used during start of fragment.
     */
    UintR activeTcCounter;

    /**
     *       This status specifies whether this fragment is actively
     *       engaged in executing the fragment log.
     */
    ExecSrStatus execSrStatus;

    /**
     *       The fragment id of this fragment.
     */
    UintR fragId;

    /**
     *       Status of fragment
     */
    FragStatus fragStatus;

    /**
     *       This flag indicates whether logging is currently activated at 
     *       the fragment.  
     *       During a system restart it is temporarily shut off. 
     *       Some fragments have it permanently shut off. 
     */
    LogFlag logFlag;
    UintR masterPtr;
    /**
     *       This variable contains the maximum global checkpoint identifier
     *       which was completed when the local checkpoint was started.
     */
    /**
     *       The newest GCI that has been committed on fragment             
     */
    UintR newestGci;
    Uint32 m_completed_gci;
    SrStatus srStatus;
    UintR srUserptr;
    /**
     *       The global checkpoint when table was created for this fragment.
     */
    UintR startGci;
    /**
     *       A reference to the table owning this fragment.
     */
    UintR tabRef;

    /**
     *       The block reference to ACC on the fragment makes it
     *       possible to have different ACC blocks for different
     *       fragments in the future.
     */
    BlockReference accBlockref;

    /**
     *       Ordered index block.
     */
    BlockReference tuxBlockref;
    /**
     *       The master block reference as sent in COPY_ACTIVEREQ.
     */
    BlockReference masterBlockref;
    /**
     *       These variables are used during system restart to recall
     *       from which node to execute the fragment log and which GCI's
     *       this node should start and stop from. Also to remember who
     *       to send the response to when system restart is completed.
     */
    BlockReference srBlockref;
    /**
     *       The block reference to TUP on the fragment makes it
     *       possible to have different TUP blocks for different
     *       fragments in the future.
     */
    BlockReference tupBlockref;
    /**
     *      This state indicates if the fragment will participate in a
     *      checkpoint.
     *      Temporary tables with Fragrecord::logFlag permanently off
     *      will also have Fragrecord::lcpFlag off.
     */
    LcpFlag lcpFlag;
    /**
     *       Used to ensure that updates started with old
     *       configuration do not arrive here after the copy fragment
     *       has started.
     *       If they are allowed to arrive after they
     *       could update a record that has already been replicated to
     *       the new node.  This type of arrival should be extremely
     *       rare but we must anyway ensure that no harm is done.
     */
    Uint16 copyNode;
    /**
     * Instance key for fast access.
     */
    Uint16 lqhInstanceKey;
    /**
     *       How many local checkpoints does the fragment contain
     */
    Uint16 srChkpnr;

    /**
     *       The number of fragment replicas that will execute the log
     *       records in this round of executing the fragment
     *       log.  Maximum four is possible.
     */
    Uint8 execSrNoReplicas;

    /**
     * 0 = undefined i.e fragStatus != ACTIVE_CREATION
     * 1 = yes
     * 2 = no
     */
    enum ActiveCreat {
      AC_NORMAL = 0,  // fragStatus != ACTIVE_CREATION
      AC_IGNORED = 1, // Operation that got ignored during NR
      AC_NR_COPY = 2  // Operation that got performed during NR
    };
    Uint8 m_copy_started_state; 

    /**
     *       This variable contains what type of replica this fragment
     *       is.  Two types are possible:
     *       - Primary/Backup replica = 0
     *       - Stand-by replica = 1
     *
     *       It is not possible to distinguish between primary and
     *       backup on a fragment.
     *       This can only be done per transaction.
     *       DIH can change from primary to backup without informing
     *       the various replicas about this change.
     */
    Uint8 fragCopy;
    /**
     *       This is the last fragment distribution key that we have
     *       heard of.
     */
    Uint8 fragDistributionKey;
    Uint8  srNoLognodes;
    /**
     *       Table type.
     */
    Uint8 tableType;
    /**
     * LCP_FRAG_ORD info for the c_queued_lcp_frag_ord queue.
     */
    enum LcpExecutionState {
      LCP_QUEUED = 0,
      LCP_EXECUTING = 1,
      LCP_EXECUTED = 2,
      LCP_EXECUTED_BY_CREATE_TABLE = 3
    };

    /*
       Usage counters. Except for m_queuedScanCount, these only count 'user'
       operations, i.e. those directly initiated from the ndbapi, and not
       'internal' operations, such as those used for LCPs.
     */
    struct UsageStat {
      // Number of key read operations.
      Uint64 m_readKeyReqCount;

      // Number of inserts.
      Uint64 m_insKeyReqCount;

      // Number of updates.
      Uint64 m_updKeyReqCount;
      /*
        Number of write operations, meaning 'update' if key exists, and 'insert'
        otherwise.
      */
      Uint64 m_writeKeyReqCount;

      // Number of deletes
      Uint64 m_delKeyReqCount;

      /*
        Number of key operations refused by the LDM due to either:
        - no matching key for update/delete.
        - key exists already for insert.
        - operation rejected by interpreted program.
      */
      Uint64 m_keyRefCount;

      // Number of attrinfo words in key operations.
      Uint64 m_keyReqAttrWords;

      // Number of keyinfo words in key operations.
      Uint64 m_keyReqKeyWords;

      // Total size of interpreter programs for key operations.
      Uint64 m_keyProgramWords;

      // Number of interpreter instructions executed for key operations.
      Uint64 m_keyInstructionCount;

      // Number of words returned to client due to key operations.
      Uint64 m_keyReqWordsReturned;

      /**
       * There are no scans during node restarts, thus we reuse these
       * variables to track progress on node restart for a fragment.
       */
      // Number of fragment scans requested.
      union {
        Uint64 m_scanFragReqCount;
        Uint64 m_fragCopyRowsIns;
      };

      /*
        The number of rows examined during scans. Some of these may have been
        rejected by the interpreted program (i.e. a pushed condition), and
        thus not been returned to the client.
      */
      union {
        Uint64 m_scanRowsExamined;
        Uint64 m_fragCopyRowsDel;
      };

      // Number of scan rows returned to the client.
      union {
        Uint64 m_scanRowsReturned;
        Uint64 m_fragBytesCopied;
      };

      // Number of words returned to client due to scans.
      Uint64 m_scanWordsReturned;

      // Total size of interpreter programs for scans.
      Uint64 m_scanProgramWords;

      // Total size of scan bounds (for ordered index scans).
      Uint64 m_scanBoundWords;

      // Number of interpreter instructions executed for scans.
      Uint64 m_scanInstructionCount;

      // Total number of scans queued (including those from internal clients.
      Uint64 m_queuedScanCount;

      // Set all counters to zero.
      void init() { memset(this, 0, sizeof *this); }
    };
    Uint32 lcp_frag_ord_lcp_no;
    Uint32 lcp_frag_ord_lcp_id;

    /**
     * Fragment was was inserted into LCP fragment queue by a CREATE TABLE
     * statement. This variable is set to true only when this insertion
     * happens when no LCP is ongoing.
     */
    bool m_create_table_insert_lcp;
    /**
     * This variable is always set when inserted into LCP fragment queue by
     * a CREATE TABLE statement. It is cleared when a LCP_FRAG_ORD is received
     * for the fragment. Thus by checking this variable at completion of
     * fragment LCP we know whether to report LCP_FRAG_REP or not.
     */
    bool m_create_table_flag_lcp_frag_ord;

    LcpExecutionState lcp_frag_ord_state;
    UsageStat m_useStat;
    Uint8 m_copy_complete_flag;
    /**
     * To keep track of which fragment have started the
     * current local LCP we have a value of 0 or 1. If
     * current local LCP is 0 the fragment will have 0
     * to indicate it has been started and 1 indicating
     * that it hasn't started yet.
     * The value is initialised to 0 and the value of the
     * first local LCP is 1.
     */
    Uint8 m_local_lcp_instance_started;

    /**
     *        Last GCI for executing the fragment log in this phase.
     */
    UintR execSrLastGci[4];
    /**
     *       Start GCI for executing the fragment log in this phase.
     */
    UintR execSrStartGci[4];
    /**
     *       Requesting user pointer for executing the fragment log in
     *       this phase
     */
    UintR execSrUserptr[4];
    /**
     *       The LCP identifier of the LCP's. 
     *       =0 means that the LCP number has not been stored.
     *       The LCP identifier is supplied by DIH when starting the LCP.   
     */

    UintR srLastGci[4];
    UintR srStartGci[4];
    /**
     *       The EXEC_SR variables are used to keep track of which fragments  
     *       that are interested in being executed as part of executing the    
     *       fragment loop. 
     *       It is initialised for every phase of executing the 
     *       fragment log (the fragment log can be executed upto four times).  
     *                                                                         
     *       Each execution is capable of executing the log records on four    
     *       fragment replicas.                                                
     */
    /**
     *       Requesting block reference for executing the fragment log
     *       in this phase.
     */
    BlockReference execSrBlockref[4];
    Uint16 srLqhLognode[4];

    NdbMutex frag_mutex;
#ifdef DEBUG_FRAGMENT_LOCK
    Uint16 lock_line[LOCK_LINE_MASK + 1];
    Uint32 lock_line_index;
#endif
    struct NdbCondition frag_write_cond;
    struct NdbCondition frag_read_cond;
  };
  typedef Ptr64<Fragrecord> FragrecordPtr;
  typedef RecordPool64<RWPool64<Fragrecord> > Fragrecord_pool;
  typedef DLFifo64List<Fragrecord_pool> Fragrecord_fifo;
  RSS_OP_COUNTER(cnoOfAllocatedFragrec);
  RSS_OP_SNAPSHOT(cnoOfAllocatedFragrec);
  Uint32 c_num_fragments;
  
  /* $$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$ */
  /* $$$$$$$                GLOBAL CHECKPOINT RECORD                  $$$$$$ */
  /* $$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$ */
  /**
   *       This record describes a global checkpoint that is
   *       completed.  It waits for all log records belonging to this
   *       global checkpoint to be saved on disk.
   */
  struct GcpRecord {
    /**
     *       The file number within each log part where the log was
     *       located when gcp_savereq was received. The last record
     *       belonging to this global checkpoint is certainly before
     *       this place in the log. We could come even closer but it
     *       would cost performance and doesn't seem like a good
     *       idea. This is simple and it works.
     */
    Uint16 gcpFilePtr[NDB_MAX_LOG_PARTS];
    /**
     *       The page number within the file for each log part.
     */
    Uint16 gcpPageNo[NDB_MAX_LOG_PARTS];
    /**
     *       The word number within the last page that was written for
     *       each log part.
     */
    Uint16 gcpWordNo[NDB_MAX_LOG_PARTS];
    /**
     *       The identity of this global checkpoint.
     */
    UintR gcpId;
    /**
     *       The state of this global checkpoint, one for each log part.
     */
    Uint8 gcpLogPartState[NDB_MAX_LOG_PARTS];
    /**
     *       The sync state of this global checkpoint, one for each
     *       log part.
     */
    Uint8 gcpSyncReady[NDB_MAX_LOG_PARTS];
    /**
     *       User pointer of the sender of gcp_savereq (= master DIH).
     */
    UintR gcpUserptr;
    /**
     *       Block reference of the sender of gcp_savereq
     *       (= master DIH).
     */
    BlockReference gcpBlockref;
  };  // Size 44 bytes
  typedef Ptr<GcpRecord> GcpRecordPtr;

  struct HostRecord {
    Bitmask<(MAX_NDBMT_LQH_WORKERS+1+31)/32> lqh_pack_mask;
    Bitmask<(MAX_NDBMT_TC_WORKERS+1+31)/32> tc_pack_mask;
    struct PackedWordsContainer lqh_pack[MAX_NDBMT_LQH_WORKERS+1];
    struct PackedWordsContainer tc_pack[MAX_NDBMT_TC_WORKERS+1];
    Uint8 inPackedList;
    Uint8 nodestatus;
  };
  typedef Ptr<HostRecord> HostRecordPtr;

  /* $$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$ */
  /* $$$$$$               LOCAL CHECKPOINT SUPPORT RECORD            $$$$$$$ */
  /* $$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$ */
  /**
   *      This record contains the information about an outstanding
   *      request to TUP or ACC. Used for both local checkpoints and
   *      system restart.
   */
  struct LcpLocRecord {
    enum LcpLocstate {
      IDLE = 0,
      WAIT_TUP_PREPLCP = 1,
      WAIT_LCPHOLDOP = 2,
      HOLDOP_READY = 3,
      ACC_WAIT_STARTED = 4,
      ACC_STARTED = 5,
      ACC_COMPLETED = 6,
      TUP_WAIT_STARTED = 7,
      TUP_STARTED = 8,
      TUP_COMPLETED = 9,
      SR_ACC_STARTED = 10,
      SR_TUP_STARTED = 11,
      SR_ACC_COMPLETED = 12,
      SR_TUP_COMPLETED = 13
    };
    LcpLocstate lcpLocstate;
    Uint32 lcpRef;
  };  // 28 bytes
  typedef Ptr<LcpLocRecord> LcpLocRecordPtr;

  /* $$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$ */
  /* $$$$$$$              LOCAL CHECKPOINT RECORD                    $$$$$$$ */
  /* $$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$ */
  /**
   *       This record contains the information about a local
   *       checkpoint that is ongoing. This record is also used as a
   *       system restart record.
   */
  struct LcpRecord {
    enum LcpState {
      LCP_IDLE = 0,
      LCP_COMPLETED = 1,
      LCP_PREPARING = 2,
      LCP_PREPARED = 3,
      LCP_CHECKPOINTING = 4
    };

    LcpState lcpPrepareState;
    LcpState lcpRunState;
    bool firstFragmentFlag;
    bool lastFragmentFlag;

    /**
     * This variable is set to true when starting a new LCP AND
     * there are fragments inserted into the LCP queue already.
     * Those have been inserted by CREATE TABLE statements and
     * need to be executed fully before any other fragments have
     * their LCPs executed.
     */
    bool m_early_lcps_need_synch;

    /**
     * This is set to true when sending WAIT_LCP_IDLE_REQ and
     * cleared again when WAIT_LCP_IDLE_CONF is received. It ensures
     * that we don't start any new fragment LCPs while we are waiting
     * for the previous ones to be completed.
     */
    bool m_wait_early_lcp_synch;

    struct FragOrd {
      Uint64 fragPtrI;
      LcpFragOrd lcpFragOrd;
    };
    FragOrd currentPrepareFragment;
    FragOrd currentRunFragment;

    Uint32 m_outstanding;

    Uint64 m_no_of_records;
    Uint64 m_no_of_bytes;
  };
  typedef Ptr<LcpRecord> LcpRecordPtr;

  struct IOTracker {
    static constexpr Uint32 SAMPLE_TIME = 128;          // millis
    static constexpr Uint32 SLIDING_WINDOW_LEN = 1024;  // millis
    static constexpr Uint32 SLIDING_WINDOW_HISTORY_LEN = 8;

    void init(Uint32 partNo);
    Uint32 m_log_part_no;
    Uint32 m_current_time;

    /**
     * Keep sliding window of measurement
     */
    Uint32 m_save_pos;  // current pos in array
    Uint32 m_save_written_bytes[SLIDING_WINDOW_HISTORY_LEN];
    Uint32 m_save_elapsed_millis[SLIDING_WINDOW_HISTORY_LEN];

    /**
     * Current sum of sliding window
     */
    Uint32 m_curr_elapsed_millis;
    Uint64 m_curr_written_bytes;

    /**
     * Currently outstanding bytes
     */
    Uint64 m_sum_outstanding_bytes;

    /**
     * How many times did we pass lag-threshold
     */
    Uint32 m_lag_cnt;

    /**
     * How many seconds of writes are we lagging
     */
    Uint32 m_lag_in_seconds;

    /**
     * bytes send during current sample
     */
    Uint64 m_sample_sent_bytes;

    /**
     * bytes completed during current sample
     */
    Uint64 m_sample_completed_bytes;

    /**
     * bytes completed since last report
     */
    Uint64 m_redo_written_bytes;

    int tick(Uint32 instance, Uint32 now, Uint32 maxlag, Uint32 maxlag_cnt);
    void send_io(Uint32 bytes);
    void complete_io(Uint32 bytes);
    Uint32 get_lag_cnt() { return m_lag_cnt; }
    Uint32 get_lag_in_seconds() { return m_lag_in_seconds; }
    Uint64 get_and_reset_redo_written_bytes() {
      Uint64 redo_written_bytes = m_redo_written_bytes;
      m_redo_written_bytes = 0;
      return redo_written_bytes;
    }
  };
  bool c_is_io_lag_reported;
  bool is_ldm_instance_io_lagging();
  Uint64 report_redo_written_bytes();

  /**
   * RedoWorkStats
   *
   * Structure for tracking the work performed to recover
   * from redo
   */
  class RedoWorkStats {
   public:
    Uint64 m_pagesRead;

    Uint64 m_opsPrepared;
    Uint64 m_opsSkipped;
    Uint64 m_opsExecuted;
    Uint64 m_bytesExecuted;
    Uint32 m_gcisExecuted;

    RedoWorkStats()
        : m_pagesRead(0),
          m_opsSkipped(0),
          m_opsExecuted(0),
          m_bytesExecuted(0),
          m_gcisExecuted(0) {}
  };

  /**
   * LCPFragWatchdog
   *
   * Structure tracking state of LCP fragment watchdog.
   * This watchdog polls the state of the current LCP fragment
   * scan to ensure that forward progress is maintained at
   * a minimal rate.
   * It only continues running while this LQH instance
   * thinks a fragment scan is ongoing
   */
  struct LCPFragWatchdog {
    static constexpr Uint32 PollingPeriodMillis = 1000; /* 10s */
    Uint32 WarnElapsedWithNoProgressMillis; /* LCP Warn, milliseconds */
    Uint32 MaxElapsedWithNoProgressMillis;  /* LCP Fail, milliseconds */
    Uint32 MaxGcpWaitLimitMillis;           /* Extra time for GCP completion */

    SimulatedBlock *block;

    /* Should the watchdog be running? */
    bool scan_running;

    /* Is there an active thread? */
    bool thread_active;

    /* LCP position and state info from Backup block */
    LcpStatusConf::LcpState lcpState;
    Uint32 tableId;
    Uint32 fragId;
    Uint64 completionStatus;
    Uint32 lcpScannedPages;

    /* Total elapsed milliseconds with no LCP progress observed */
    Uint32 elapsedNoProgressMillis; /* milliseconds */
    NDB_TICKS lastChecked;          /* Last time LCP progress checked */

    /* Reinitialise the watchdog */
    void reset();

    /* Handle an LCP Status report */
    void handleLcpStatusRep(LcpStatusConf::LcpState repLcpState,
                            Uint32 repTableId, Uint32 repFragId,
                            Uint64 repCompletionStatus,
                            Uint32 repLcpScannedPages);
  };

  LCPFragWatchdog c_lcpFragWatchdog;

  /***********************************************************
   * MODULE: Redo Page Cache
   *
   *   When running redo, current codes scan log until finding a commit
   *     record (for an operation). The commit record contains a back-pointer
   *     to a prepare-record.
   *
   *   If the prepare record is inside the 512k window that is being read
   *     from redo-log, the access is quick.
   *
   *   But it's not, then the following sequence is performed
   *     [file-open]?[page-read][execute-log-record][file-close]?[release-page]
   *
   *   For big (or long running) transactions this becomes very inefficient
   *
   *   The RedoPageCache changes this so that the pages that are not released
   *     in sequence above, but rather put into a LRU (using RedoBuffer)
   */

  /**
   * This is a "dummy" struct that is used when
   *  putting LogPageRecord-entries into lists/hashes
   */
  struct RedoCacheLogPageRecord {
    RedoCacheLogPageRecord() {}
    /**
     * NOTE: These numbers must match page-header definition
     */
    Uint32 header0[15];
    Uint32 m_page_no;
    Uint32 m_file_no;
    Uint32 header1[5];
    Uint32 m_part_no;
    Uint32 nextList;
    Uint32 nextHash;
    Uint32 prevList;
    Uint32 prevHash;
    Uint32 rest[8192 - 27];

    inline bool equal(const RedoCacheLogPageRecord &p) const {
      return (p.m_part_no == m_part_no) && (p.m_page_no == m_page_no) &&
             (p.m_file_no == m_file_no);
    }

    inline Uint32 hashValue() const {
      return (m_part_no << 24) + (m_file_no << 16) + m_page_no;
    }
  };
  typedef ArrayPool<RedoCacheLogPageRecord> RedoCacheLogPageRecord_pool;
  typedef DLHashTable<RedoCacheLogPageRecord_pool> RedoCacheLogPageRecord_hash;
  typedef DLCFifoList<RedoCacheLogPageRecord_pool> RedoCacheLogPageRecord_fifo;

  /* $$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$ */
  /* $$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$ */
  /*                                                                          */
  /*       THE RECORDS THAT START BY LOG_ ARE A PART OF THE LOG MANAGER.      */
  /*       THESE RECORDS ARE USED TO HANDLE THE FRAGMENT LOG.                 */
  /*                                                                          */
  /* $$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$ */
  /* $$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$ */
  /* $$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$ */
  /* $$$$$$$                       LOG RECORD                         $$$$$$$ */
  /*                                                                          */
  /* $$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$ */
  /*       THIS RECORD IS ALIGNED TO BE 256 BYTES.                            */
  /* $$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$ */
  /**
   *       This record describes the current state of a log.
   *       A log consists of a number of log files.
   *       These log files are described by the log file record.
   *
   *       There will be 4 sets of log files.
   *       Different tables will use different log files dependent
   *       on the table id.
   *       This  ensures that more than one outstanding request can
   *       be sent to the file system.
   *       The log file to use is found by performing a very simple hash
   *       function.
   */
  struct TcConnectionrec;

  struct LogPartRecord {
    enum LogPartState {
      IDLE = 0,                      ///< Nothing happens at the moment
      ACTIVE = 1,                    ///< An operation is active logging
      SR_FIRST_PHASE = 2,            ///< Finding the end of the log and
                                     ///< the information about global
                                     ///< checkpoints in the log is ongoing.
      SR_FIRST_PHASE_COMPLETED = 3,  ///< First phase completed
      SR_THIRD_PHASE_STARTED = 4,    ///< Executing fragment log is in 3rd ph
      SR_THIRD_PHASE_COMPLETED = 5,
      SR_FOURTH_PHASE_STARTED = 6,  ///< Finding the log tail and head
                                    ///< is the fourth phase.
      SR_FOURTH_PHASE_COMPLETED = 7
    };
    enum WaitWriteGciLog { WWGL_TRUE = 0, WWGL_FALSE = 1 };
    enum LogExecState {
      LES_IDLE = 0,
      LES_SEARCH_STOP = 1,
      LES_SEARCH_START = 2,
      LES_EXEC_LOG = 3,
      LES_EXEC_LOG_NEW_MBYTE = 4,
      LES_EXEC_LOG_NEW_FILE = 5,
      LES_EXEC_LOGREC_FROM_FILE = 6,
      LES_EXEC_LOG_COMPLETED = 7,
      LES_WAIT_READ_EXEC_SR_NEW_MBYTE = 8,
      LES_WAIT_READ_EXEC_SR = 9,
      LES_EXEC_LOG_INVALIDATE = 10
    };

    NdbMutex m_log_part_mutex;

    /**
     * IO tracker...
     */
    struct IOTracker m_io_tracker;

    RedoWorkStats m_redoWorkStats;

    Uint64 m_total_written_words;
    Uint64 m_last_total_written_words;

    /**
     * Keep track of number of words that will eventually have to
     * be written to the REDO log as COMMIT log messages and
     * ABORT log messages. This ensures that we won't run out
     * of REDO log in COMMIT and ABORT processing.
     */
    Uint64 m_committed_words;

    /**
     *       Is a CONTINUEB(ZLOG_LQHKEYREQ) signal sent and
     *       outstanding. We do not want several instances of this
     *       signal out in the air since that would create multiple
     *       writers of the list.
     */
    UintR LogLqhKeyReqSent;
    /**
     *       Contains the current log file where log records are
     *       written.  During system restart it is used to indicate the
     *       last log file.
     */
    UintR currentLogfile;
    /**
     *       The log file used to execute log records from far behind.
     */
    UintR execSrExecLogFile;
    /**
     *       The currently executing prepare record starts in this log
     *       page. This variable is used to enable that a log record is
     *       executed multiple times in execution of the log.
     */
    UintR execSrLogPage;
    /**
     *       This variable keeps track of the lfo record where the
     *       pages that were read from disk when an operations log
     *       record were not found in the main memory buffer for log
     *       pages.
     */
    UintR execSrLfoRec;
    /**
     *       The starting page number when reading log from far behind.
     */
    UintR execSrStartPageNo;
    /**
     *       The last page number when reading log from far behind.
     */
    UintR execSrStopPageNo;
    /**
     *       Contains a reference to the first log file, file number 0.
     */
    UintR firstLogfile;
    /**
     *       The first reference to a set of 8 pages. These are used
     *       during execution of the log to keep track of which pages
     *       are in memory and which are not.
     */
    UintR firstPageRef;
    /**
     *       This variable contains the global checkpoint record
     *       waiting for disk writes to complete.
     */
    UintR gcprec;
    /**
     *       The last reference to a set of 8 pages.  These are used
     *       during execution of the log to keep track of which pages
     *       are in memory and which are not.
     */
    UintR lastPageRef;

    Uint32 logPageCount;
    Uint32 firstFreeLogPage;
    Uint32 noOfFreeLogPages;
    Uint32 firstFreeLfo;
    Uint32 firstFreeLogFile;

    struct OperationQueue {
      void init() { firstElement = lastElement = nullptr; }
      bool isEmpty() const { return firstElement == nullptr; }
      TcConnectionrec *firstElement;
      TcConnectionrec *lastElement;
    };

    /**
     * Booked REDO log buffer space by operations sent to other
     * LDM instances. Tracking this ensures that we can guarantee
     * that those signals can always succeed in finding buffer
     * space for their REDO log writes.
     *
     * Measured in words.
     */
    Uint64 m_booked_redo_log_space;

    /**
     * operations queued waiting on REDO to prepare
     */
    struct OperationQueue m_log_prepare_queue;

    /**
     * operations queued waiting on REDO to commit/abort
     */
    struct OperationQueue m_log_complete_queue;

    /**
     *       This variable contains the oldest operation in this log
     *       part which have not been committed yet.
     */
    TcConnectionrec *firstLogTcrec;
    /**
     *       This variable contains the newest operation in this log
     *       part which have not been committed yet.
     */
    TcConnectionrec *lastLogTcrec;
    /**
     *       This variable indicates which was the last mbyte that was
     *       written before the system crashed.  Discovered during
     *       system restart.
     */
    UintR lastLogfile;
    /**
     *       This variable is used to keep track of the state during
     *       the third phase of the system restart, i.e. when
     *       LogPartRecord::logPartState ==
     *       LogPartRecord::SR_THIRD_PHASE_STARTED.
     */
    LogExecState logExecState;
    /**
     *       This variable contains the lap number of this log part.
     */
    UintR logLap;
    /**
     *       This variable contains the place to stop executing the log
     *       in this phase.
     */
    UintR logLastGci;
    /**
     *       This variable contains the place to start executing the
     *       log in this phase.
     */
    UintR logStartGci;
    /**
     *       The latest GCI completed in this log part.
     */
    UintR logPartNewestCompletedGCI;
    /**
     *       The current state of this log part.
     */
    LogPartState logPartState;

    /**
     * does current log-part have tail-problem (i.e 410)
     */
    enum {
      P_TAIL_PROBLEM = 0x1,        // 410
      P_REDO_IO_PROBLEM = 0x2,     // 1234
      P_FILE_CHANGE_PROBLEM = 0x4  // 1220
    };
    Uint32 m_log_problems;

    /**
     * Log part has logged about buffer full
     */
    Uint32 m_logged_buffer_full;

    /**
     *       A timer that is set every time a log page is sent to disk.
     *       Ensures that log pages are not kept in main memory for
     *       more than a certain time.
     */
    UintR logPartTimer;
    /**
     *       The current timer which is set by the periodic signal
     *       received by LQH
     */
    UintR logTimer;
    /**
     *       Contains the number of the log tail file and the mbyte
     *       reference within that file.  This information ensures that
     *       the tail is not overwritten when writing new log records.
     */
    UintR logTailFileNo;
    /**
     *       The TcConnectionrec used during execution of this log part.
     */
    UintR logTcConrec;
    /**
     *       The number of pages that currently resides in the main
     *       memory buffer.  It does not refer pages that are currently
     *       read from the log files.  Only to pages already read
     *       from the log file.
     */
    UintR mmBufferSize;
    /**
     *       Contains the current number of log files in this log part.
     */
    UintR noLogFiles;
    /**
     *       This variable is used only during execution of a log
     *       record.  It keeps track of in which page record a log
     *       record was started.  It is used then to deduce which
     *       pages that are dirty after that the log records on the
     *       page have been executed.
     *
     *       It is also used to find out where to write the invalidate
     *       command when that is needed.
     */
    UintR prevLogpage;
    union {
      /**
       *       The number of files remaining to gather GCI information
       *       for during system restart.  Only used if number of files
       *       is larger than 60.
       */
      UintR srRemainingFiles;

      /**
       *       The index of the file which we should start loading redo
       *       meta information from after the 'FRONTPAGE' file has been
       *       closed.
       */
      UintR srLastFileIndex;
    };
    /**
     *       The log file where to start executing the log during
     *       system restart.
     */
    UintR startLogfile;
    /**
     *       The last log file in which to execute the log during system
     *       restart.
     */
    UintR stopLogfile;
    /**
     * Number of fragments to execute in a REDO log phase by this log part.
     */
    Uint32 m_noFragmentsExecSr;
    /**
     *       This variable keeps track of when we want to write a complete
     *       gci log record but have been blocked by an ongoing log operation.
     */
    WaitWriteGciLog waitWriteGciLog;
    /**
     *       The currently executing prepare record starts in this index
     *       in the log page.
     */
    Uint16 execSrLogPageIndex;
    /**
     *       Which of the four exec_sr's in the fragment is currently executing
     */
    Uint16 execSrExecuteIndex;
    /**
     *       The number of pages executed in the current mbyte.
     */
    Uint16 execSrPagesExecuted;
    /**
     *       The number of pages read from disk that have arrived and are
     *       currently awaiting execution of the log.
     */
    Uint16 execSrPagesRead;
    /**
     *       The number of pages read from disk and currently not arrived
     *       to the block.
     */
    Uint16 execSrPagesReading;
    /**
     *       This variable refers to the new header file where we will
     *       start writing the log after a system restart have been completed.
     */
    Uint16 headFileNo;
    /**
     *       This variable refers to the page number within the header file.
     */
    Uint16 headPageNo;
    /**
     *       This variable refers to the index within the new header
     *       page.
     */
    Uint16 headPageIndex;
    /**
     *       This variables indicates which was the last mbyte in the last
     *       logfile before a system crash. Discovered during system restart.
     */
    Uint16 lastMbyte;
    /**
     *       This variable is used only during execution of a log
     *       record. It keeps track of in which file page a log
     *       record was started.  It is used if it is needed to write a
     *       dirty page to disk during log execution (this happens when
     *       commit records are invalidated).
     */
    Uint16 prevFilepage;
    /**
     *       This is used to save where we were in the execution of log
     *       records when we find a commit record that needs to be
     *       executed.
     *
     *       This variable is also used to remember the index where the
     *       log type was in the log record. It is only used in this
     *       role when finding a commit record that needs to be
     *       invalidated.
     */
    Uint16 savePageIndex;
    Uint16 logTailMbyte;
    /**
     *       The mbyte within the starting log file where to start
     *       executing the log.
     */
    Uint16 startMbyte;
    /**
     *       The last mbyte in which to execute the log during system
     *       restart.
     */
    Uint16 stopMbyte;
    /**
     *       This variable refers to the file where invalidation is
     *       occurring during system/node restart.
     */
    Uint16 invalidateFileNo;
    /**
     *       This variable refers to the page where invalidation is
     *       occurring during system/node restart.
     */
    Uint16 invalidatePageNo;
    /**
     *       For MT LQH the log part (0-3).
     */
    Uint16 logPartNo;

    /**
     * Keep track of the first invalid log page found in our search. This
     * enables us to print information about irregular writes of log pages
     * at the end of the REDO log.
     */
    Uint16 endInvalidMByteSearch;
    Uint16 firstInvalidateFileNo;
    Uint16 firstInvalidatePageNo;
    bool firstInvalidatePageFound;
    /**
     * These variables are used to quickly find the i-value of the
     * record, the block reference of the owner of the log part and
     * the pointer to the Dblqh block object owning the log part.
     * These are very useful when writing into the log part from an
     * LQH not owning the log part.
     *
     * We place it at the end of the log part record since these are
     * read-only variables after the initialisation of the log part
     * record.
     */
    LogPageRecord *logPageRecord;
    Uint32 logPageFileSize;
    Uint32 ptrI;
    BlockReference myRef;
    Dblqh *my_block;

    struct RedoPageCache {
      RedoPageCache()
          : m_hash(m_pool),
            m_lru(m_pool),
            m_hits(0),
            m_multi_page(0),
            m_multi_miss(0),
            m_first_page(0) {}
      RedoCacheLogPageRecord_hash m_hash;
      RedoCacheLogPageRecord_fifo m_lru;
      RedoCacheLogPageRecord_pool m_pool;
      Uint32 m_hits;
      Uint32 m_multi_page;
      Uint32 m_multi_miss;
      Uint32 m_first_page;
    } m_redo_page_cache;

  };  // Size 164 Bytes
  typedef Ptr<LogPartRecord> LogPartRecordPtr;

  void check_cache_page_ptr_i(LogPartRecord *logPartPtrP,
                              Uint32 cachePagePtrI) {
    ndbrequire(cachePagePtrI < logPartPtrP->logPageFileSize);
  }
  void check_log_page_ptr_i(LogPartRecord *logPartPtrP, Uint32 logPagePtrI) {
    LogPartRecord::RedoPageCache *cache = &logPartPtrP->m_redo_page_cache;
    ndbrequire(logPagePtrI >= cache->m_first_page &&
               logPagePtrI <
                   (cache->m_first_page + logPartPtrP->logPageFileSize));
  }
  Uint32 get_cache_i_val(LogPartRecord *logPartPtrP, Uint32 logPagePtrI) {
    check_log_page_ptr_i(logPartPtrP, logPagePtrI);
    return (logPagePtrI - logPartPtrP->m_redo_page_cache.m_first_page);
  }
  Uint32 get_cache_real_page_ptr_i(LogPartRecord *logPartPtrP,
                                   Uint32 cachePagePtrI) {
    check_cache_page_ptr_i(logPartPtrP, cachePagePtrI);
    return (logPartPtrP->m_redo_page_cache.m_first_page + cachePagePtrI);
  }
  /* $$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$ */
  /* $$$$$$$                      LOG FILE RECORD                     $$$$$$$ */
  /* $$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$ */
  /*       THIS RECORD IS ALIGNED TO BE 288 (256 + 32) BYTES.                 */
  /* $$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$ */
  /**
   *              This record contains information about a log file.
   *              A log file contains log records from several tables and
   *              fragments of a table. LQH can contain more than
   *              one log file to ensure faster log processing.
   *
   *              The number of pages to write to disk at a time is
   *              configurable.
   */
  struct LogFileRecord {
    LogFileRecord() {}

    enum FileChangeState {
      NOT_ONGOING = 0,
      BOTH_WRITES_ONGOING = 1,
      LAST_WRITE_ONGOING = 2,
      FIRST_WRITE_ONGOING = 3,
      WRITE_PAGE_ZERO_ONGOING = 4,
      WAIT_FOR_OPEN_NEXT_FILE = 5,
      LAST_FILEWRITE_WAITS = 6,
      FIRST_FILEWRITE_WAITS = 7
    };
    enum LogFileStatus {
      LFS_IDLE = 0,  ///< Log file record not in use
      CLOSED = 1,    ///< Log file closed
      OPENING_INIT = 2,
      OPEN_SR_FRONTPAGE = 3,   ///< Log file opened as part of system
                               ///< restart.  Open file 0 to find
                               ///< the front page of the log part.
      OPEN_SR_LAST_FILE = 4,   ///< Open last log file that was written
                               ///< before the system restart.
      OPEN_SR_NEXT_FILE = 5,   ///< Open a log file which is 16 files
                               ///< backwards to find the next
                               ///< information about GCPs.
      OPEN_EXEC_SR_START = 6,  ///< Log file opened as part of
                               ///< executing
                               ///< log during system restart.
      OPEN_EXEC_SR_NEW_MBYTE = 7,
      OPEN_SR_FOURTH_PHASE = 8,
      OPEN_SR_FOURTH_NEXT = 9,
      OPEN_SR_FOURTH_ZERO = 10,
      OPENING_WRITE_LOG = 11,  ///< Log file opened as part of writing
                               ///< log during normal operation.
      OPEN_EXEC_LOG = 12,
      CLOSING_INIT = 13,
      CLOSING_SR = 14,       ///< Log file closed as part of system
                             ///< restart.  Currently trying to
                             ///< find where to start executing the
                             ///< log
      CLOSING_EXEC_SR = 15,  ///< Log file closed as part of
                             ///< executing log during system restart
      CLOSING_EXEC_SR_COMPLETED = 16,
      CLOSING_WRITE_LOG = 17,  ///< Log file closed as part of writing
                               ///< log during normal operation.
      CLOSING_EXEC_LOG = 18,
      OPEN_INIT = 19,
      OPEN = 20,  ///< Log file open
      OPEN_SR_READ_INVALIDATE_PAGES = 21,
      CLOSE_SR_READ_INVALIDATE_PAGES = 22,
      OPEN_SR_WRITE_INVALIDATE_PAGES = 23,
      CLOSE_SR_WRITE_INVALIDATE_PAGES = 24,
      OPEN_SR_READ_INVALIDATE_SEARCH_FILES = 25,
      CLOSE_SR_READ_INVALIDATE_SEARCH_FILES = 26,
      CLOSE_SR_READ_INVALIDATE_SEARCH_LAST_FILE = 27
#ifndef NO_REDO_OPEN_FILE_CACHE
      ,
      OPEN_EXEC_LOG_CACHED = 28,
      CLOSING_EXEC_LOG_CACHED = 29
#endif
      ,
      CLOSING_SR_FRONTPAGE = 30
    };

    /**
     *       When a new mbyte is started in the log we have to find out
     *       how far back in the log we still have prepared operations
     *       which have been neither committed or aborted.  This variable
     *       keeps track of this value for each of the mbytes in this
     *       log file.  This is used in writing down these values in the
     *       header of each log file.  That information is used during
     *       system restart to find the tail of the log.
     */
    UintR *logLastPrepRef;
    /**
     *       The max global checkpoint completed before the mbyte in the
     *       log file was started.  One variable per mbyte.
     */
    UintR *logMaxGciCompleted;
    /**
     *       The max global checkpoint started before the mbyte in the log
     *       file was started.  One variable per mbyte.
     */
    UintR *logMaxGciStarted;
    /**
     *       This variable contains the file name as needed by the file
     *       system when opening the file.
     */
    UintR fileName[4];
    /**
     *       This variable has a reference to the log page which is
     *       currently in use by the log.
     */
    UintR currentLogpage;
    /**
     *       The number of the current mbyte in the log file.
     */
    UintR currentMbyte;
    /**
     *       This variable is used when changing files.  It is to find
     *       out when both the last write in the previous file and the
     *       first write in this file has been completed.  After these
     *       writes have completed the variable keeps track of when the
     *       write to page zero in file zero is completed.
     */
    FileChangeState fileChangeState;
    /**
     *       The number of the file within this log part.
     */
    UintR fileNo;
    /**
     *       This variable shows where to read/write the next pages into
     *       the log.  Used when writing the log during normal operation
     *       and when reading the log during system restart.  It
     *       specifies the page position where each page is 8 kbyte.
     */
    UintR filePosition;
    /**
     *       This contains the file pointer needed by the file system
     *       when reading/writing/closing and syncing.
     */
    UintR fileRef;
    /**
     *       The head of the pages waiting for shipment to disk.
     *       They are filled with log info.
     */
    UintR firstFilledPage;
    /**
     *       A list of active read/write operations on the log file.
     *       Operations are always put in last and the first should
     *       always complete first.
     */
    UintR firstLfo;
    UintR lastLfo;
    /**
     *       The tail of the pages waiting for shipment to disk.
     *       They are filled with log info.
     */
    UintR lastFilledPage;
    /**
     *       This variable keeps track of the last written page in the
     *       file while writing page zero in file zero when changing log
     *       file.
     */
    UintR lastPageWritten;
    /**
     *       This variable keeps track of the last written word in the
     *       last page written in the file while writing page zero in
     *       file zero when changing log file.
     */
    UintR lastWordWritten;
    /**
     *       This variable contains the last word written in the last page.
     */
    LogFileStatus logFileStatus;
    /**
     *       A reference to page zero in this file.
     *       This page is written before the file is closed.
     */
    UintR logPageZero;
    /**
     *       This variable contains a reference to the record describing
     *       this log part.   One of four records (0,1,2 or 3).
     */
    UintR logPartRec;
    /**
     *       Next free log file record or next log file in this log.
     */
    UintR nextLogFile;
    /**
     *       The previous log file.
     */
    UintR prevLogFile;
    /**
     *       The number of remaining words in this mbyte of the log file.
     */
    UintR remainingWordsInMbyte;
    /**
     *       The current file page within the current log file. This is
     *       a reference within the file and not a reference to a log
     *       page record.  It is used to deduce where log records are
     *       written.  Particularly completed gcp records and prepare log
     *       records.
     */
    Uint16 currentFilepage;
    /**
     *       The number of pages in the list referenced by
     *       LOG_PAGE_BUFFER.
     */
    Uint16 noLogpagesInBuffer;

#ifndef NO_REDO_OPEN_FILE_CACHE
    Uint32 nextList;
    Uint32 prevList;
#endif
  };  // Size 288 bytes
  typedef Ptr<LogFileRecord> LogFileRecordPtr;
  typedef ArrayPool<LogFileRecord> LogFileRecord_pool;
  typedef DLCFifoList<LogFileRecord_pool> LogFileRecord_fifo;

  /* $$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$ */
  /* $$$$$$$                      LOG OPERATION RECORD                $$$$$$$ */
  /* $$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$ */
  /**
   * This record contains a currently active file operation
   * that has started by the log module.
   */
  struct LogFileOperationRecord {
    enum LfoState {
      IDLE = 0,               ///< Operation is not used at the moment
      INIT_WRITE_AT_END = 1,  ///< Write in file so that it grows to
                              ///< 16 Mbyte
      INIT_FIRST_PAGE = 2,    ///< Initialise the first page in a file
      WRITE_GCI_ZERO = 3,
      WRITE_INIT_MBYTE = 4,
      WRITE_DIRTY = 5,
      READ_SR_FRONTPAGE = 6,  ///< Read page zero in file zero during
                              ///< system restart
      READ_SR_LAST_FILE = 7,  ///< Read page zero in last file open
                              ///< before system crash
      READ_SR_NEXT_FILE = 8,  ///< Read 60 files backwards to find
                              ///< further information GCPs in page
                              ///< zero
      READ_SR_LAST_MBYTE = 9,
      READ_EXEC_SR = 10,
      READ_EXEC_LOG = 11,
      READ_SR_FOURTH_PHASE = 12,
      READ_SR_FOURTH_ZERO = 13,
      FIRST_PAGE_WRITE_IN_LOGFILE = 14,
      LAST_WRITE_IN_FILE = 15,
      WRITE_PAGE_ZERO = 16,
      ACTIVE_WRITE_LOG = 17,  ///< A write operation during
                              ///< writing of log
      READ_SR_INVALIDATE_PAGES = 18,
      WRITE_SR_INVALIDATE_PAGES = 19,
      WRITE_SR_INVALIDATE_PAGES_UPDATE_PAGE0 = 20,
      READ_SR_INVALIDATE_SEARCH_FILES = 21
    };
    /**
     * We have to remember the log pages read.
     * Otherwise we cannot build the linked list after the pages have
     * arrived to main memory.
     *
     * readExecSr sends 8 pages that need to be remembered in logPageArray.
     * readExecLog supports sending up to 9 pages.
     */
    static constexpr unsigned LOG_PAGE_ARRAY_SIZE = 9;
    UintR logPageArray[LOG_PAGE_ARRAY_SIZE];
    /**
     * A list of the pages that are part of this active operation.
     */
    UintR firstLfoPage;
    /**
     * A timer to ensure that records are not lost.
     */
    UintR lfoTimer;
    /**
     * The word number of the last written word in the last during
     * a file write.
     */
    UintR lfoWordWritten;
    /**
     * This variable contains the state of the log file operation.
     */
    LfoState lfoState;
    /**
     * The log file that the file operation affects.
     */
    UintR logFileRec;

    /* Log part record this Log file operation record belongs to */
    Uint32 logPartPtrI;

    /**
     * The log file operations on a file are kept in a linked list.
     */
    UintR nextLfo;
    /**
     * The page number of the first read/written page during a file
     * read/write.
     */
    Uint16 lfoPageNo;
    /**
     * The number of pages written or read during an operation to
     * the log file.
     */
    Uint16 noPagesRw;
  };  // 92 bytes
  typedef Ptr<LogFileOperationRecord> LogFileOperationRecordPtr;

  /* $$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$ */
  /* $$$$$$$                      LOG PAGE RECORD                     $$$$$$$ */
  /* $$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$$ */
  /**
   *    These are the 8 k pages used to store log records before storing
   *    them in the file system.
   *    Since 64 kbyte is sent to disk at a time it is necessary to have
   *    at least 4*64 kbytes of log pages.
   *    To handle multiple outstanding requests we need some additional pages.
   *    Thus we allocate 1 mbyte to ensure that we do not get problems with
   *    insufficient number of pages.
   */
  struct LogPageRecord {
    /**
     * This variable contains the pages that are sent to disk.
     *
     * All pages contain a header of 12 words:
     * - WORD 0:  CHECKSUM             Calculated before storing on disk and
     *                                 checked when read from disk.
     * - WORD 1:  LAP                  How many wraparounds have the log
     *                                 experienced since initial start of the
     *                                 system.
     * - WORD 2:  MAX_GCI_COMPLETED    Which is the maximum gci which have
     *                                 completed before this page. This
     *                                 gci will not be found in this
     *                                 page and hereafter in the log.
     * - WORD 3:  MAX_GCI_STARTED      The maximum gci which have started
     *                                 before this page.
     * - WORD 4:  NEXT_PAGE            Pointer to the next page.
     *                                 Only used in main memory
     * - WORD 5:  PREVIOUS_PAGE        Pointer to the previous page.
     *                                 Currently not used.
     * - WORD 6:  VERSION              NDB version that wrote the page.
     * - WORD 7:  NO_LOG_FILES         Number of log files in this log part.
     * - WORD 8:  CURRENT PAGE INDEX   This keeps track of where we are in the
     *                                 page.
     *                                 This is only used when pages is in
     *                                 memory.
     * - WORD 9:  OLD PREPARE FILE NO  This keeps track of the oldest prepare
     *                                 operation still alive (not committed
     *                                 or aborted) when this mbyte started.
     * - WORD 10: OLD PREPARE PAGE REF File page reference within this file
     *                                 number.
     *                                 Page no + Page index.
     *                                 If no prepare was alive then these
     *                                 values points this mbyte.
     * - WORD 11: DIRTY FLAG            = 0 means not dirty and
     *                                  = 1 means the page is dirty.
     *                                 Is used when executing log when
     *                                 a need to write invalid commit
     *                                 records arise.
     *
     * The remaining 2036 words are used for log information, i.e.
     * log records.
     *
     * A log record on this page has the following layout:
     * - WORD 0: LOG RECORD TYPE
     *     The following types are supported:
     *     - PREPARE OPERATION       An operation not yet committed.
     *     - NEW PREPARE OPERATION   A prepared operation already
     *                               logged is inserted
     *                               into the log again so that the
     *                               log tail can be advanced.
     *                               This can happen when a transaction is
     *                               committed for a long time.
     *     - ABORT TRANSACTION       A previously prepared transaction
     *                               was aborted.
     *     - COMMIT TRANSACTION      A previously prepared transaction
     *                               was committed.
     *     - INVALID COMMIT          A previous commit record was
     *                               invalidated by a
     *                               subsequent system restart.
     *                               A log record must be invalidated
     *                               in a system restart if it belongs
     *                               to a global checkpoint id which
     *                               is not included in the system
     *                               restart.
     *                               Otherwise it will be included in
     *                               a subsequent system restart since
     *                               it will then most likely belong
     *                               to a global checkpoint id which
     *                               is part of that system
     *                               restart.
     *                               This is not a correct behaviour
     *                               since this operation is lost in a
     *                               system restart and should not
     *                               reappear at a later system
     *                               restart.
     *     - COMPLETED GCI           A GCI has now been completed.
     *     - FRAGMENT SPLIT          A fragment has been split
     *                               (not implemented yet)
     *     - FILE DESCRIPTOR         This is always the first log record
     *                               in a file.
     *                               It is always placed on page 0 after
     *                               the header.
     *                               It is written when the file is
     *                               opened and when the file is closed.
     *     - NEXT LOG RECORD         This log record only records where
     *                               the next log record starts.
     *     - NEXT MBYTE RECORD       This log record specifies that there
     *                               are no more log records in this mbyte.
     *
     *
     * A FILE DESCRIPTOR log record continues as follows:
     * - WORD 1: NO_LOG_DESCRIPTORS  This defines the number of
     *                               descriptors of log files that
     *                               will follow hereafter (max 32).
     *                               the log descriptor will describe
     *                               information about
     *                               max_gci_completed,
     *                               max_gci_started and log_lap at
     *                               every 1 mbyte of the log file
     *                               since a log file is 16 mbyte
     *                               always, i need 16 entries in the
     *                               array with max_gci_completed,
     *                               max_gci_started and log_lap. thus
     *                               32 entries per log file
     *                               descriptor (max 32*48 = 1536,
     *                               always fits in page 0).
     * - WORD 2: LAST LOG FILE       The number of the log file currently
     *                               open.  This is only valid in file 0.
     * - WORD 3 - WORD 18:           MAX_GCI_COMPLETED for every 1 mbyte
     *                               in this log file.
     * - WORD 19 - WORD 34:          MAX_GCI_STARTED for every 1 mbyte
     *                               in this log file.
     *
     * Then it continues for NO_LOG_DESCRIPTORS until all subsequent
     * log files (max 32) have been properly described.
     *
     *
     * A PREPARE OPERATION log record continues as follows:
     * - WORD 1: LOG RECORD SIZE
     * - WORD 2: HASH VALUE
     * - WORD 3: SCHEMA VERSION
     * - WORD 4: OPERATION TYPE
     *            = 0 READ,
     *            = 1 UPDATE,
     *            = 2 INSERT,
     *            = 3 DELETE
     * - WORD 5: NUMBER OF WORDS IN ATTRINFO PART
     * - WORD 6: KEY LENGTH IN WORDS
     * - WORD 7 - (WORD 7 + KEY_LENGTH - 1)                 The tuple key
     * - (WORD 7 + KEY_LENGTH) -
     *   (WORD 7 + KEY_LENGTH + ATTRINFO_LENGTH - 1)        The attrinfo
     *
     * A log record can be spread in several pages in some cases.
     * The next log record always starts immediately after this log record.
     * A log record does however never traverse a 1 mbyte boundary.
     * This is used to ensure that we can always come back if something
     * strange occurs in the log file.
     * To ensure this we also have log records which only records
     * the next log record.
     *
     *
     * A COMMIT TRANSACTION log record continues as follows:
     * - WORD 1: TRANSACTION ID PART 1
     * - WORD 2: TRANSACTION ID PART 2
     * - WORD 3: FRAGMENT ID OF THE OPERATION
     * - WORD 4: TABLE ID OF THE OPERATION
     * - WORD 5: THE FILE NUMBER OF THE PREPARE RECORD
     * - WORD 6: THE STARTING PAGE NUMBER OF THE PREPARE RECORD
     * - WORD 7: THE STARTING PAGE INDEX OF THE PREPARE RECORD
     * - WORD 8: THE STOP PAGE NUMBER OF THE PREPARE RECORD
     * - WORD 9: GLOBAL CHECKPOINT OF THE TRANSACTION
     *
     *
     * An ABORT TRANSACTION log record continues as follows:
     * - WORD 1: TRANSACTION ID PART 1
     * - WORD 2: TRANSACTION ID PART 2
     *
     *
     * A COMPLETED CGI log record continues as follows:
     * - WORD 1: THE COMPLETED GCI
     *
     *
     * A NEXT LOG RECORD log record continues as follows:
     * - There is no more information needed.
     *   The next log record will always refer to the start of the next page.
     *
     * A NEXT MBYTE RECORD log record continues as follows:
     * - There is no more information needed.
     *   The next mbyte will always refer to the start of the next mbyte.
     */
    UintR logPageWord[8192];  // Size 32 kbytes
  };
  typedef Ptr<LogPageRecord> LogPageRecordPtr;

  struct PageRefRecord {
    UintR pageRef[8];
    UintR prNext;
    UintR prPrev;
    Uint16 prFileNo;
    Uint16 prPageNo;
  };  // size 44 bytes
  typedef Ptr<PageRefRecord> PageRefRecordPtr;

  struct Tablerec {
    /*
     * TTL related
     * Initialize m_ttl to RNIL for safety
     * TODO (Zhao)
     * Initialize Tablerec of other blocks
     */
    Tablerec() : m_ttl_sec(RNIL),
                 m_ttl_col_no(RNIL),
                 tmp_ttl_sec(RNIL),
                 tmp_ttl_col_no(RNIL),
                 m_ring_buffer_size(RNIL),
                 m_ring_idx_col_no(RNIL),
                 m_ring_meta_col_no(RNIL),
                 tmp_ring_buffer_size(RNIL),
                 tmp_ring_idx_col_no(RNIL),
                 tmp_ring_meta_col_no(RNIL) {
    }
    enum TableStatus {
      TABLE_DEFINED = 0,
      NOT_DEFINED = 1,
      ADD_TABLE_ONGOING = 2,
      PREP_DROP_TABLE_DONE = 3,
      DROP_TABLE_WAIT_USAGE = 4,
      DROP_TABLE_WAIT_DONE = 5,
      DROP_TABLE_ACC = 6,
      DROP_TABLE_TUP = 7,
      DROP_TABLE_TUX = 8,
      TABLE_READ_ONLY = 9
    };

    Uint32 num_fragments;
    Uint32 num_fragments_in_array;

    /* Current use of memory and disk */
    std::atomic<unsigned int> m_in_memory_page8k;
    std::atomic<unsigned int> m_disk_space_page32k;

    Uint64 databaseRecord;
    Uint64 *old_fragrec;
    Uint64 *fragrec;
    Uint16 *fragid;

    /**
     * Status of the table
     */
    TableStatus tableStatus;
    /**
     * Table type and target table of index.
     */
    Uint32 primaryTableId;
    Uint32 schemaVersion;
    Uint16 tableType;
    Uint8 m_disk_table;
    Uint8 m_read_only_counter;
    bool  m_informed_backup_drop_tab;
    bool m_use_new_hash_function;

    std::atomic<unsigned int> usageCountR; // readers
    std::atomic<unsigned int> usageCountW; // writers

#ifdef DEBUG_USAGE_COUNT
    NdbMutex m_usage_count;
    Uint32 m_first_usage;
    Dblqh *m_first_usage_block;
#endif

    Uint32 m_addfragptr_i;
    Uint32 m_senderData;
    Uint32 m_senderRef;
    Uint32 m_next_index_table;
    bool m_restore_started;
    /*
     * TTL
     */
    Uint32 m_ttl_sec;
    Uint32 m_ttl_col_no;
    Uint32 tmp_ttl_sec;
    Uint32 tmp_ttl_col_no;
    /*
     * Ring Buffer
     */
    Uint32 m_ring_buffer_size;
    Uint32 m_ring_idx_col_no;
    Uint32 m_ring_meta_col_no;
    Uint32 tmp_ring_buffer_size;
    Uint32 tmp_ring_idx_col_no;
    Uint32 tmp_ring_meta_col_no;
    /*
     * TTL is defined on this table itself (see also Dblqh::is_ttl_table).
     * DBLQH only needs to know that. The TTL units per second of a BIGINT
     * TTL column are kept in DBTUP, where the expiry check is.
     */
    bool isTTLEnabled() const {
      return (m_ttl_sec != RNIL && m_ttl_col_no != RNIL);
    }
  };  // Size 100 bytes
  typedef Ptr<Tablerec> TablerecPtr;
  bool is_ttl_table(Uint32 table_id);
  bool is_ring_buffer_table(Uint32 table_id);
  void set_scan_api_route(ScanRecord *scanPtr);
  void set_scan_ttl_now(ScanRecord *scanPtr, Uint32 table_id);
  // TTL related (Bug #2). True iff table_id is an internal UNIQUE hash index.
  // Used by DBTUP's same-owner check to scope the duplicate-vs-live-owner
  // rejection to unique indexes (NOT BLOB part-tables, which also have
  // primaryTableId != self but must keep the TTL upsert conversion).
  bool is_unique_hash_index_table(Uint32 table_id);
  void release_frag_array(Tablerec*);
  Uint32 findFreeFragEntry(Uint32 num_fragments_in_array);
  bool seize_frag_array(Tablerec*,
                        Uint32 fragmentCount,
                        Uint32 & allocated_fragments_in_array);
  void initTable(Tablerec*);
  void add_table_to_index_list(Uint32 primaryTableId,
                               Uint32 indexTableId);
  void remove_table_from_index_list(Uint32 primaryTableId,
                                    Uint32 indexTableId);
  struct TcConnectionrec {
    enum LogWriteState {
      NOT_STARTED = 0,
      NOT_WRITTEN = 1,
      NOT_WRITTEN_WAIT = 2,
      WRITTEN = 3
    };
    enum AbortState {
      ABORT_IDLE = 0,
      ABORT_ACTIVE = 1,
      NEW_FROM_TC = 2,
      REQ_FROM_TC_COMMIT = 3,
      REQ_FROM_TC_ABORT = 4,
      ABORT_FROM_TC = 5,
      ABORT_FROM_LQH = 6,
      ABORT_FROM_LQH_REPLICA = 7
    };
    /*
     * TransactionState is exposed in Ndbinfo::OPERATIONS_TABLEID, values must
     * match.  New values added to TransactionState must also be added in
     * dblqh_tcconnect_state and g_dblqh_tcconnect_state_desc.
     */
    enum TransactionState {
      IDLE = dblqh_tcconnect_state::IDLE,  // 0

      /* -------------------------------------------------------------------- */
      // Transaction in progress states
      /* -------------------------------------------------------------------- */
      WAIT_ACC = dblqh_tcconnect_state::WAIT_ACC,      // 1
      WAIT_TUP = dblqh_tcconnect_state::WAIT_TUP,      // 4
      LOG_QUEUED = dblqh_tcconnect_state::LOG_QUEUED,  // 6
      PREPARED = dblqh_tcconnect_state::PREPARED,      // 7
      LOG_COMMIT_WRITTEN_WAIT_SIGNAL =
          dblqh_tcconnect_state::LOG_COMMIT_WRITTEN_WAIT_SIGNAL,  // 8
      LOG_COMMIT_QUEUED_WAIT_SIGNAL =
          dblqh_tcconnect_state::LOG_COMMIT_QUEUED_WAIT_SIGNAL,  // 9

      /* -------------------------------------------------------------------- */
      // Commit in progress states
      /* -------------------------------------------------------------------- */
      LOG_COMMIT_QUEUED = dblqh_tcconnect_state::LOG_COMMIT_QUEUED,  // 11
      // COMMIT_QUEUED = 12 no longer used
      COMMITTED = dblqh_tcconnect_state::COMMITTED,              // 13
      WAIT_TUP_COMMIT = dblqh_tcconnect_state::WAIT_TUP_COMMIT,  // 35

      /* -------------------------------------------------------------------- */
      // Abort in progress states
      /* -------------------------------------------------------------------- */
      WAIT_ACC_ABORT = dblqh_tcconnect_state::WAIT_ACC_ABORT,  // 14
      // ABORT_QUEUED = 15, no longer used
      LOG_ABORT_QUEUED = dblqh_tcconnect_state::LOG_ABORT_QUEUED,    // 18
      WAIT_TUP_TO_ABORT = dblqh_tcconnect_state::WAIT_TUP_TO_ABORT,  // 19

      /* -------------------------------------------------------------------- */
      // Scan in progress states
      /* -------------------------------------------------------------------- */
      SCAN_STATE_USED = dblqh_tcconnect_state::SCAN_STATE_USED,  // 21
      SCAN_TUPKEY = dblqh_tcconnect_state::SCAN_TUPKEY,          // 30
      COPY_TUPKEY = dblqh_tcconnect_state::COPY_TUPKEY,          // 31

      TC_NOT_CONNECTED = dblqh_tcconnect_state::TC_NOT_CONNECTED,  // 32

      // Temporary state in write commit log
      PREPARED_RECEIVED_COMMIT =
          dblqh_tcconnect_state::PREPARED_RECEIVED_COMMIT,  // 33
      // Temporary state in write commit log
      LOG_COMMIT_WRITTEN = dblqh_tcconnect_state::LOG_COMMIT_WRITTEN,  // 34
    };
    enum ConnectState {
      DISCONNECTED = 0,
      CONNECTED = 1,
      COPY_CONNECTED = 2,
      LOG_CONNECTED = 3
    };
    static constexpr Uint32 TYPE_ID = RT_DBLQH_TC_CONNECT;
    Uint32 m_magic;
    Uint32 ptrI;

    TcConnectionrec() :
      m_magic(Magic::make(TYPE_ID)),
      fragmentptr(RNIL64),
      m_user_ptr_i(RNIL64),
      accConnectrec(RNIL),
      tupConnectrec(RNIL),
      nextTcConnectrec(RNIL),
      connectState(CONNECTED),
      keyInfoIVal(RNIL),
      attrInfoIVal(RNIL),
      //transid has no special value indicating not set
      abortState(ABORT_IDLE),
      applOprec(RNIL),
      clientConnectrec(RNIL),
      //tcTimer must be set before used
      currReclenAi(0),
      currTupAiLen(0),
      //fragmentid must be set in all paths before use
      //fragmentptr must be set in all paths before use
      gci_hi(0),
      gci_lo(0),
      //hashValue has no special value indicating not set
      logWriteState(NOT_STARTED),
      nextHashRec(RNIL),
      prevHashRec(RNIL),
      nextLogTcrec(nullptr),
      prevLogTcrec(nullptr),
      nextTcLogQueue(nullptr),
      prevTcLogQueue(nullptr),
      //readlenAi must be set before used
      //reqinfo must be set before used
      //schemaVersion must be set before used
      tableref(RNIL),
      tcOprec(RNIL),
      hashIndex(RNIL),
      //tcHashKeyHi must be set before used
      tcScanInfo(Uint32(~0)),
      tcScanRec(RNIL),
      totReclenAi(0),
      totSendlenAi(0),
      savePointId(0),
      transactionState(TC_NOT_CONNECTED),
      applRef(Uint32(~0)),
      clientBlockref(RNIL),
      //tcBlockref must be set before used
      commitAckMarker(RNIL),
      numFiredTriggers(0),
      lqhKeyReqId(0),
      errorCode(0),
      //nextReplica must be set before used
      primKeyLen(0),
      //nodeAfterNext must be set before used
      //activeCreat must be set before used
      //dirtyOp must be set before used
      //indTakeOver must be set before used
      //lastReplicaNo must be set before used
      //lockType only used for key operations, must be set before used
      nextSeqNoReplica(0),
      //opSimple only used for key operations, must be set before used
      //opExec must be set before used
      //operation must be set before used
      //m_reorg must be set before used
      //reclenAiLqhKey used for short signals, must be set before used
      //replicaType only used for write key operations, must be set before used
      seqNoReplica(0),
      //tcNodeFailrec only set when abortState is set to NEW_FROM_TC
      //m_disk_table set before used
      //m_use_rowid used for key operations, set before used
      m_dealloc_state(TcConnectionrec::DA_IDLE),
      //m_fire_trig_pass must be set before used
      m_committed_log_space(0),
      m_flags(0),
      //m_log_part_ptr_i set before used, only key ops
      //m_rowid set before used
      
      //logStartFileNo must be set before used
      //logStartPageIndex must be set before used
      //logStartPageNo must be set before used
      //logStopPageNo must be set before used

      //copyCountWords must be set before used
      reqRef(Uint32(~0)),
      reqBlockref(Uint32(~0)),
      //m_corrFactorLo must be set before used
      //m_corrFactorHi must be set before used
      //scanKeyInfoPos only used when m_flags has OP_SCANKEYINFOPOSSAVED set
      //m_nr_delete only used in Copy fragment, set before used
      original_operation(0xFF),
      ttl_ignore(0),
      ttl_only_expired(0),
      ring_buffer_op(0),
      m_restore_op(0)
    {
      m_dealloc_data.m_unused = RNIL;
#ifdef DEBUG_USAGE_COUNT
      m_prev_usage = RNIL;
      m_next_usage = RNIL;
      m_prev_block = nullptr;
      m_next_block = nullptr;
#endif
    }

    ~TcConnectionrec()
    {
    }
    Uint64 fragmentptr;
    /* The raw user id of a user-tagged operation, RNIL64 when untagged
     * (a raw Uint32 id can never equal RNIL64). Resolved at charge time
     * in update_rate_usage; a pool index cached at setup could outlive a
     * concurrent USER DROP. */
    Uint64 m_user_ptr_i;
    Dbacc::Operationrec *accConnectPtrP;
    Dbtup::Operationrec *tupConnectPtrP;
#ifdef DEBUG_USAGE_COUNT
    Dblqh *m_prev_block;
    Dblqh *m_next_block;
    Uint32 m_prev_usage;
    Uint32 m_next_usage;
#endif
    UintR accConnectrec;
    UintR tupConnectrec;
    Uint32 nextTcConnectrec;
    ConnectState connectState;
    Uint32 keyInfoIVal;
    Uint32 attrInfoIVal;
    UintR transid[2];
    AbortState abortState;
    UintR applOprec;
    UintR clientConnectrec;
    UintR tcTimer;
    UintR currReclenAi;
    UintR currTupAiLen;
    UintR fragmentid;
    UintR gci_hi;
    UintR gci_lo;
    UintR hashValue;

    LogWriteState logWriteState;
    UintR nextHashRec;
    UintR prevHashRec;

    /**
     * These two variables are used to link operations written into one
     * of the log parts. Since log parts can now be accessed from more
     * than one LDM instance we need to use pointers here. These two
     * variables are protected by the Log part mutex. Thus a record
     * cannot be released and removed from this list when holding this
     * mutex other than by the lock owner.
     */
    TcConnectionrec *nextLogTcrec;
    TcConnectionrec *prevLogTcrec;

    /**
     * These two variables are used to link operations waiting for
     * access to a specific REDO log part. These can be accessed from
     * several LDM instances and are protected by the log part mutex.
     */
    TcConnectionrec *nextTcLogQueue;
    TcConnectionrec *prevTcLogQueue;

    UintR readlenAi;
    UintR reqinfo;
    UintR schemaVersion;
    UintR tableref;
    UintR tcOprec;
    UintR hashIndex;
    Uint32 tcHashKeyHi;
    UintR tcScanInfo;
    UintR tcScanRec;
    Uint32 ldmInstance;
    UintR totReclenAi;
    UintR totSendlenAi;
    UintR savePointId;
    TransactionState transactionState;
    BlockReference applRef;
    BlockReference clientBlockref;

    BlockReference tcBlockref;
    Uint32 commitAckMarker;
    union {
      Uint32 m_scan_curr_range_no;
      UintR numFiredTriggers;
    };
    Uint64 lqhKeyReqId;
    Uint16 errorCode;
    Uint16 nextReplica;
    Uint16 primKeyLen;
    Uint16 nodeAfterNext[3];

    Uint8 activeCreat;
    Uint8 dirtyOp;
    Uint8 indTakeOver;
    Uint8 lastReplicaNo;
    Uint8 lockType;
    Uint8 nextSeqNoReplica;
    Uint8 opSimple;
    Uint8 opExec;
    Uint8 m_interpreted_insert;
    Uint8 opAgg;
    Uint8 operation;
    Uint8 m_reorg;
    Uint8 replicaType;
    Uint8 seqNoReplica;
    Uint8 tcNodeFailrec;
    Uint8 m_disk_table;
    Uint8 m_use_rowid;
    Uint8 m_query_thread;
    Uint32 m_join_agg_state_key;    // Pool index for shared join agg state (RNIL if none)
    Uint8 m_outer_join_agg;         // Outer join aggregation flag (handle key-not-found)
    /*
     * Aggregation on a primary-key read (RONDB-1124 WP-F F1b): set from
     * the LQHKEYREQ attrLen word for a committed interpreted read; DBTUP
     * runs the aggregation program that follows the interpreted sections
     * on the read tuple and returns its result record.
     */
    Uint8 m_agg_read = 0;
    enum dealloc_states {
      /*
       * Example set of dealloc ops:
       *
       *  Counting op (C)
       *  m_dealloc_state = DA_DEALLOC_COUNT
       *  m_dealloc_ref_count= 4
       *
       *  Other op (A)
       *  m_dealloc_state = DA_DEALLOC_REFERENCE
       *  m_dealloc_op_id = C
       *
       *  Other op (B)
       *  m_dealloc_state = DA_DEALLOC_REFERENCE
       *  m_dealloc_op_id = C
       *
       *  Other op (D)
       *  m_dealloc_state = DA_DEALLOC_REFERENCE
       *  m_dealloc_op_id = C
       */
      DA_IDLE,                  // No deallocation
      DA_DEALLOC_COUNT,         // Counting op live, counting references
      DA_DEALLOC_COUNT_ZOMBIE,  // Counting op zombie, counting references
      DA_DEALLOC_REFERENCE      // !Counting op, refers to counting op
    };
    Uint8 m_dealloc_state;
    Uint8 m_fire_trig_pass;
    Uint8 m_committed_log_space;
    enum op_flags {
      OP_ISLONGREQ = 0x1,
      OP_CODE_NOT_USED = 0x2, //No longer used
      OP_SCANKEYINFOPOSSAVED = 0x4,
      OP_DEFERRED_CONSTRAINTS = 0x8,
      OP_NORMAL_PROTOCOL = 0x10,
      OP_DISABLE_FK = 0x20,
      OP_NO_TRIGGERS = 0x40,
      OP_NOWAIT = 0x80,
      OP_REPLICA_APPLIER = 0x100,
      /*
       * TTL related (same-transaction unique-dup gap fix). Genuine TTL-ignore
       * PROVENANCE: set ONLY from explicit request/recovery intent (API
       * OO_TTL_IGNORE, replication apply, a recovery op forwarded from the
       * primary, copy-fragment, REDO replay). It is NEVER set from the DBACC
       * same-transaction "read-what-you-locked" response (execACCKEYCONF). DBTUP
       * uses it to exempt a ZINSERT_TTL on a unique-hash-index table from the
       * same-owner duplicate check, so genuine recovery/replication replays stay
       * exempt while an ordinary same-transaction duplicate is still rejected.
       */
      OP_TTL_OWNER_CHECK_BYPASS = 0x200,
      /*
       * TTL related: if this insert lands on an existing row and becomes
       * ZINSERT_TTL, DBTUP runs it with insert semantics: every column the
       * insert does not set becomes NULL or gets its default value, where
       * the in-place update kept the expired row's value. Set in
       * execLQHKEYREQ: decided there by the first DBLQH of the replica
       * chain, taken from the LQHKEYREQ on the other replicas and when the
       * REDO log is executed. Written to the REDO log as ZINSERT_TTL_V2.
       */
      OP_TTL_INSERT_AS_INSERT = 0x400
    };
    Uint32 m_flags;
    LogPartRecord *m_log_part_ptr_p;
    union {
      // op count, m_dealloc_state = DA_DEALLOC_COUNT[_ZOMBIE]
      Uint32 m_dealloc_ref_count;
      // reference to counting op, m_dealloc_state = DA_DEALLOC_REFERENCE
      Uint32 m_dealloc_op_id;
      // unused, m_dealloc_state = DA_IDLE
      Uint32 m_unused;
    } m_dealloc_data;
    Local_key m_row_id;

    /**
     * Variables only used for Write operations.
     */
    Uint16 logStartFileNo;
    Uint16 logStartPageIndex;
    Uint16 logStartPageNo;
    Uint16 logStopPageNo;

    /**
     * Variables used in special cases like Copy Fragment, special
     * scan variants and special commit and abort situations.
     */
    UintR copyCountWords;
    UintR reqRef;
    BlockReference reqBlockref;
    Uint32 m_corrFactorLo;  // For result correlation for linked operations.
    Uint32 m_corrFactorHi;
    SectionReader::PosInfo scanKeyInfoPos;

    struct {
      Uint32 m_cnt;
      Uint32 m_page_id[2];
      Local_key m_disk_ref[2];
    } m_nr_delete;
    Uint32 accOpPtr; /* for scan lock take over */
    Uint8 original_operation; /* TTL related, original operation */
    Uint8 ttl_ignore; /* TTL related, ttl ignore */
    Uint8 ttl_only_expired;
    Uint8 ring_buffer_op; /* Ring Buffer related */
    Uint8 ring_buffer_show_meta;
    Uint8 m_restore_op; /* TTL related, op originates from LCP restore */
  };                 /* p2c: size = 308 bytes */

  static constexpr Uint32 DBLQH_OPERATION_RECORD_TRANSIENT_POOL_INDEX = 0;
  Uint32 ctcConnectReservedCount;
  Uint32 ctcConnectReserved;
  typedef Ptr<TcConnectionrec> TcConnectionrecPtr;
  typedef TransientPool<TcConnectionrec> TcConnectionrec_pool;
  TcConnectionrec_pool tcConnect_pool;

  alignas(NDB_CL) TcConnectionrecPtr m_tc_connect_ptr;
  UintR cfirstfreeTcConrec;
  Uint32 ctcNumFree;
//#define CONNECT_DEBUG 1
#ifdef CONNECT_DEBUG
  Uint64 ctcNumUseLocal;
  Uint64 ctcNumUseShared;
  Uint64 ctcNumUseTM;
  Uint64 ctcLastNumUseLocal;
  Uint64 ctcLastNumUseShared;
  Uint64 ctcLastNumUseTM;
  void send_connect_debug(Signal*);
  void print_connect_debug(Signal*);
#endif
public:
  alignas(NDB_CL) Uint32 cfirstfreeTcConrecShared;
  Uint32 ctcNumFreeShared;
  Uint32 ctcConnectReservedShared;

  /**
   * [NODE-START] step 8 progress: row operations applied to this LDM's
   * fragments so far by the LCP restore. A fragment is restored by this
   * LDM's RESTORE instance or by a recover thread (QRESTORE) on its
   * behalf, so the restorers add to the counter through the request's
   * sender reference and it is atomic. Reset when the step starts, read
   * by the report tick together with c_nsl_copy_row_ops.
   */
  void nsl_restore_row_ops_reset() {
    c_nsl_restore_row_ops.store(0, std::memory_order_relaxed);
  }
  void nsl_restore_row_ops_add(Uint64 ops) {
    c_nsl_restore_row_ops.fetch_add(ops, std::memory_order_relaxed);
  }
  Uint64 nsl_restore_row_ops() const {
    return c_nsl_restore_row_ops.load(std::memory_order_relaxed);
  }
  /* Rows received on the fragment copy path (steps 8 and 12); the
     DBDIH step 12 tick sums the workers from the main thread. */
  Uint64 nsl_copy_row_ops() const {
    return c_nsl_copy_row_ops.load(std::memory_order_relaxed);
  }
private:
  struct TcNodeFailRecord {
    enum TcFailStatus {
      TC_STATE_TRUE = 0,
      TC_STATE_FALSE = 1,
      TC_STATE_BREAK = 2
    };
    UintR lastNewTcRef;
    UintR newTcRef;
    TcFailStatus tcFailStatus;
    UintR tcRecNow;
    BlockReference lastNewTcBlockref;
    BlockReference newTcBlockref;
    Uint32 lastTakeOverInstanceId;
    Uint32 takeOverInstanceId;
    Uint32 maxInstanceId;
    Uint16 oldNodeId;
  };
  typedef Ptr<TcNodeFailRecord> TcNodeFailRecordPtr;

  struct CommitLogRecord {
    Uint32 startPageNo;
    Uint32 startPageIndex;
    Uint32 stopPageNo;
    Uint32 fileNo;
  };
  // for statistic information about redo log initialization
  alignas(NDB_CL) Uint32 c_totalLogFiles;
  Uint32 c_logFileInitDone;
  Uint32 c_totallogMBytes;
  Uint32 c_logMBytesInitDone;

  Uint32 m_startup_report_frequency;
  NDB_TICKS m_last_report_time;

  /**
   * [NODE-START] logging of the LQH-owned steps (redo-init,
   * redo-prepare, redo-exec, index-rebuild), see vm/NodeStartLog.hpp.
   * One step is active at a time per LDM instance; a ZNSL_REPORT
   * CONTINUEB chain prints periodic progress while a step is active.
   * Node-level boundary lines are emitted by one instance only
   * (nsl_is_reporter()), per-LDM lines by every instance.
   */
  NodeStartLogTimer c_nsl_timer;
  Uint32 c_nsl_active_step;
  /**
   * Step 6 (redo-prepare) reads the page headers of this LDM's REDO log
   * parts while the restore (step 8) can already start on its fragments
   * (system restart: START_FRAGREQ arrives during the header scan), so
   * it keeps its own state and report chain instead of c_nsl_active_step.
   */
  bool c_nsl_redo_prepare_active;
  NodeStartLogTimer c_nsl_redo_prepare_timer;
  void nsl_report_redo_prepare(Signal *signal);
  NDB_TICKS c_nsl_redo_sub2_start; /* step 10 sub-step 2 start */
  Uint32 c_nsl_indexes_total;
  Uint32 c_nsl_indexes_done;
  Uint32 c_nsl_index_current;    /* step 11: index table being built */
  Uint64 c_nsl_index_rows_total; /* step 11: rows the builds will scan */
  Uint32 c_nsl_frags_restored;
  NDB_TICKS c_nsl_restore_start; /* step 8 start on this LDM (step 8 wait lines) */
  std::atomic<Uint64> c_nsl_restore_row_ops{0}; /* step 8, see accessors */
  /**
   * Rows received by the copy of a fragment from a live node: in step
   * 8 for a fragment without a usable LCP (every fragment in an initial
   * node restart), in step 12 for the changes since the LCP. Counted
   * in this thread in c_nsl_copy_row_ops_batch and published to the
   * atomic every 1024 rows and at each fragment's end, so the copy row
   * path pays one plain increment per row. Reset with step 8; DBDIH
   * takes a baseline at the start of step 12.
   */
  std::atomic<Uint64> c_nsl_copy_row_ops{0};
  Uint64 c_nsl_copy_row_ops_batch;
  void nsl_copy_row_ops_flush() {
    if (c_nsl_copy_row_ops_batch != 0) {
      c_nsl_copy_row_ops.fetch_add(c_nsl_copy_row_ops_batch,
                                   std::memory_order_relaxed);
      c_nsl_copy_row_ops_batch = 0;
    }
  }
  Uint32 c_nsl_redo_sub; /* step 10: 1 = execution rounds, 2 = head/tail */
  bool c_nsl_redo_round_done;      /* step 10: every part finished the round */
  Uint32 c_nsl_redo_round_done_no; /* ... and which round that was (1..4) */
  void nsl_start_step(Signal *signal, Uint32 step);
  void nsl_stop_step();
  void nsl_register_hooks(); /* GlobalData::theNodeStartLogHooks */
  bool nsl_is_reporter() const;
  void nsl_report_progress(Signal *signal);

  struct LocalSysfileStruct {
    LocalSysfileStruct() {}
    Uint32 m_node_restorable_on_its_own;
    Uint32 m_max_restorable_gci;
    Uint32 m_dihPtr;
    Uint32 m_dihRef;
    Uint32 m_save_gci;
  } c_local_sysfile;
  void send_read_local_sysfile(Signal *);
  void write_local_sysfile_restore_complete(Signal *);
  void write_local_sysfile_gcp_complete(Signal *signal, Uint32 gci);
  void write_local_sysfile_gcp_complete_late(Signal *signal, Uint32 gci);
  void write_local_sysfile_restart_complete(Signal *);
  void write_local_sysfile_restore_complete_done(Signal *);
  void write_local_sysfile_gcp_complete_done(Signal *signal);

  void write_local_sysfile_restart_complete_done(Signal *);

  void write_local_sysfile(Signal*, Uint32, Uint32);
  void sendLCP_FRAG_ORD(Signal*, Uint64 fragPtrI);

 public:
  Dblqh(Block_context &ctx, Uint32 instanceNumber = 0, Uint32 blockNo = DBLQH);
  ~Dblqh() override;

  void execLOCAL_LATEST_LCP_ID_REP(Signal *);
  void execTUPKEYCONF(Signal *signal);
  Uint32 get_scan_api_op_ptr(Uint32 scan_ptr_i);
  ScanRecord* get_scan_ptr(Uint32 scan_api_ptr_i);

  Uint32 rt_break_is_scan_prioritised(Uint32 scan_ptr_i);
  Uint32 getCreateSchemaVersion(Uint32 tableId);

  void execNEXT_SCANCONF(Signal *signal);
  void setup_scan_pointers(Uint32 scanPtrI, Uint32 line);
  void setup_scan_pointers_from_tc_con(TcConnectionrecPtr, Uint32 line);
  void setup_key_pointers(Uint32 tcIndex, bool acquire_lock = true);
  void exec_next_scan_conf(Signal *signal, bool ttl_ignore_for_ral = false);
  void exec_next_scan_ref(Signal *signal);
  void continue_next_scan_conf(Signal *signal, ScanRecord::ScanState scanState,
                               ScanRecord *const scanPtr);
  Uint32 get_pgman_flags()
  {
    return LqhKeyReq::getNrCopyFlag(m_tc_connect_ptr.p->reqinfo) |
           c_executing_redo_log;
  }
  /* Is the key operation being executed sent by a replica applier */
  bool is_replica_applier_op() const {
    return (m_tc_connect_ptr.p->m_flags &
            TcConnectionrec::OP_REPLICA_APPLIER) != 0;
  }
 private:
  BLOCK_DEFINES(Dblqh);

  bool is_scan_from_backup_block(BlockReference resultRef) {
    NodeId nodeId = refToNode(resultRef);
    Uint32 block = refToMain(resultRef);
    if (nodeId != getOwnNodeId()) return false;
    if (block == BACKUP) return true;
    return false;
  }
  bool is_prioritised_scan(BlockReference resultRef) {
    /**
     * Scans that return data within the same thread to the
     * BACKUP and DBLQH block are always prioritised (LCP
     * scans, Backup scans and node recovery scans.
     */
    NodeId nodeId = refToNode(resultRef);
    Uint32 block = refToMain(resultRef);
    if (nodeId != getOwnNodeId()) return false;
    if (block == BACKUP || block == DBLQH) return true;
    return false;
  }

public:
  /* called direct cross threads from Ndbfs */
  Uint32 execFSWRITEREQ(const FsReadWriteReq*) const;
  void execLQH_WRITELOG_REQ(Signal* signal);
  void execTUP_ATTRINFO(Signal* signal);
  void execREAD_PSEUDO_REQ(Uint32 opPtrI, Uint32 attrId, Uint32* out, Uint32 out_words);
  void execCHECK_LCP_STOP(Signal* signal);
  void execTUP_DEALLOCREQ(Signal* signal);
private:
  void execPACKED_SIGNAL(Signal* signal);
  void execDEBUG_SIG(Signal* signal);
  void execLQHKEYREQ(Signal* signal);
  void execLQHKEYREF(Signal* signal);
  void execCOMMIT(Signal* signal);
  void execCOMPLETE(Signal* signal);
  void execLQHKEYCONF(Signal* signal);
  void execTESTSIG(Signal* signal);
  void execLQH_RESTART_OP(Signal* signal);
  void execCONTINUEB(Signal* signal);
  void execSTART_RECREQ(Signal* signal);
  void execSTART_RECCONF(Signal* signal);
  void execEXEC_FRAGREQ(Signal* signal);
  void execEXEC_FRAGCONF(Signal* signal);
  void execEXEC_FRAGREF(Signal* signal);
  void execSTART_EXEC_SR(Signal* signal);
  void execEXEC_SRREQ(Signal* signal);
  void execEXEC_SRCONF(Signal* signal);
  void execSIGNAL_DROPPED_REP(Signal* signal);
  void execSEND_PUSH_ABORTCONF(Signal* signal);
  void execPUSH_ABORT_TRAIN_ORD(Signal* signal);

  void execDBINFO_SCANREQ(Signal* signal); 
  void execDUMP_STATE_ORD(Signal* signal);
  void execNODE_FAILREP(Signal* signal);
  void execSEND_PACKED(Signal* signal);
  void execREAD_CONFIG_REQ(Signal* signal);

  void execCREATE_TAB_REQ(Signal* signal);
  void execCREATE_TAB_REF(Signal* signal);
  void execCREATE_TAB_CONF(Signal* signal);
  void execLQHADDATTREQ(Signal* signal);
  void execTUP_ADD_ATTCONF(Signal* signal);
  void execTUP_ADD_ATTRREF(Signal* signal);

  void execLQHFRAGREQ(Signal* signal);
  void execACCFRAGCONF(Signal* signal);
  void execACCFRAGREF(Signal* signal);
  void execTUPFRAGCONF(Signal* signal);
  void execTUPFRAGREF(Signal* signal);

  void execDROP_FRAG_REQ(Signal*);
  void execDROP_FRAG_REF(Signal*);
  void execDROP_FRAG_CONF(Signal*);

  void execCREATE_DB_REQ(Signal*);
  void execALTER_DB_REQ(Signal*);
  void execCONNECT_TABLE_DB_REQ(Signal*);
  void execDISCONNECT_TABLE_DB_REQ(Signal*);
  void execDROP_DB_REQ(Signal*);
  void execQUOTA_OVERLOAD_REP(Signal*);

  void insert_new_fragments_into_lcp(Signal*);
  void execWAIT_LCP_IDLE_CONF(Signal*);
  void execTAB_COMMITREQ(Signal* signal);
  void execACCSEIZECONF(Signal* signal);
  void execACCSEIZEREF(Signal* signal);
  void execREAD_NODESCONF(Signal* signal);
  void execREAD_NODESREF(Signal* signal);
  void execSTTOR(Signal* signal);
  void execNDB_STTOR(Signal* signal);
  void execTUPSEIZECONF(Signal* signal);
  void execTUPSEIZEREF(Signal* signal);
  void execACCKEYCONF(Signal* signal);
  void execACCKEYREF(Signal* signal);
  void execTUPKEYREF(Signal* signal);
  void execABORT(Signal* signal);
  void execABORTREQ(Signal* signal);
  void execCOMMITREQ(Signal* signal);
  void execCOMPLETEREQ(Signal* signal);
  void execMEMCHECKREQ(Signal* signal);
  void execSCAN_FRAGREQ(Signal* signal);
  void execJOIN_AGG_COMPLETE_REQ(Signal* signal);
  void execJOIN_AGG_CANCEL_REQ(Signal* signal);
  void sendJoinAggCompleteHeartbeat(Signal* signal,
                                    JoinAggregationState *state);
  void execJOIN_AGG_NULL_ROW_REQ(Signal* signal);
  void joinAggNullRowReqImpl(Signal* signal);
  /* One NULL-extended row of a JOIN_AGG_NULL_ROW_REQ through the leaf
   * program, evicting a group and trying again when the interpreter asks
   * for it.  Returns 0, or what the interpreter returned
   * (ZJOIN_AGG_ALLOC_MEM_FAILED when it may not evict) for the caller's
   * joinAggFeedError(). */
  Int32 joinAggFeedNullRow(Signal* signal, JoinAggregationState *state,
                           JoinAggInterpreter *interp,
                           const struct LeafProgram *leaf,
                           const Uint32 *linked, Uint32 linkedLen);
  void execJOIN_AGG_SEND_CONF(Signal* signal);
  void execCTE_LOOKUP_REQ(Signal* signal);
  void cteLookupReqImpl(Signal* signal);
  /* CTE_LOOKUP_BATCH_REQ (cte_lookup_batch_plan.md): the keys of a parent
   * batch that this node owns, probed and fed into the target
   * aggregation, one CONF / REF per batch. */
  void execCTE_LOOKUP_BATCH_REQ(Signal* signal);
  void cteLookupBatchReqImpl(Signal* signal);
  /**
   * RONDB-1124: a CTE_LOOKUP_BATCH_REQ between two of its signals.  The
   * batch takes real-time breaks (cteLookupBatchExec); at the first one
   * the request and its sections are copied here, one allocation of
   * QueryMemory that the queued CONTINUEB owns until the batch is
   * answered.
   */
  struct CteLookupBatchBreak {
    CteLookupBatchReq req;
    Uint32 keysLen;   // Words of the key section in data
    Uint32 attrLen;   // ... of the AttrInfo section, after the keys
    Uint32 typeLen;   // ... of the NULL-row types, after the AttrInfo
    Uint32 keysDone;  // Keys handled so far
    Uint32 keyPos;    // Where the next key entry starts in the keys
    Uint32 attrPos;   // ... its AttrInfo entry (PER_KEY_ATTRINFO)
    Uint32 rowsPtrI;  // Rows of a ROWS_TO_SENDER reply so far, or RNIL
    Uint32 numRows;   // ... how many
    Uint32 data[1];   // The three sections side by side
  };
  void cteLookupBatchExec(Signal* signal, const CteLookupBatchReq &req,
                          Uint32 *data, Uint32 keysLen, Uint32 attrLen,
                          Uint32 typeLen, CteLookupBatchBreak *ctx);
  void continueCteLookupBatch(Signal* signal, CteLookupBatchBreak *ctx);
  void cteLookupBatchFail(Signal* signal, const CteLookupBatchReq &req,
                          Uint32 errorCode, Uint32 rowsPtrI,
                          CteLookupBatchBreak *ctx);
  /* ROWS_TO_SENDER batches (cte_lookup_batch_intermediate_plan.md): the
   * AttrInfo of a key reads rows for DBSPJ only (no FLUSH_AI, no
   * CORR_FACTOR64), and the row of a key, the TRANSID_AI data of a
   * CTE_LOOKUP_REQ, appended to the reply's rows section. */
  static bool cteBatchRowsAttrInfoValid(const Uint32 *attrInfo,
                                        Uint32 attrInfoLen);
  Uint32 appendCteBatchRow(Signal* signal,
                           const JoinAggregationState *state,
                           const JoinAggInterpreter *interp,
                           const char *groupData, Uint32 keyLen,
                           Uint32 correlation,
                           const Uint32 *attrInfo, Uint32 attrInfoLen,
                           Uint32 &rowsPtrI);
  /* Probe a grouped CTE with a normalized key (checkKey + lookupGroup);
   * *storedKeyLenOut is the stored key length on a hit, *malformed is
   * set for a key that fails checkKey.  Shared by both requests. */
  const char* lookupCteGroup(const JoinAggInterpreter *interp,
                             const Uint32 *keyBuf, Uint32 keyLenBytes,
                             Uint32 *storedKeyLenOut, bool *malformed);
#ifdef ERROR_INSERT
  /* Error inserts 5131 / 5141 for both CTE lookup requests: true when
   * the request was held (delayed to self) or dropped. */
  bool cteLookupHeldByErrorInsert(Signal* signal, Uint32 gsn,
                                  Uint32 baseLength, Uint32 senderRef,
                                  SectionHandle &handle);
#endif
#if defined(VM_TRACE) || defined(ERROR_INSERT)
  bool routeCteLookup(Signal* signal,
                      const JoinAggregationState *state,
                      const JoinAggInterpreter *interp,
                      const Uint32 *keyBuf, Uint32 keySectionSz,
                      const Uint32 *cinBuf, Uint32 attrInfoLen,
                      const CteLookupReq *req);
#endif
  /* The regions of an interpreted AttrInfo section: the 5-word header
   * [initReadLen][interpretLen][finalUpdateLen][finalReadLen][subLen]
   * and then the regions in that order.  In a join aggregation or CTE
   * request from DBSPJ the subroutine region is [paramLen] followed by
   * the linked attribute buffer. */
  struct CteAttrInfoRegions {
    Uint32 interpretStart;
    Uint32 interpretLen;
    Uint32 finalReadStart;
    Uint32 finalReadLen;
    Uint32 subStart;
    Uint32 subLen;
  };

  /* Parse the header of the interpreted AttrInfo attrInfo[0..attrInfoLen).
   * Returns false when the section is shorter than the header or its
   * regions run past its end; each caller decides between a REF and its
   * fallback (RONDB-1124 bug 12). */
  static bool parseCteAttrInfo(const Uint32 *attrInfo, Uint32 attrInfoLen,
                               CteAttrInfoRegions &regions) {
    if (unlikely(attrInfoLen < 5)) return false;
    const Uint64 end = Uint64(5) + attrInfo[0] + attrInfo[1] +
                       attrInfo[2] + attrInfo[3] + attrInfo[4];
    if (unlikely(end > attrInfoLen)) return false;
    regions.interpretStart = 5 + attrInfo[0];
    regions.interpretLen = attrInfo[1];
    regions.finalReadStart = regions.interpretStart + attrInfo[1] +
                             attrInfo[2];
    regions.finalReadLen = attrInfo[3];
    regions.subStart = regions.finalReadStart + attrInfo[3];
    regions.subLen = attrInfo[4];
    return true;
  }

  /* Assemble linked_attr_data for a CTE group row into outBuf.  Layout:
   * [optional parent linked columns from AttrInfo subroutine section]
   * followed by [GROUP BY key columns] and [aggregate result columns].
   * CTE result entries use the CteLinkedAttr typed 2-word header followed
   * by [AttrHeader][data...].
   * Shared by cteLookupAggFeed (downstream agg feed) and the filter
   * gate in execCTE_LOOKUP_REQ (WHERE-clause evaluation).  Returns false
   * when the AttrInfo regions run past its end or the row does not fit in
   * ZATTR_BUFFER_SIZE words. */
  bool buildCteLinkedBuffer(const JoinAggInterpreter *interp,
                            const char *groupData, Uint32 keyLen,
                            const Uint32 *attrInfoBuf, Uint32 attrInfoLen,
                            Uint32 *outBuf, Uint32 *lenOut);
  /* The parent linked columns of a CTE probe (the AttrInfo subroutine
   * region after its paramLen word) appended to outBuf at *linkedPos:
   * step 1 of buildCteLinkedBuffer and of feedCteNullRow.  False when
   * the regions run past attrInfoLen or the columns do not fit. */
  bool appendCteParentLinked(const Uint32 *attrInfoBuf, Uint32 attrInfoLen,
                             Uint32 *outBuf, Uint32 *linkedPos);

  /* Outcome of a CTE filter program applied to one virtual group. */
  enum CteFilterResult {
    CTE_FILTER_ACCEPT = 0,
    CTE_FILTER_REJECT = 1,
    CTE_FILTER_ERROR  = -1
  };

  /* Run a CTE filter program against a single virtual group row.
   * Short-circuits for the legacy single-ExitOK stub (interpretLen<=1)
   * and returns CTE_FILTER_ACCEPT without touching the interpreter.
   * Otherwise builds the linked-attr buffer via buildCteLinkedBuffer
   * into cevictBuffer and invokes Dbtup::interpreterFilterCte.
   * Shared between execCTE_LOOKUP_REQ, cteScanAggFeed, and
   * cteScanEmitResults — keep the semantics consistent across all
   * three sites. */
  CteFilterResult runCteFilter(Signal *signal,
                               const JoinAggInterpreter *interp,
                               const char *groupData, Uint32 keyLen,
                               const Uint32 *cinBuf, Uint32 attrInfoLen);

  /* Feed one CTE group (GROUP BY key and accumulators) as a linked row
   * into a leaf of the target aggregation, evicting target groups for as
   * long as the target asks for room.  Shared by cteLookupAggFeed and
   * both cteScanAggFeed feeds (grouped and scalar).  Returns 0, or the
   * error code for the caller's REF. */
  Uint32 feedCteLinkedRow(Signal *signal,
                          const JoinAggInterpreter *interp,
                          const char *groupData, Uint32 keyLen,
                          const Uint32 *attrInfoBuf, Uint32 attrInfoLen,
                          JoinAggregationState *targetState,
                          JoinAggInterpreter *targetInterp,
                          const struct LeafProgram *leaf);
  /* Feed the NULL-extended row of a LEFT JOIN CTE probe without a group
   * (CTE_LOOKUP_BATCH_REQ): the parent linked columns of attrInfoBuf
   * and numResultCols NULL entries typed by nullTypes (2 words per
   * column), the row of DBSPJ's sendJoinAggNullRow.  Returns 0, or the
   * error code for the caller's REF. */
  Uint32 feedCteNullRow(Signal *signal,
                        const Uint32 *attrInfoBuf, Uint32 attrInfoLen,
                        const Uint32 *nullTypes, Uint32 numResultCols,
                        JoinAggregationState *targetState,
                        JoinAggInterpreter *targetInterp,
                        const struct LeafProgram *leaf);

  void cteLookupAggFeed(Signal* signal, const CteLookupReq &req,
                        const JoinAggInterpreter *interp,
                        const char *groupData,
                        const Uint32 *attrInfoBuf,
                        Uint32 attrInfoLen);
  void cteLookupEmitResult(Signal* signal, const CteLookupReq &req,
                           const JoinAggregationState *state,
                           const JoinAggInterpreter *interp,
                           const char *groupData,
                           const Uint32 *cinBuf, Uint32 attrInfoLen);

  /**
   * Parameters for emitCteGroupOutput — captures the per-caller differences
   * between CTE_LOOKUP and CTE_SCAN when walking a final-read section.
   */
  struct CteOutputParams {
    Uint32 transId[2];      // Transaction ID for TRANSID_AI
    Uint32 flushRef;        // FLUSH_AI target block reference
    Uint32 flushData;       // FLUSH_AI connect ptr
    Uint32 residualRef;     // Where to send residual output (after FLUSH_AI)
    Uint32 residualData;    // Connect ptr for residual
    Uint32 correlation;     // CORR_FACTOR32/64 tuple correlation value
    Uint32 corrRootRcvr;    // CORR_FACTOR64 root receiver ID
    bool useFlushAiFromFinalR;  // true: read flushRef/Data from finalR section
    /* G2b probe-result cache: when non-null, every FLUSH_AI payload
     * sent to the API is ALSO appended to this section (prefixed with
     * [fRef, fData] on first append), so the caller can attach the
     * API-bound copy to CTE_LOOKUP_CONF for DBSPJ-side caching.
     * Append failure clears the section and disables further capture
     * (the probe still succeeds — caching is best-effort). */
    Uint32 *captureSectionPtrI = nullptr;
  };
  Int32 emitCteGroupOutput(Signal* signal,
                           const CteOutputParams &params,
                           const JoinAggInterpreter *interp,
                           const char *groupData, Uint32 keyLen,
                           const Uint32 *finalR, Uint32 finalRLen,
                           Uint32 n_gb_cols, Uint32 n_agg_results,
                           const AggResItem *accumulators,
                           Uint32 *outBuf);
  /* Send one result row of len words (a CTE output row or a join
   * aggregation result record) as TRANSID_AI to ref, or with
   * routeRef != 0 as TRANSID_AI_R through that DBTC.  A row over
   * MAX_TRANSID_AI_SIZE goes as a batched fragmented signal (either
   * row can be several transporter messages long), with the header its
   * receiver needs: a data node block reassembles fragments
   * (Dbtup::sendReadAttrinfoLong), while the API reads
   * TransIdAILong::totalLen and, for a pushed-join scan, the row's
   * correlation from the header (Dbtup::flush_read_buffer).
   * corrAtEnd: the row ends with a CORR_FACTOR64 (3 words).  data must
   * not point into signal. */
  void sendTransIdAIRow(Signal* signal, Uint32 ref, Uint32 connectPtr,
                        const Uint32 transId[2], const Uint32 *data,
                        Uint32 len, bool corrAtEnd, Uint32 routeRef = 0);

  void sendCteLookupRef(Signal* signal, Uint32 senderRef, Uint32 senderData,
                        Uint32 errorCode, Uint32 correlation,
                        SectionHandle *handle = nullptr);
  void execCTE_SCAN_REQ(Signal* signal);
  void cteScanReqImpl(Signal* signal);
  /* Release a CteScanIterState pool record and, if populated, free
   * the cinBufOverflow filter buffer allocated via lc_ndbd_pool_malloc.
   * Safe to call with stateI == RNIL (no-op). */
  void releaseCteScanIterState(Uint32 stateI);

  void cteScanAggFeed(Signal* signal, Uint32 aggStateKey,
                      Uint32 senderRef, Uint32 senderData,
                      Uint32 joinAggStateKey,
                      Uint32 iterBucket, const char *iterRaw,
                      Uint32 groupsSent, Uint32 aggFeedStateI);
  void cteScanEmitResults(Signal* signal, const CteScanReq &req,
                          JoinAggInterpreter *interp,
                          const Uint32 *finalR, Uint32 finalRLen,
                          bool haveFinalR, Uint32 scanIterI,
                          const Uint32 *cinBuf, Uint32 attrInfoLen);
  /* RONDB-1124: the real-time break of cteScanEmitResults. */
  void continueCteScanEmit(Signal* signal, Uint32 scanIterI);
  /* The requester of a continued CTE scan or lookup batch has failed. */
  bool cteRequesterDown(Uint32 senderRef);
  /* RONDB-1124: the estimated time a loop over the groups of an
   * aggregation may execute in one signal before its real-time break,
   * and the groups that is for a loop that counts them (DblqhMain.cpp,
   * AggLoopCost). */
  Uint32 aggLoopBreakNs();
  Uint32 aggLoopGroups(Uint32 groupNs);
  bool cteScanKeepAttrInfo(Uint32 scanIterI, const Uint32 *cinBuf,
                           Uint32 attrInfoLen);
  bool cteScanShouldEmitScalar(const CteScanReq &req,
                                const JoinAggInterpreter *interp);
  void sendScalarRedistributeReq(Signal* signal,
                                  JoinAggregationState* state,
                                  JoinAggInterpreter* interp,
                                  Uint32 ownerNode,
                                  Uint32 senderAggStateKey);
  void sendCteScanRef(Signal* signal, Uint32 senderRef, Uint32 senderData,
                      Uint32 errorCode, SectionHandle *handle = nullptr,
                      Uint32 numRowsToSpj = 0);
  void execJOIN_AGG_REDISTRIBUTE_REQ(Signal* signal);
  void execJOIN_AGG_REDISTRIBUTE_CONF(Signal* signal);
  void execJOIN_AGG_REDISTRIBUTE_REF(Signal* signal);
  void execJOIN_AGG_FINAL_REP(Signal* signal);
  /* Groups bound for one redistribution destination, sent many per
   * JOIN_AGG_REDISTRIBUTE_REQ (RI_BATCH).  The slots live in the state
   * (m_redist_batch_page), so a request that a real-time break of
   * continueJoinAggRedistribute leaves open goes on with the next
   * signal; this array is rebuilt from the state for each signal. */
  struct RedistBatch {
    Uint32 *m_buf;     // Slot in m_redist_batch_page, nullptr: no slot
    Uint32 m_cap;      // Slot size in words
    Uint32 m_used;     // Words filled
    Uint32 m_groups;   // Groups filled
  };
  /* RONDB-1124: the requests live in the state between two signals of
   * its redistribution (JoinAggregationState::m_redist_batch_page). */
  bool initRedistBatches(JoinAggregationState* state, RedistBatch* batches);
  void saveRedistBatches(JoinAggregationState* state,
                         const RedistBatch* batches);
  void freeRedistBatchPage(JoinAggregationState* state);
  void appendRedistBatch(RedistBatch& batch, JoinAggInterpreter* interp,
                         const char* data, Uint32 keyLen, Uint32 valLen);
  void flushRedistBatch(Signal* signal, JoinAggregationState* state,
                        Uint32 aggStateKey, Uint32 dstNode,
                        RedistBatch& batch, bool needConf);
  void flushRedistBatches(Signal* signal, JoinAggregationState* state,
                          Uint32 aggStateKey, RedistBatch* batches,
                          Uint32 confNode);
  void sendRedistributeGroup(Signal* signal, JoinAggregationState* state,
                             Uint32 aggStateKey, JoinAggInterpreter* interp,
                             Uint32 dstNode, const char* data, Uint32 keyLen,
                             Uint32 valLen, bool needConf);
  void sendRedistributeReq(Signal* signal, JoinAggregationState* state,
                           Uint32 aggStateKey, Uint32 dstNode, Uint32 keyLen,
                           Uint32 valueLen, Uint32 requestInfo,
                           LinearSectionPtr lsp[3], Uint32 noOfSections,
                           Uint32 groups);
  bool queueRedistGroup(JoinAggregationState* state, const Uint32* key,
                        Uint32 keyLen, const Uint32* value, Uint32 valueLen,
                        Uint32 senderNodeId);
  void continueJoinAggRedistribute(Signal* signal, Uint32 aggStateKey);
  void continueRedistQueueDrain(Signal* signal, Uint32 aggStateKey);
  void continueFreeCteRedistPages(Signal* signal);
  void continueCteScanConfHeld(Signal* signal);
  void continueCteAvgFinalize(Signal* signal, Uint32 aggStateKey);
  void continueCteLimitFinalize(Signal* signal, Uint32 aggStateKey);
  void continueCteDropZeroFinalize(Signal* signal, Uint32 aggStateKey);
  void continueAggInterpTeardown(Signal* signal, AggInterpreter* interp);
  void processRedistQueue(Signal* signal, JoinAggregationState* state,
                          Uint32 aggStateKey);
  void checkCteReady(Signal* signal, JoinAggregationState* state);
  void abortCteRedistribution(Signal* signal, JoinAggregationState* state,
                               Uint32 errorCode, bool notifyPeers = true);
  // Outlined cold COMPLETE_REQ failure; jamLine(callerLine) records the
  // call site.
  void failJoinAggComplete(Signal* signal, JoinAggregationState* state,
                           Uint32 errorCode, Uint32 senderRef,
                           Uint32 senderData, Uint32 requestId,
                           Uint16 callerLine)
      __attribute__((cold, noinline));
  void redistributeKeyTooLong(Signal* signal, JoinAggregationState* state,
                              Uint32 aggStateKey, Uint32 senderAggStateKey,
                              Uint32 identWord, const Uint32 transid[2],
                              BlockReference replyRef);
  bool joinAggCoordinatorDown(Uint32 coordinatorRef);
  bool joinAggParkCapReached();
  bool checkJoinAggNodeFailed(Signal* signal, Uint32 aggStateKey,
                              Uint32 senderRef);
  void continueJoinAggMerge(Signal* signal, Uint32 aggStateKey,
                            Uint32 merge_idx,
                            Uint32 senderRef, Uint32 senderData,
                            Uint32 requestId);
  void continueJoinAggSend(Signal* signal, Uint32 aggStateKey,
                           Uint32 num_result_rows, Uint32 send_batch_bytes,
                           Uint32 senderRef, Uint32 senderData,
                           Uint32 requestId, Uint32 send_batch_rows);
  void execSCAN_NEXTREQ(Signal* signal);
  void execACC_SCANREF(Signal* signal, TcConnectionrecPtr);
  void execNEXT_SCANREF(Signal* signal);
  void execACC_CHECK_SCAN(Signal* signal);
  void execACC_TO_REF(Signal* signal, TcConnectionrecPtr);
  void execCOPY_FRAG_DONE_REP(Signal* signal);
  void execCOPY_FRAGREQ(Signal* signal);
  void execCOPY_FRAGREF(Signal* signal);
  void execCOPY_FRAGCONF(Signal* signal);
  void execPREPARE_COPY_FRAG_REQ(Signal* signal);
  void execUPDATE_FRAG_DIST_KEY_ORD(Signal*);
  void execCOPY_ACTIVEREQ(Signal* signal);
  void execLQH_TRANSREQ(Signal* signal);
  void execTRANSID_AI(Signal* signal);
  void execINCL_NODEREQ(Signal* signal);

  void force_lcp(Signal* signal);
  void execLCP_FRAG_ORD(Signal* signal);
  
  void execSTART_FRAGREQ(Signal* signal);
  void execSTART_RECREF(Signal* signal);

  void execGCP_SAVEREQ(Signal* signal);
  void execSUB_GCP_COMPLETE_REP(Signal* signal);
  void execFSOPENREF(Signal* signal);
  void execFSOPENCONF(Signal* signal);
  void execFSCLOSECONF(Signal* signal);
  void execFSWRITECONF(Signal* signal);
  void execFSWRITEREF(Signal* signal);
  void execFSREADCONF(Signal* signal);
  void execFSREADREF(Signal* signal);
  void execTIME_SIGNAL(Signal* signal);
  void execFSSYNCCONF(Signal* signal);

  void execALTER_TAB_REQ(Signal* signal);
  void execALTER_TAB_CONF(Signal* signal);

  void execCREATE_TRIG_IMPL_CONF(Signal* signal);
  void execCREATE_TRIG_IMPL_REF(Signal* signal);
  void execCREATE_TRIG_IMPL_REQ(Signal* signal);

  void execDROP_TRIG_IMPL_CONF(Signal* signal);
  void execDROP_TRIG_IMPL_REF(Signal* signal);
  void execDROP_TRIG_IMPL_REQ(Signal* signal);

  void execPREP_DROP_TAB_REQ(Signal* signal);
  void execDROP_TAB_REQ(Signal* signal);
  void execDROP_TAB_REF(Signal*);
  void execDROP_TAB_CONF(Signal*);
  void dropTable_nextStep(Signal*, AddFragRecordPtr);

  void execTUXFRAGCONF(Signal* signal);
  void execTUXFRAGREF(Signal* signal);
  void execTUX_ADD_ATTRCONF(Signal* signal);
  void execTUX_ADD_ATTRREF(Signal* signal);

  void execBUILD_INDX_IMPL_REF(Signal* signal);
  void execBUILD_INDX_IMPL_CONF(Signal* signal);

  void execFIRE_TRIG_REQ(Signal*);

  void execREAD_LOCAL_SYSFILE_CONF(Signal*);
  void execWRITE_LOCAL_SYSFILE_CONF(Signal*);

  void execSTART_NODE_LCP_REQ(Signal*);
  void execSTART_LOCAL_LCP_ORD(Signal*);
  void execSTART_FULL_LOCAL_LCP_ORD(Signal*);
  void execUNDO_LOG_LEVEL_REP(Signal*);
  void execHALT_COPY_FRAG_REQ(Signal*);
  void execHALT_COPY_FRAG_CONF(Signal*);
  void execHALT_COPY_FRAG_REF(Signal*);
  void execRESUME_COPY_FRAG_REQ(Signal*);
  void execRESUME_COPY_FRAG_CONF(Signal*);
  void execRESUME_COPY_FRAG_REF(Signal*);
  // Statement blocks

  void send_halt_copy_frag(Signal*);
  void send_resume_copy_frag(Signal*);

  void sendLOCAL_RECOVERY_COMPLETE_REP(Signal *signal,
                                       LocalRecoveryCompleteRep::PhaseIds);
  void timer_handling(Signal *signal);
  void init_acc_ptr_list(ScanRecord *);
  bool seize_acc_ptr_list(ScanRecord *, Uint32, Uint32);
  void release_acc_ptr_list(ScanRecord *);
  Uint32 get_acc_ptr_from_scan_record(ScanRecord *, Uint32, bool);
  void set_acc_ptr_in_scan_record(ScanRecord *, Uint32, Uint32);
  void i_get_acc_ptr(ScanRecord *, Uint32 *&, Uint32);

  void removeTable(Uint32 tableId);
  void sendLCP_COMPLETE_REP(Signal* signal, Uint32 lcpId);
  void sendLCP_FRAGIDREQ(Signal* signal);
  void sendLCP_FRAG_REP(Signal * signal, const LcpRecord::FragOrd &,
                        const Fragrecord*) const;

  void updatePackedList(Signal* signal, HostRecord * ahostptr, Uint16 hostId);
  void LQHKEY_abort(Signal* signal, int errortype, TcConnectionrecPtr);
  void LQHKEY_error(Signal* signal, int errortype, TcConnectionrecPtr);

  // Outlined cold helpers used by execLQHKEYREQ; jamLine(callerLine) so
  // the jam ring records the original call site. Keeps the hot-path
  // function body free of error-return epilogues.
  void LQHKEY_abort_cold(Signal *signal, int errortype,
                         Uint16 callerLine,
                         TcConnectionrecPtr tcConnectptr)
      __attribute__((cold, noinline));
  void LQHKEY_error_cold(Signal *signal, int errortype,
                         Uint16 callerLine,
                         TcConnectionrecPtr tcConnectptr)
      __attribute__((cold, noinline));
  void nextRecordCopy(Signal* signal, TcConnectionrecPtr);
  Uint32 calculateHash(Uint32 tableId,
                       const Uint32* src,
                       bool use_new_hash_function);
  void sendCommittedTc(Signal* signal,
                       BlockReference atcBlockref,
                       const TcConnectionrec*);
  void sendCompletedTc(Signal* signal,
                       BlockReference atcBlockref,
                       const TcConnectionrec*);
  void sendLqhkeyconfTc(Signal* signal,
                        BlockReference atcBlockref,
                        TcConnectionrecPtr);
  void sendBatchedLqhkeyreq(Signal *signal, Uint32 lqhRef, Uint32 siglen,
                            SectionHandle *handle);
  void sendCommitLqh(Signal *signal, BlockReference alqhBlockref,
                     const TcConnectionrec *);
  void sendCompleteLqh(Signal *signal, BlockReference alqhBlockref,
                       const TcConnectionrec *);
  void sendPackedSignal(Signal *signal, struct PackedWordsContainer *container);
  void cleanUp(Signal *signal, TcConnectionrecPtr);
  void cleanUpNoDeleteTransidHash(Signal *signal, TcConnectionrecPtr);
  void sendAttrinfoLoop(Signal *signal);
  void sendAttrinfoSignal(Signal *signal);
  void sendLqhAttrinfoSignal(Signal *signal);
  /* RONDB-1120 P2: waiter-queue parking (plan 2.2).  Shared by the
   * LQHKEYREQ and SCAN_FRAGREQ identity-authoritative paths. */
  SimulatedBlock::JoinAggResolveOrParkResult parkJoinAggConsumer(
      Signal *signal, Uint32 gsn, Uint32 sigLen, Uint32 identWord,
      TcConnectionrecPtr tcConnectptr, Uint32 *keyOut,
      bool keepRecOnResolve, Uint32 *parkRecIOut);
  SimulatedBlock::JoinAggResolveOrParkResult joinAggResolveOrParkGeneric(
      Signal *signal, Uint32 gsn, const Uint32 *transid, Uint32 identWord,
      Uint32 *keyOut);
  void joinAggParkSweep(Signal *signal);
  bool failUndeliveredJoinAggFinalRep(Signal *signal, Uint32 senderNodeId,
                                      Uint32 identWord, Uint32 transId1,
                                      Uint32 transId2, Uint32 repErrorCode,
                                      Uint32 errorCode);
  void joinAggFlushParked(Signal *signal, Uint32 parkRecI);
#ifdef ERROR_INSERT
  void joinAggReleaseHeldFlush(Signal *signal);
#endif
  Uint32 initScanrec(const class ScanFragReq *,
                     Uint32 aiLen,
                     TcConnectionrecPtr,
                     Uint32 sig_len);
  void initScanTc(const class ScanFragReq *, Uint32 transid1, Uint32 transid2,
                  Uint32 fragId, Uint32 nodeId, Uint32 hashHi,
                  TcConnectionrecPtr);
  bool finishScanrec(Signal *signal, ScanRecordPtr &restart,
                     TcConnectionrecPtr);
  void handle_finish_scan(Signal*, TcConnectionrecPtr);
  void releaseScanrec(Signal* signal);
  void seizeScanrec(Signal* signal);
  Uint32 sendKeyinfo20(Signal* signal, ScanRecord *, TcConnectionrec *);
  void sendTCKEYREF(Signal*, Uint32 dst, Uint32 route, Uint32 cnt);
  void sendScanFragConf(Signal* signal,
                        Uint32 scanCompleted,
                        const TcConnectionrec* const tcPtrP);

  void send_next_NEXT_SCANREQ(Signal* signal,
                              SimulatedBlock* block,
                              ExecFunction f,
                              ScanRecord * const scanPtr,
                              Uint32 clientPtrI,
                              bool debug_pa_print = false);

  void initCopyrec(Signal *signal);
  void initCopyTc(Signal *signal, Operation_t, TcConnectionrec *);
  void sendCopyActiveConf(Signal *signal, Uint32 tableId);
  void checkLcpCompleted(Signal *signal);
  void checkLcpHoldop(Signal *signal);
  bool checkLcpStarted(Signal *signal);
  void checkLcpTupprep(Signal *signal);
  void getNextFragForLcp(Signal *signal);
  void sendAccContOp(Signal *signal);
  void setLogTail(Signal *signal, Uint32 keepGci);
  bool checkGcpCompleted(Signal *signal, Uint32 pageWritten, Uint32 wordWritten,
                         LogFileRecordPtr logFilePtr,
                         LogPartRecord *logPartPtrP);
  void initFsopenconf(Signal *signal, LogFileRecordPtr &logFilePtr,
                      LogPartRecordPtr &logPartPtr);
  bool initFsrwconf(Signal *signal, bool write,
                    LogFileOperationRecordPtr &lfoPtr,
                    LogPageRecordPtr &logPagePtr, LogFileRecordPtr &logFilePtr,
                    LogPartRecordPtr &logPartPtr);
  void initLfo(LogFileOperationRecord *lfoPtrP, Uint32 logFilePtrI);
  void initLogfile(LogFileRecordPtr logFilePtr, Uint32 partNo, Uint32 fileNo,
                   Uint32 logPartPtrI);
  void initLogpage(LogPageRecordPtr logPagePtr, LogFileRecord *logFilePtrP,
                   LogPartRecord *logPartPtrP);
  void openFileRw(Signal *signal, LogFileRecordPtr olfLogFilePtr,
                  bool writeBuffer = true);
  void openLogfileInit(Signal *signal, LogFileRecordPtr logFilePtr);
  void openNextLogfile(Signal *signal, LogFileRecord *logFilePtrP,
                       LogPartRecord *logPartPtrP);
  void releaseLfo(LogFileOperationRecordPtr lfoPtr, LogPartRecord *logPartPtrP);
  void releaseLfoPages(LogFileOperationRecordPtr lfoPtr,
                       LogPartRecord *logPartPtrP);
  void releaseLogpage(LogPageRecordPtr logPagePtr, LogPartRecord *logPartPtrP);
  void seizeLfo(LogFileOperationRecordPtr &lfoPtr, LogPartRecord *logPartPtrP);
  void seizeLogfile(LogFileRecordPtr &logFilePtr, LogPartRecord *logPartPtrP);
  void seizeLogpage(LogPageRecordPtr &logPagePtr, LogPartRecord *logPartPtrP);
  void writeFileDescriptor(Signal *signal, LogFileRecord *logFilePtrP,
                           LogPartRecord *logPartPtrP);
  void writeFileHeaderOpen(Signal *signal, Uint32 type,
                           LogPageRecordPtr &logPagePtr,
                           LogFileRecordPtr logFilePtr,
                           LogPartRecord *logPartPtrP);
  void writeInitMbyte(Signal *signal, LogPageRecordPtr logPagePtr,
                      LogFileRecordPtr logFilePtr, LogPartRecord *logPartPtrP);
  void writeSinglePage(Signal *signal, Uint32 pageNo, Uint32 wordWritten,
                       Uint32 place, bool sync,
                       LogFileOperationRecordPtr &lfoPtr,
                       LogPageRecordPtr logPagePtr, LogFileRecordPtr logFilePtr,
                       LogPartRecord *logPartPtrP);
  void buildLinkedLogPageList(Signal *signal, LogFileOperationRecordPtr lfoPtr,
                              LogPartRecord *logPartPtrP);
  void changeMbyte(Signal *signal, LogPageRecordPtr &logPagePtr,
                   LogFileRecordPtr &logFilePtr, LogPartRecord *logPartPtrP);
  Uint32 checkIfExecLog(Signal *signal, TcConnectionrecPtr,
                        LogPartRecord *logPartPtrP);
  void checkNewMbyte(Signal *signal, const TcConnectionrec *,
                     LogPageRecordPtr &logPagePtr, LogFileRecordPtr &logFilePtr,
                     LogPartRecord *logPartPtrP);
  void checkReadExecSr(Signal *signal, LogFileRecordPtr logFilePtr,
                       LogPartRecord *logPartPtrP);
  void checkScanTcCompleted(Signal *signal, TcConnectionrecPtr);
  void closeFile(Signal *signal, LogFileRecordPtr logFilePtr, Uint32 place);
  void completedLogPage(Signal *signal, Uint32 clpType, Uint32 place,
                        bool sync_flag, LogFileOperationRecordPtr &lfoPtr,
                        LogPageRecordPtr &logPagePtr,
                        LogFileRecordPtr logFilePtr,
                        LogPartRecord *logPartPtrP);

  void commit_reorg(TablerecPtr tablePtr);
  void wait_reorg_suma_filter_enabled(Signal *);

  void deleteFragrec(Uint32 fragId);
  void deleteTransidHash(Signal* signal, TcConnectionrecPtr& tcConnectptr);
  void findLogfile(Signal* signal,
                   Uint32 fileNo,
                   LogPartRecord *flfLogPartPtr,
                   LogFileRecordPtr* parLogFilePtr);
  void findPageRef(Signal* signal,
                   CommitLogRecord* commitLogRecord,
                   LogPageRecordPtr & logPagePtr,
                   LogPartRecord *logPartPtrP);
  bool checkTransaction(TcConnectionrecPtr nextPtr,
                        Uint32 tcHashKeyHi,
                        TcConnectionrec *regTcPtr,
                        bool is_key_operation);
  Uint32 getHashKey(UintR Transid1,
                    UintR Transid2,
                    UintR TcOprec);
  Uint32 getHashIndex(UintR Transid1,
                      UintR Transid2,
                      UintR TcOprec);
  Uint32 getHashIndex(TcConnectionrec *regTcPtr);

  int  findTransaction(UintR Transid1,
                       UintR Transid2,
                       UintR TcOprec,
                       UintR hi,
                       bool is_key_operation,
                       bool partial_fit_ok,
                       TcConnectionrecPtr& tcConnectptr);
  void getFirstInLogQueue(Signal* signal,
                          TcConnectionrec **dst,
                          LogPartRecord *logPartPtrP);
  bool remove_from_prepare_log_queue(Signal *signal, TcConnectionrecPtr tcPtr);
  bool getFragmentrec(Uint32 fragId);
  void handlePendingAbort(Signal*, TcConnectionrec*);
  void handleOuterJoinAggKeyNotFound(Signal*, TcConnectionrecPtr);
  bool feedOuterJoinAggNullRow(Signal*, TcConnectionrecPtr);
public:
  /* False when no group could be evicted (the table is empty: a single
   * group could not be allocated, query memory is exhausted); the caller
   * then fails the operation with the temporary 1870. */
  bool sendEvictedAggGroup(Signal*,
                           JoinAggInterpreter*,
                           JoinAggregationState*);
  /* The routeRef argument of sendTransIdAIRow for a row of a main join
   * aggregation: the DBTC that set the state up while this node has no
   * connection to the API node, else 0. */
  Uint32 joinAggResultRoute(const JoinAggregationState*);
  JoinAggInterpreter* getJoinAggInterpreter(JoinAggregationState*);
  JoinAggInterpreter* getJoinAggResultInterpreter(JoinAggregationState*);

  void getIndexTupFragPtrI(Uint32 tableId,
                           Uint32 fragId,
                           Uint64 & tupIndexFragPtrI,
                           Uint64 & tupTableFragPtrI);
private:
  void initialiseAddfragrec(Signal* signal);
  void initialiseGcprec(Signal* signal);
  void initialiseLcpRec(Signal* signal);
  void initialiseLfo(Signal* signal);
  void initialiseLogFile(Signal* signal);
  void initialiseLogPage(Signal* signal);
  void initialiseLogPart(Signal* signal);
  void initialisePageRef();
  void initialiseScanrec(Signal *signal);
  void initialiseTabrec(Signal *signal);
  void initialiseTcrec(Signal *signal);
  void initialiseTcNodeFailRec(Signal *signal);
  void initFragrec(Signal *signal, Uint32 tableId, Uint32 fragId,
                   Uint32 copyType);
  void initFragrecSr(Signal *signal);
  void initGciInLogFileRec(Signal *signal, Uint32 noFdDesc,
                           LogPageRecordPtr logPagePtr,
                           LogFileRecordPtr logFilePtr);
  void initLogpart(Signal *signal, LogPartRecordPtr);
  void initLogPointers(Signal *signal, TcConnectionrecPtr,
                       LogPageRecordPtr &logPagePtr,
                       LogFileRecordPtr &logFilePtr,
                       LogPartRecordPtr &logPartPtr);
  void initReqinfoExecSr(Signal *signal, TcConnectionrecPtr);
  Uint32 insertFragrec(Signal* signal,
                       Uint32 fragId,
                       Uint32 fragmentCount,
                       Uint32 & freeEntry,
                       Uint32 & allocated_fragments_in_array);
  void cb_sync_frag_array(Signal *signal, Uint32 tableId, Uint32 retVal);
  void linkWaitLog(Signal *, LogPartRecord *logPartPtrP,
                   LogPartRecord::OperationQueue &, TcConnectionrec *);
  void logNextStart(Signal *signal, LogPartRecord *logPartPtrP);
  void moveToPageRef(LogFileOperationRecordPtr lfoPtr,
                     LogFileRecordPtr logFilePtr, LogPartRecord *logPartPtrP);
  void readAttrinfo(LogPageRecordPtr &logPagePtr, TcConnectionrecPtr,
                    LogPartRecord *);
  void readCommitLog(Signal *signal, CommitLogRecord *commitLogRecord,
                     TcConnectionrecPtr, LogPageRecordPtr &logPagePtr,
                     LogFileRecordPtr logFilePtr, LogPartRecord *logPartPtrP);
  void readExecLog(Signal *signal, LogFileOperationRecordPtr &lfoPtr,
                   LogFileRecordPtr logFilePtr, LogPartRecord *logPartPtr);
  void readExecSrNewMbyte(Signal *signal, LogFileRecordPtr logFilePtr,
                          LogPartRecord *logPartPtrP);
  void readExecSr(Signal *signal, LogFileRecordPtr logFilePtr,
                  LogPartRecord *logPartPtr);
  void readKey(LogPageRecordPtr &logPagePtr, TcConnectionrecPtr,
               LogPartRecord *);
  void readLogData(LogPageRecordPtr &logPagePtr, Uint32 noOfWords,
                   Uint32 &sectionIVal, LogPartRecord *);
  void readLogHeader(LogPageRecordPtr &logPagePtr, TcConnectionrecPtr,
                     LogPartRecord *logPartPtrP);
  Uint32 readLogword(LogPageRecordPtr &logPagePtr, LogFileRecord *logFilePtrP,
                     LogPartRecord *logPartPtrP);
  Uint32 readLogwordExec(LogPageRecordPtr &logPagePtr,
                         LogPartRecord *logPartPtrP);
  void readSinglePage(Signal *signal, Uint32 pageNo,
                      LogFileOperationRecordPtr &lfoPtr,
                      LogFileRecordPtr logFilePtr, LogPartRecord *logPartPtr);
  void releaseActiveCopy(Signal *signal);
  void releaseAddfragrec(Signal *signal);
  void releaseFragrec();
  void releaseOprec(Signal *signal, TcConnectionrecPtr);
  void releasePageRef(PageRefRecordPtr);
  void releaseMmPages(LogPartRecord *logPartPtrP);
  void releasePrPages(PageRefRecordPtr, LogPartRecord *logPartPtrP);
  void releaseTcrec(Signal *signal, TcConnectionrecPtr);
  void releaseTcrecLog(Signal *signal, TcConnectionrecPtr);
  void removeLogTcrec(const TcConnectionrec *tcPtrP,
                      LogPartRecord *logPartPtrP);
  void removePageRef(LogPartRecord *logPartPtrP);
  Uint32 returnExecLog(Signal *signal, TcConnectionrecPtr,
                       LogPageRecordPtr &logPagePtr,
                       LogFileRecordPtr &logFilePtr,
                       LogPartRecordPtr &logPartPtr);
  void seizeAddfragrec(Signal *signal);
  Uint32 seizeSingleSegment();
  Uint32 copyNextRange(Uint32 * dst, TcConnectionrec*);

  void seizeFragmentrec(Signal* signal);
  void seizePageRef(PageRefRecordPtr & pageRefPtr);
  void seizeTcrec(TcConnectionrecPtr& tcConnectptr,
                  Uint32 tcRef,
                  Uint32 & tcNumFree,
                  Uint32 & tcFirstFree);
  void sendAborted(Signal* signal, TcConnectionrecPtr);
  void sendLqhTransconf(Signal* signal,
                        LqhTransConf::OperationStatus,
                        TcConnectionrecPtr);
  void complete_startExecSr(Signal*);
  void startExecSr(Signal* signal);
  void startNextExecSr(Signal* signal);
  void startTimeSupervision(Signal* signal, LogPartRecord*);
  void stepAhead(Signal* signal,
                 Uint32 stepAheadWords,
                 LogPageRecordPtr & logPagePtr,
                 LogFileRecord *logFilePtrP,
                 LogPartRecord *logPartPtrP);
  void systemError(Signal *signal, int line);
  void writeAbortLog(Signal *signal, TcConnectionrec *,
                     LogPageRecordPtr &logPagePtr, LogFileRecordPtr &logFilePtr,
                     LogPartRecord *logPartPtrP);
  void writeCommitLog(Signal *signal, TcConnectionrec *,
                      LogPartRecord *logPartPtrP);
  void writeCompletedGciLog(Signal *signal, LogPageRecordPtr &logPagePtr,
                            LogFileRecordPtr &logFilePtr,
                            LogPartRecord *logPartPtrP);
  void writeDbgInfoPageHeader(LogPageRecordPtr logPagePtr,
                              LogFileRecord *logFilePtrP,
                              LogPartRecord *logPartPtrP, Uint32 place,
                              Uint32 pageNo, Uint32 wordWritten);
  void writeDirty(Signal *signal, Uint32 place, LogPageRecordPtr logPagePtr,
                  LogFileRecordPtr logFilePtr, LogPartRecord *logPartPtrP);
  void writeKey(Signal *signal, const TcConnectionrec *,
                LogPageRecordPtr &logPagePtr, LogFileRecordPtr &logFilePtr,
                LogPartRecord *logPartPtrP);
  void writeLogHeader(Signal *signal, const TcConnectionrec *,
                      LogPageRecordPtr &logPagePtr,
                      LogFileRecordPtr &logFilePtr, LogPartRecord *);
  void writeLogWord(Signal *signal, Uint32 data, LogPageRecordPtr &logPagePtr,
                    LogFileRecordPtr logFilePtr, LogPartRecord *logPartPtrP);
  void writeLogWords(Signal *signal, const Uint32 *data, Uint32 len,
                     LogPageRecordPtr &logPagePtr, LogFileRecordPtr logFilePtr,
                     LogPartRecord *logPartPtrP);
  void writeNextLog(Signal* signal,
                    LogPageRecordPtr & logPagePtr,
                    LogFileRecordPtr & logFilePtr,
                    LogPartRecord *logPartPtrP);
  void errorReport(Signal* signal, int place);
  void warningReport(Signal* signal, int place, Uint32 oprec);
  void invalidateLogAfterLastGCI(Signal *signal,
                                 LogFileOperationRecordPtr lfoPtr,
                                 LogPageRecordPtr logPagePtr,
                                 LogFileRecordPtr logFilePtr,
                                 LogPartRecord *logPartPtrP);
  Uint32 nextLogFilePtr(Uint32 logFilePtrI);
  void readFileInInvalidate(Signal *signal, int stepNext,
                            LogFileRecordPtr logFilePtr,
                            LogPartRecord *logPartPtrP);
  void writeFileInInvalidate(Signal *signal, int stepPrev,
                             LogFileRecordPtr logFilePtr,
                             LogPartRecord *logPartPtrP);
  bool invalidateCloseFile(Signal *, LogFileRecordPtr,
                           LogPartRecord *logPartPtrP,
                           LogFileRecord::LogFileStatus status);
  void exitFromInvalidate(Signal *signal, LogPartRecord *logPartPtrP);
  Uint32 calcPageCheckSum(LogPageRecordPtr logP) const;
  Uint32 handleLongTupKey(Signal *signal, Uint32 *dataPtr, Uint32 len,
                          TcConnectionrec *);

  void rebuildOrderedIndexes(Signal *signal, Uint32 tableId);

  // Generated statement blocks
  void cont_tup_abort(Signal* signal, TcConnectionrecPtr);
  [[noreturn]] void systemErrorLab(Signal *signal, int line);
  void initFourth(Signal *signal);
  void packLqhkeyreqLab(Signal *signal, TcConnectionrecPtr);
  void sendNdbSttorryLab(Signal *signal);
  void execSrCompletedLab(Signal *signal);
  void execLogRecord(Signal *signal, LogPageRecordPtr logPagePtr,
                     LogFileRecordPtr logFilePtr, LogPartRecord *logPartPtrP);
  void srPhase3Comp(Signal *signal);
  void srLogLimits(Signal *signal);
  void srGciLimits(Signal *signal, Uint32, Uint32);
  void srPhase3Start(Signal *signal);
  void checkStartCompletedLab(Signal *signal);
  void continueAbortLab(Signal *signal, TcConnectionrecPtr);
  void abortContinueAfterBlockedLab(Signal *signal, TcConnectionrecPtr);
  void abortCommonLab(Signal *signal, TcConnectionrecPtr);
  void localCommitLab(Signal *signal, TcConnectionrecPtr);
  void abortErrorLab(Signal *signal, TcConnectionrecPtr, Uint32 errorCode);
  void continueAfterReceivingAllAiLab(Signal *signal, TcConnectionrecPtr);
  void continueACCKEYCONF(Signal *signal, Uint32 localKey1, Uint32 localKey2,
                          TcConnectionrecPtr);
  void continueACCKEYCONF_zwrite_slow(Signal *signal,
                                      TcConnectionrec *regTcPtr)
      __attribute__((noinline, cold));
  void continueACCKEYREF(Signal *signal, TcConnectionrecPtr, Uint32 errorCode);
  void abortStateHandlerLab(Signal *signal, TcConnectionrecPtr);
  void writeAttrinfoLab(Signal *signal, const TcConnectionrec *,
                        LogPageRecordPtr &logPagePtr,
                        LogFileRecordPtr &logFilePtr,
                        LogPartRecord *logPartPtrP);
  void scanAttrinfoLab(Signal *signal, Uint32 *dataPtr, Uint32 length,
                       TcConnectionrecPtr);
  void abort_scan(Signal *signal, Uint32 scan_ptr_i, Uint32 errcode,
                  TcConnectionrecPtr);
  void writePrepareLog(Signal *signal, TcConnectionrecPtr);
  void writePrepareLog_problems(Signal *signal, const TcConnectionrecPtr,
                                LogPartRecord *logPartPtrP,
                                bool out_of_log_buffer);
  void doWritePrepareLog(Signal *signal, TcConnectionrecPtr);
  void update_log_problem(Signal *, LogPartRecord *, Uint32 problem, bool);
  void takeOverErrorLab(Signal *signal, TcConnectionrecPtr);
  bool checkTransporterOverloaded(Signal *signal, const NodeBitmask &all,
                                  const class LqhKeyReq *req);
  void earlyKeyReqAbort(Signal *signal, const class LqhKeyReq *lqhKeyReq,
                        Uint32 errorCode, TcConnectionrecPtr);
  // See LQHKEY_abort_cold above.
  void earlyKeyReqAbort_releasing(Signal *signal,
                                  const class LqhKeyReq *lqhKeyReq,
                                  Uint32 errCode,
                                  Uint16 callerLine,
                                  SectionHandle &handle,
                                  TcConnectionrecPtr tcConnectptr)
      __attribute__((cold, noinline));
  void earlyKeyReqAbort_simple(Signal *signal,
                               const class LqhKeyReq *lqhKeyReq,
                               Uint32 errCode,
                               Uint16 callerLine,
                               TcConnectionrecPtr tcConnectptr)
      __attribute__((cold, noinline));

  // Outlined mid-warmth helpers called from execLQHKEYREQ. These
  // fire on specific request shapes only (tx-hash on !dirtyOp,
  // marker setup on getMarkerFlag, detailed overload only when the
  // Item-7 cached flag says true), so they do not belong inline in
  // the hot body.
  void insertIntoTransactionHash(TcConnectionrecPtr tcConnectptr)
      __attribute__((noinline));
  Uint32 findOrSeizeCommitAckMarker(Uint32 transid1, Uint32 transid2,
                                    Uint32 apiRef, Uint32 apiOprec,
                                    Uint32 tcRef,
                                    Uint32 opPtrI)
      __attribute__((noinline));
  bool transporter_overloaded_detailed(Signal *signal,
                                       const class LqhKeyReq *lqhKeyReq)
      __attribute__((cold, noinline));

  // Scan take-over setup on LQHKEYREQ. Only called when
  // regTcPtr->indTakeOver == ZTRUE (rare; only after a scan has
  // produced SCAN_TABCONF and the API issues a TCKEYREQ reusing
  // the scan's lock). Returns false if take-over was rejected
  // (takeOverErrorLab was already called — caller must return).
  bool prepareScanTakeOverOnKeyReq(Signal *signal,
                                   TcConnectionrecPtr tcConnectptr)
      __attribute__((noinline));

  void logLqhkeyrefLab(Signal *signal, TcConnectionrecPtr, Uint32 errorCode);
  void closeCopyLab(Signal *signal, TcConnectionrec *);
  void commitReplyLab(Signal *signal, TcConnectionrec *);
  void completeUnusualLab(Signal *signal, TcConnectionrecPtr);
  void completeTransNotLastLab(Signal *signal, TcConnectionrecPtr);
  void completedLab(Signal *signal, TcConnectionrecPtr);
  void copyCompletedLab(Signal *signal, TcConnectionrecPtr);
  void completeLcpRoundLab(Signal *signal, Uint32 lcpId);
  void continueAfterLogAbortWriteLab(Signal *signal, TcConnectionrecPtr);
  void sendAttrinfoLab(Signal *signal);
  void sendExecConf(Signal *signal, Uint32, Uint32);
  void execSr(Signal *signal);
  void srFourthComp(Signal *signal);
  void timeSup(Signal *signal);
  void closeCopyRequestLab(Signal *signal, TcConnectionrecPtr);
  void closeScanRequestLab(Signal *signal, TcConnectionrecPtr);
  void scanTcConnectLab(Signal *signal, Uint32 startTcCon, Uint32 fragId);
  void initGcpRecLab(Signal *signal);
  void prepareContinueAfterBlockedLab(Signal *signal, TcConnectionrecPtr);
  void commitContinueAfterBlockedLab(Signal *signal, TcConnectionrecPtr);
  void fragrefLab(Signal *signal, Uint32 errorCode, const LqhFragReq *req);
  void abortAddFragOps(Signal *signal);
  void rwConcludedLab(Signal *signal, TcConnectionrecPtr);
  void sendsttorryLab(Signal *signal);
  void initialiseRecordsLab(Signal *signal, Uint32 data, Uint32, Uint32);
  void sttor_startphase1(Signal *signal);
  void startphase2Lab(Signal *signal, Uint32 config);
  void startphase3Lab(Signal *signal);
  void startphase6Lab(Signal *signal);
  void moreconnectionsLab(Signal *signal, TcConnectionrecPtr);
  void scanReleaseLocksLab(Signal *signal, TcConnectionrec *);
  void closeScanLab(Signal *signal, TcConnectionrec *);
  void scanNextLoopLab(Signal *signal, Uint32 clientPtrI, Uint32 accOpPtr,
                       ScanRecord *const scanPtr, Fragrecord *const fragPtr);
  void commitReqLab(Signal *signal, Uint32 gci_hi, Uint32 gci_lo,
                    TcConnectionrecPtr);
  void completeTransLastLab(Signal *signal, TcConnectionrecPtr);
  void restart_queued_scan(Signal *, Uint32);
  void tupScanCloseConfLab(Signal *signal, TcConnectionrecPtr);
  void tupCopyCloseConfLab(Signal *signal, TcConnectionrecPtr);
  void accScanCloseConfLab(Signal *signal, TcConnectionrecPtr);
  void accCopyCloseConfLab(Signal *signal, TcConnectionrecPtr);
  void nextScanConfScanLab(Signal *signal, ScanRecord *const scanPtr,
                           Uint32 fragId, Uint32 accOpPtr, TcConnectionrecPtr);
  void nextScanConfCopyLab(Signal *signal, TcConnectionrecPtr);
  void continueScanNextReqLab(Signal *signal, TcConnectionrec *);
  bool keyinfoLab(const Uint32 *src, Uint32 len, TcConnectionrecPtr);
  void copySendTupkeyReqLab(Signal *signal);
  void storedProcConfScanLab(Signal *signal, TcConnectionrecPtr);
  void copyStateFinishedLab(Signal *signal);
  void lcpCompletedLab(Signal *signal);
  void lcpStartedLab(Signal *signal);
  void completed_fragment_checkpoint(Signal *signal,
                                     const LcpRecord::FragOrd &fragOrd);
  bool exec_prepare_next_fragment_checkpoint(Signal *signal,
                                             FragrecordPtr fragptr);
  void prepare_next_fragment_checkpoint(Signal *, bool);
  void perform_fragment_checkpoint(Signal *signal);
  void handleFirstFragment(Signal *signal);
  void startLcpRoundLab(Signal *signal);
  void startFragRefLab(Signal *signal, Uint32 errorCode);
  void move_start_gci_forward(Signal *, Uint32);
  void srCompletedLab(Signal *signal);
  void openFileInitLab(Signal *signal, LogFileRecordPtr logFilePtr,
                       LogPartRecord *logPartPtrP);
  void openSrFrontpageLab(Signal *signal, LogFileRecordPtr logFilePtr,
                          LogPartRecord *logPartPtrP);
  void openSrLastFileLab(Signal *signal, LogFileRecordPtr logFilePtr,
                         LogPartRecord *logPartPtrP);
  void openSrNextFileLab(Signal *signal, LogFileRecordPtr logFilePtr,
                         LogPartRecord *logPartPtrP);
  void openExecSrStartLab(Signal *signal, LogFileRecordPtr logFilePtr,
                          LogPartRecord *logPartPtrP);
  void openExecSrNewMbyteLab(Signal *signal, LogFileRecordPtr logFilePtr,
                             LogPartRecord *logPartPtrP);
  void openSrFourthPhaseLab(Signal *signal, LogFileRecordPtr logFilePtr,
                            LogPartRecord *logPartPtrP);
  void openSrFourthZeroSkipInitLab(Signal *signal, LogFileRecordPtr logFilePtr,
                                   LogPartRecord *logPartPtrP);
  void openSrFourthZeroLab(Signal *signal, LogFileRecordPtr logFilePtr,
                           LogPartRecord *logPartPtrP);
  void openExecLogLab(Signal *signal, LogFileRecordPtr logFilePtr,
                      LogPartRecord *logPartPtrP);
  void checkInitCompletedLab(Signal *signal, LogPartRecord *logPartPtrP);
  void closingSrLab(Signal *signal, LogFileRecordPtr logFilePtr);
  void closingSrFrontPage(Signal *signal, LogFileRecordPtr logFilePtr);
  void closeExecSrLab(Signal *signal, LogFileRecordPtr logFilePtr);
  void execLogComp(Signal *signal);
  void execLogComp_extra_files_closed(Signal *signal);
  void closeExecLogLab(Signal *signal, LogFileRecordPtr logFilePtr);
  void writePageZeroLab(Signal *signal, Uint32 from,
                        LogFileRecordPtr logFilePtr,
                        LogPartRecord *logPartPtrP);
  void lastWriteInFileLab(Signal *signal, LogFileOperationRecordPtr lfoPtr,
                          LogFileRecordPtr logFilePtr,
                          LogPartRecord *logPartPtrP);
  void initWriteEndLab(Signal *signal, LogPageRecordPtr logPagePtr,
                       LogFileRecordPtr logFilePtr, LogPartRecord *logPartPtrP);
  void initFirstPageLab(Signal *signal, LogPageRecordPtr logPagePtr,
                        LogFileRecordPtr logFilePtr,
                        LogPartRecord *logPartPtrP);
  void writeGciZeroLab(Signal *signal, LogPageRecordPtr logPagePtr,
                       LogFileRecordPtr logFilePtr, LogPartRecord *logPartPtrP);
  void writeDirtyLab(Signal *signal, Uint32 logPartPtrI);
  void writeInitMbyteLab(Signal *signal, LogPageRecordPtr logPagePtr,
                         LogFileRecordPtr logFilePtr,
                         LogPartRecord *logPartPtrP);
  void writeLogfileLab(Signal *signal, LogFileOperationRecordPtr lfoPtr,
                       LogFileRecordPtr logFilePtr, LogPartRecord *logPartPtrP);
  void firstPageWriteLab(Signal *signal, LogPageRecordPtr logPagePtr,
                         LogFileRecordPtr logFilePtr,
                         LogPartRecord *logPartPtrP);
  void readSrLastMbyteLab(Signal *signal, LogPageRecordPtr logPagePtr,
                          LogFileRecordPtr logFilePtr,
                          LogPartRecord *logPartPtrP);
  void readSrLastFileLab(Signal *signal, LogPageRecordPtr logPagePtr,
                         LogFileRecordPtr logFilePtr,
                         LogPartRecord *logPartPtrP);
  void readSrNextFileLab(Signal *signal, LogPageRecordPtr logPagePtr,
                         LogFileRecordPtr logFilePtr,
                         LogPartRecord *logPartPtr);
  void readExecSrLab(Signal *signal, LogFileOperationRecordPtr lfoPtr,
                     LogPageRecordPtr logPagePtr, LogFileRecordPtr logFilePtr,
                     LogPartRecord *logPartPtrP);
  void readExecLogLab(Signal *signal, LogFileOperationRecordPtr lfoPtr,
                      LogPageRecordPtr logPagePtr, LogFileRecordPtr logFilePtr,
                      LogPartRecord *logPartPtrP);
  void readSrFourthPhaseLab(Signal *signal, LogPageRecordPtr logPagePtr,
                            LogFileRecordPtr logFilePtr,
                            LogPartRecord *logPartPtrP);
  void readSrFourthZeroLab(Signal *signal, LogPageRecordPtr logPagePtr,
                           LogFileRecordPtr logFilePtr,
                           LogPartRecord *logPartPtrP);
  void copyLqhKeyRefLab(Signal *signal, TcConnectionrecPtr, Uint32 errorCode);
  void restartOperationsLab(Signal *signal);
  void lqhTransNextLab(Signal *signal, TcNodeFailRecordPtr tcNodeFailPtr);
  void restartOperationsAfterStopLab(Signal *signal);
  void startphase1Lab(Signal *signal, Uint32 config, Uint32 nodeId);
  void tupkeyConfLab(Signal* signal,
                     TcConnectionrecPtr,
                     Uint32 readLen,
                     Uint32 writeLen);
  void copyTupkeyRefLab(Signal *signal, TcConnectionrecPtr, Uint32 errorCode);
  void copyTupkeyConfLab(Signal *signal, TcConnectionrecPtr);
  void scanTupkeyConfLab(Signal* signal,
                         TcConnectionrec*,
                         Uint32 readLen,
                         Uint32 lastRow,
                         Uint32 numExecInstructions);
  void scanTupkeyRefLab(Signal* signal,
                        TcConnectionrecPtr,
                        Uint32 noExecInstructions,
                        Uint32 errorCode);
  void accScanConfScanLab(Signal *signal, TcConnectionrecPtr);
  void accScanConfCopyLab(Signal *signal);
  void scanLockReleasedLab(Signal *signal, TcConnectionrec *);
  void openSrFourthNextLab(Signal *signal, LogFileRecordPtr logFilePtr,
                           LogPartRecord *logPartPtrP);
  void closingInitLab(Signal *signal, LogFileRecordPtr logFilePtr);
  void closeExecSrCompletedLab(Signal *signal, LogFileRecordPtr logFilePtr);
  void readSrFrontpageLab(Signal *signal, LogPageRecordPtr logPagePtr,
                          LogFileRecordPtr logFilePtr,
                          LogPartRecord *logPartPtrP);

  void sendCreateTabReq(Signal *, AddFragRecordPtr);
  void sendAddAttrReq(Signal *signal);
  void sendAddFragReq(Signal *signal);
  void dropTab_wait_usage(Signal *);
  Uint32 get_table_state_error(Ptr<Tablerec> tabPtr) const;
  void wait_readonly(Signal *);
  int check_tabstate(Signal *signal, const Tablerec *tablePtrP, Uint32 op,
                     TcConnectionrecPtr);

  void remove_commit_marker(TcConnectionrec *const regTcPtr);
  // Initialisation
  void initData();
  void initRecords(const ndb_mgm_configuration_iterator *mgm_cfg,
                   Uint64 logPageFilesize);

 protected:
  bool getParam(const char *name, Uint32 *count) override;

 public:
  void checkLcpStopBlockedLab(Signal *signal, Uint32);
  void lcp_max_completed_gci(Uint32 &maxCompletedGci, Uint32 max_gci_written,
                             Uint32 restorable_gci);
  void lcp_complete_scan(Uint32 &newestGci);
  Uint32 get_lcp_newest_gci(void);
  void get_lcp_frag_stats(Uint64 &row_count, Uint64 &prev_row_count,
                          Uint64 &row_change_count,
                          Uint64 &memory_used_in_bytes, Uint32 &max_page_cnt);
  Uint32 get_current_local_lcp_id(void);
  void get_redo_stats(Uint64 &used_in_mbytes,
                      Uint64 &size_in_mbytes,
                      Uint64 &written_since_last_in_mbytes,
                      Uint64 &updates,
                      Uint64 &inserts,
                      Uint64 &deletes,
                      Uint64& max_redo_percentage);
  const Dbtux* get_c_tux() const {
    return c_tux;
  }

private:
  bool validate_filter(Signal*);
  bool match_and_print(Signal*, Ptr<TcConnectionrec>);
  void ndbinfo_write_op(Ndbinfo::Row&, TcConnectionrecPtr tcPtr);

  void define_backup(Signal*);
  void execDEFINE_BACKUP_REF(Signal*);
  void execDEFINE_BACKUP_CONF(Signal*);
  void execBACKUP_FRAGMENT_REF(Signal* signal);
  void execBACKUP_FRAGMENT_CONF(Signal* signal);
  void execLCP_START_REP(Signal *signal);
  void execLCP_PREPARE_REF(Signal *signal);
  void execLCP_PREPARE_CONF(Signal *signal);
  void execEND_LCPREF(Signal *signal);
  void execEND_LCPCONF(Signal *signal);
  void execINFORM_BACKUP_DROP_TAB_CONF(Signal *signal);

  Uint32 m_backup_ptr;
  bool m_node_restart_lcp_second_phase_started;
  bool m_node_restart_first_local_lcp_started;
  Uint64 m_first_activate_fragment_ptr_i;
  Uint64 m_second_activate_fragment_ptr_i;
  Uint32 m_curr_lcp_id;
  Uint32 m_curr_local_lcp_id;
  Uint32 m_next_local_lcp_id;
  Uint32 c_saveLcpId;
  Uint32 c_restart_localLcpId;
  Uint32 c_restart_lcpId;
  Uint32 c_restart_maxLcpId;
  Uint32 c_restart_maxLocalLcpId;

  void execWAIT_COMPLETE_LCP_REQ(Signal *);
  void execWAIT_ALL_COMPLETE_LCP_CONF(Signal *);

  bool handle_lcp_fragment_first_phase(Signal *);
  void activate_redo_log(Signal *, Uint32, Uint32);
  void start_lcp_second_phase(Signal *);
  void complete_local_lcp(Signal *);

  void send_restore_lcp(Signal *signal);
  void execRESTORE_LCP_REF(Signal *signal);
  void execRESTORE_LCP_CONF(Signal *signal);

  /**
   * For periodic redo log file initialization status reporting
   * and explicit redo log file status reporting
   */
  /* Init at start of redo log file initialization, timers etc... */
  void initReportStatus(Signal *signal);
  /* Check timers for reporting at certain points */
  void checkReportStatus(Signal *signal);
  /* Send redo log file initialization status, invoked either periodically, or
   * explicitly */
  void reportStatus(Signal *signal);
  /* redo log file initialization completed report*/
  void logfileInitCompleteReport(Signal *signal);

  void check_send_scan_hb_rep(Signal *signal, ScanRecord *, TcConnectionrec *);

  void unlockError(Signal *signal, Uint32 error, TcConnectionrecPtr);
  void handleUserUnlockRequest(Signal *signal, TcConnectionrecPtr);

  void execLCP_STATUS_CONF(Signal *signal);
  void execLCP_STATUS_REF(Signal *signal);

 private:
  void startLcpFragWatchdog(Signal *signal);
  void stopLcpFragWatchdog();
  void invokeLcpFragWatchdogThread(Signal *signal);
  void checkLcpFragWatchdog(Signal *signal);
  const char *lcpStateString(LcpStatusConf::LcpState);

  /**
   * TUPle deallocation ref counting
   */
  void incrDeallocRefCount(Signal* signal,
                           TcConnectionrecPtr opPtr,
                           Uint32 countOpPtrI);
  Uint32 decrDeallocRefCount(Signal* signal,
                             TcConnectionrecPtr opPtr);
  void handleDeallocOp(Signal* signal, TcConnectionrecPtr regTcPtr);

  Dbtup* c_tup;
  Dbtux* c_tux;
  Dbacc* c_acc;
  Pgman* c_pgman;
  Backup* c_backup;
  Lgman* c_lgman;
  Restore* c_restore;

  /**
   * Read primary key from tup
   */
  Uint32 readPrimaryKeys(ScanRecord *, TcConnectionrec *, Uint32 *dst);

  /**
   * Read primary key from operation
   */
 public:
  Uint32 readPrimaryKeys(Uint32 opPtrI, Uint32 *dst, bool xfrm);

 private:
  void acckeyconf_tupkeyreq(Signal*, TcConnectionrec*, Fragrecord*,
                            Uint32, Uint32);
  void acckeyconf_load_diskpage(Signal*,TcConnectionrecPtr,Fragrecord*,
                                Uint32, Uint32);

  void handle_nr_copy(Signal*, Ptr<TcConnectionrec>);
  void exec_acckeyreq(Signal*, Ptr<TcConnectionrec>);
  int compare_key(const TcConnectionrec*, const Uint32 * ptr, Uint32 len);
  void nr_copy_delete_row(Signal*, Ptr<TcConnectionrec>, Local_key*, Uint32);
  Uint32 getKeyInfoWordOrZero(const TcConnectionrec* regTcPtr,
                              Uint32 offset);
#ifdef DBLQH_NR_KEY_DEBUG
  bool nr_key_debug_wanted(Uint32 tableId);
  void nr_key_debug(const char *what, const TcConnectionrec *regTcPtr,
                    const Uint32 *storedKey, int storedLen, int match,
                    bool uncommitted, const Local_key *rowid = nullptr);
  void keyref_debug(const TcConnectionrec *regTcPtr, Uint32 errorCode,
                    const char *source, bool accFound);
#endif

  NdbMutex m_read_redo_log_data_mutex;
  Uint64 m_tot_written_bytes;

  void get_redo_log_data(EmulatedJamBuffer*,
                         Uint64&, Uint64&, Uint64&, Uint64&);
  void read_redo_log_data(EmulatedJamBuffer*,
                          Uint64&, Uint64&, Uint64&, Uint64&, bool);
public:
  struct Nr_op_info
  {
    Uint64 m_tup_frag_ptr_i;
    Uint32 m_ptr_i;
    Uint32 m_gci_hi;
    Uint32 m_gci_lo;
    Uint32 m_page_id;
    Local_key m_disk_ref;
    Local_key m_row_id;
  };
  void get_nr_op_info(Nr_op_info *, Uint32 page_id = RNIL);
  void nr_delete_complete(Signal *, Nr_op_info *);
  Uint64 m_update_size;
  Uint64 m_insert_size;
  Uint64 m_delete_size;
  void add_update_size(Uint64 average_row_size) {
    m_update_size += average_row_size;
  }
  void add_insert_size(Uint64 average_row_size) {
    m_insert_size += average_row_size;
  }
  void add_delete_size(Uint64 average_row_size) {
    m_delete_size += average_row_size;
  }

 public:
  void acckeyconf_load_diskpage_callback(Signal *, Uint32, Uint32);

 private:
  void next_scanconf_load_diskpage(Signal *signal, ScanRecord *const scanPtr,
                                   Ptr<TcConnectionrec> regTcPtr,
                                   Fragrecord *fragPtrP);

  void next_scanconf_tupkeyreq(Signal *signal, ScanRecord *const scanPtr,
                               TcConnectionrec *regTcPtr,
                               Fragrecord *fragPtrP,
                               Uint32 ptrI = RNIL);

 public:
  void next_scanconf_load_diskpage_callback(Signal *signal, Uint32, Uint32);

  void tupcommit_conf_callback(Signal *signal, Uint32 tcPtrI);

 private:
  void tupcommit_conf(Signal *signal, TcConnectionrecPtr, Fragrecord *);

  void mark_end_of_lcp_restore(Signal *signal);
  void log_fragment_copied(Signal *signal);

  // ----------------------------------------------------------------
  // These are variables handling the records. For most records one
  // pointer to the array of structs, one pointer-struct, a file size
  // and a first free record variable. The pointer struct are temporary
  // variables that are kept on the class object since there are often a
  // great deal of those variables that exist simultaneously and
  // thus no perfect solution of handling them is currently available.
  // ----------------------------------------------------------------
  /* -------------------------------------------------------------------------
   */
  /*       POSITIONS WITHIN THE ATTRINBUF AND THE MAX SIZE OF DATA WITHIN AN */
  /*       ATTRINBUF. */
  /* -------------------------------------------------------------------------
   */

#define ZADDFRAGREC_FILE_SIZE 2
  AddFragRecord *addFragRecord;
  AddFragRecordPtr addfragptr;
  UintR cfirstfreeAddfragrec;
  UintR caddfragrecFileSize;
  Uint32 c_active_add_frag_ptr_i;

  // Configurable
 public:
  Fragrecord_pool c_fragment_pool;
  RSS_AP_SNAPSHOT(c_fragment_pool);

  Uint32 get_num_fragments() { return c_num_fragments; }
  CopyFragRecord_pool c_copy_fragment_pool;
  CopyActiveRecord_pool c_copy_active_pool;

 private:
#define ZGCPREC_FILE_SIZE 1
  GcpRecord *gcpRecord;
  GcpRecordPtr gcpPtr;
  UintR cgcprecFileSize;

  // MAX_NDB_NODES is the size of this array
  HostRecord *hostRecord;
  UintR chostFileSize;

#define ZNO_CONCURRENT_LCP 1
  LcpRecord *lcpRecord;
  LcpRecordPtr lcpPtr;
  UintR cfirstfreeLcpLoc;
  UintR clcpFileSize;

  LogPartRecord *logPartRecord;
  UintR clogPartFileSize;

  Uint32 clogFileSize;  // In MBYTE
  /* Max entries for log file:mb meta info in file page zero */
  Uint32 cmaxLogFilesInPageZero;
  /* Max valid entries for log file:mb meta info in file page zero
   *  = cmaxLogFilesInPageZero - 1
   * as entry zero (for current file) is invalid.
   */
  Uint32 cmaxValidLogFilesInPageZero;

#if defined VM_TRACE || defined ERROR_INSERT
  Uint32 cmaxLogFilesInPageZero_DUMP;
#endif

#if defined ERROR_INSERT
  Uint32 delayOpenFilePtrI;
  /**
   * ERROR_INSERT 5113 (timing only, see ZDELAY_NEXT_COPY_ROW): true while
   * the delayed CONTINUEB continuation executes the real nextRecordCopy
   * body, so that call is not parked again (consumed at nextRecordCopy
   * entry).
   */
  bool m_delay_copy_reentry = false;
  /**
   * ERROR_INSERT 5113: tc connect record i-value of the (single) parked
   * copy-fetch continuation, RNIL when none is pending.  Enforces at most
   * one delayed CONTINUEB per copy process so the throttle cannot turn
   * into a self-amplifying signal storm.
   */
  Uint32 m_delay_copy_park_tc = RNIL;
  /**
   * ERROR_INSERT 5150 (PK-8) and 5161 (PK-8b): park records whose replay
   * this instance holds until NODE_FAILREP clears the insert, chained
   * through m_next, and whether the single re-check timer is scheduled.
   * One timer per instance, never one per record: the time queue holds
   * 512 entries.
   */
  Uint32 m_join_agg_held_flush_head = RNIL;
  bool m_join_agg_held_flush_timer = false;
  /**
   * PK-8 selects one held NULL_ROW, PK-8b one held SCAN_FRAGREQ, per
   * instance and arming. The park record index identifies that request
   * until replay; the iteration distinguishes later uses of the same
   * pool slot or coordinator. The guard may report rejection only during
   * this record's replay, and joinAggCoordinatorDown ignores m_connected
   * for it.
   */
  Uint32 m_join_agg_observed_park = RNIL;
  Uint32 m_join_agg_observed_iteration = 0;
  bool m_join_agg_observed_replay = false;
#endif

  // Configurable
  LogFileRecord *logFileRecord;
  UintR clogFileFileSize;

#define ZLFO_MIN_FILE_SIZE 256
  // RedoBuffer/32K minimum ZLFO_MIN_FILE_SIZE
  LogFileOperationRecord *logFileOperationRecord;
  UintR clfoFileSize;

#define ZPAGE_REF_FILE_SIZE 20
  PageRefRecord *pageRefRecord;
  UintR cfirstfreePageRef;
  UintR cpageRefFileSize;

  // Configurable
 public:
  Tablerec *tablerec;
  UintR ctabrecFileSize;

 private:
  // MAX_NDB_NODES is the size of this array
  TcNodeFailRecord *tcNodeFailRecord;
  UintR ctcNodeFailrecFileSize;

  Uint32 c_firstInNodeGroup;

  /**
   * The below variables are a set of block variables that
   * are used heavily in executions of scan and key operations.
   * Most of them are set up again after each real-time break.
   */
  ScanRecordPtr scanptr;
  FragrecordPtr fragptr;
  FragrecordPtr prim_tab_fragptr;
  TablerecPtr tabptr;
  Uint32 m_scan_direct_count;
  Uint32 m_tot_scan_direct_count;
  /**
   * Keep track if we should unwind the stack before calling
   * send_next_NEXT_SCANREQ.
   */
  Uint32 m_in_send_next_scan;

  // ------------------------------------------------------------------------
  // These variables are used to store block state which do not need arrays
  // of struct's.
  // ------------------------------------------------------------------------
  Uint32 c_lcpId_sent_last_LCP_FRAG_ORD;
  Uint32 c_localLcpId_sent_last_LCP_FRAG_ORD;
  Uint32 c_lcpId;
  Uint32 cnoOfFragsCheckpointed;
  Uint32 c_last_force_lcp_time;
  Uint32 c_free_mb_force_lcp_limit;  // Force lcp when less than this free mb
  Uint32
      c_free_mb_tail_problem_limit;  // Set TAIL_PROBLEM when less than this..

  Uint32 c_max_scan_direct_count;
/* ------------------------------------------------------------------------- */
/*THIS STATE VARIABLE IS ZTRUE IF AN ADD NODE IS ONGOING. ADD NODE MEANS     */
/*THAT CONNECTIONS ARE SET-UP TO THE NEW NODE.                               */
/* ------------------------------------------------------------------------- */
  Uint8 caddNodeState;
  /* -------------------------------------------------------------------------
   */
  /*THIS VARIABLE SPECIFIES WHICH TYPE OF RESTART THAT IS ONGOING */
  /* -------------------------------------------------------------------------
   */
  Uint16 cstartType;
  /* -------------------------------------------------------------------------
   */
  /*THIS VARIABLE INDICATES WHETHER AN INITIAL RESTART IS ONGOING OR NOT. */
  /* -------------------------------------------------------------------------
   */
  Uint8 cinitialStartOngoing;
  /* -------------------------------------------------------------------------
   */
  /*THIS VARIABLE KEEPS TRACK OF WHEN TUP AND ACC HAVE COMPLETED EXECUTING */
  /*THEIR UNDO LOG. */
  /* -------------------------------------------------------------------------
   */
  ExecUndoLogState csrExecUndoLogState;
  /* -------------------------------------------------------------------------
   */
  /*THIS VARIABLE KEEPS TRACK OF WHEN TUP AND ACC HAVE CONFIRMED COMPLETION */
  /*OF A LOCAL CHECKPOINT ROUND. */
  /* -------------------------------------------------------------------------
   */
  LcpCloseState clcpCompletedState;
  /* -------------------------------------------------------------------------
   */
  /*DURING CONNECTION PROCESSES IN SYSTEM RESTART THESE VARIABLES KEEP TRACK */
  /*OF HOW MANY CONNECTIONS AND RELEASES THAT ARE TO BE PERFORMED. */
  /* -------------------------------------------------------------------------
   */
  /***************************************************************************>*/
  /*THESE VARIABLES CONTAIN INFORMATION USED DURING SYSTEM RESTART. */
  /***************************************************************************>*/
  /* -------------------------------------------------------------------------
   */
  /*THIS VARIABLE IS ZTRUE IF THE SIGNAL START_REC_REQ HAVE BEEN RECEIVED. */
  /*RECEPTION OF THIS SIGNAL INDICATES THAT ALL FRAGMENTS THAT THIS NODE */
  /*SHOULD START HAVE BEEN RECEIVED. */
  /* -------------------------------------------------------------------------
   */
  enum {
    SRR_INITIAL = 0,
    SRR_START_REC_REQ_ARRIVED = 1,
    SRR_REDO_COMPLETE = 2,
    SRR_FIRST_LCP_DONE = 3
  } cstartRecReq;
  Uint32 cstartRecReqData;

  /**
   * This is no of sent GSN_EXEC_FRAGREQ during this log phase
   */
  Uint32 cnoOutstandingExecFragReq;

  /* -------------------------------------------------------------------------
   */
  /*THIS VARIABLE KEEPS TRACK OF WHICH OF THE FIRST TWO RESTART PHASES THAT */
  /*HAVE COMPLETED. */
  /* -------------------------------------------------------------------------
   */
  Uint8 csrPhaseStarted;
  /* -------------------------------------------------------------------------
   */
  /*NUMBER OF PHASES COMPLETED OF EXECUTING THE FRAGMENT LOG. */
  /* -------------------------------------------------------------------------
   */
  Uint8 csrPhasesCompleted;
  /* -------------------------------------------------------------------------
   */
  /*THE BLOCK REFERENCE OF THE MASTER DIH DURING SYSTEM RESTART. */
  /* -------------------------------------------------------------------------
   */
  BlockReference cmasterDihBlockref;
  /* -------------------------------------------------------------------------
   */
  /*THIS VARIABLE IS THE HEAD OF A LINKED LIST OF FRAGMENTS WAITING TO BE */
  /*RESTORED FROM DISK. */
  /* -------------------------------------------------------------------------
   */
  Fragrecord_fifo c_lcp_waiting_fragments;    // StartFragReq'ed
  Fragrecord_fifo c_lcp_restoring_fragments;  // Restoring as we speek
  Fragrecord_fifo c_lcp_complete_fragments;   // Restored
  Fragrecord_fifo c_queued_lcp_frag_ord;      // Queue for LCP_FRAG_ORDs

  CopyFragRecord_fifo c_copy_fragment_queue;
  bool c_copy_active_ongoing;
  CopyActiveRecord_fifo c_copy_active_queue;
  /* -------------------------------------------------------------------------
   */
  /*USED DURING SYSTEM RESTART, INDICATES THE OLDEST GCI THAT CAN BE RESTARTED
   */
  /*FROM AFTER THIS SYSTEM RESTART. USED TO FIND THE LOG TAIL. */
  /* -------------------------------------------------------------------------
   */
  UintR crestartOldestGci;
  /* -------------------------------------------------------------------------
   */
  /*USED DURING SYSTEM RESTART, INDICATES THE NEWEST GCI THAT CAN BE RESTARTED
   */
  /*AFTER THIS SYSTEM RESTART. USED TO FIND THE LOG HEAD. */
  /* -------------------------------------------------------------------------
   */
  UintR crestartNewestGci;

  bool c_is_first_gcp_save_started;
  /* -------------------------------------------------------------------------
   */
  /*THE NUMBER OF LOG FILES. SET AS A PARAMETER WHEN NDB IS STARTED. */
  /* -------------------------------------------------------------------------
   */
  UintR cnoLogFiles;
  /* -------------------------------------------------------------------------
   */
  /*THESE TWO VARIABLES CONTAIN THE NEWEST GCI RECEIVED IN THE BLOCK AND THE */
  /*NEWEST COMPLETED GCI IN THE BLOCK. */
  /* -------------------------------------------------------------------------
   */
  UintR cnewestGci;
  UintR cnewestCompletedGci;
  /* -------------------------------------------------------------------------
   */
  /*THIS VARIABLE ONLY PASSES INFORMATION FROM STTOR TO STTORRY = TEMPORARY */
  /* -------------------------------------------------------------------------
   */
  Uint16 csignalKey;
  /* -------------------------------------------------------------------------
   */
  /*THIS VARIABLE CONTAINS THE CURRENT START PHASE IN THE BLOCK. IS ZNIL IF */
  /*NO SYSTEM RESTART IS ONGOING. */
  /* -------------------------------------------------------------------------
   */
  Uint16 cstartPhase;
  /* -------------------------------------------------------------------------
   */
  /*THIS VARIABLE CONTAIN THE CURRENT GLOBAL CHECKPOINT RECORD. IT'S RNIL IF */
  /*NOT A GCP SAVE IS ONGOING. */
  /* -------------------------------------------------------------------------
   */
  UintR ccurrentGcprec;
/* ------------------------------------------------------------------------- */
/* These variables are used to keep track of what time we have reported so   */
/* far in the TIME_SIGNAL handling.                                          */
/* ------------------------------------------------------------------------- */
  NDB_TICKS c_latestTIME_SIGNAL;
  Uint64 c_elapsed_time_millis;

  /* -------------------------------------------------------------------------
   */
  /*THESE VARIABLES CONTAIN THE BLOCK REFERENCES OF THE OTHER NDB BLOCKS. */
  /*ALSO THE BLOCK REFERENCE OF MY OWN BLOCK = LQH */
  /* -------------------------------------------------------------------------
   */
  BlockReference caccBlockref;
  BlockReference ctupBlockref;
  BlockReference ctuxBlockref;
  BlockReference cownref;
  Uint32 cTransactionDeadlockDetectionTimeout;
  UintR cLqhTimeOutCount;
  UintR cLqhTimeOutCheckCount;
  /* -------------------------------------------------------------------------
   */
  /*THIS VARIABLE CONTAINS MY OWN PROCESSOR ID. */
  /* -------------------------------------------------------------------------
   */
  NodeId cownNodeid;

  /* -------------------------------------------------------------------------
   */
  /*THESE VARIABLES CONTAIN INFORMATION ABOUT THE OTHER NODES IN THE SYSTEM */
  /*THESE VARIABLES ARE MOSTLY USED AT SYSTEM RESTART AND ADD NODE TO SET-UP */
  /*AND RELEASE CONNECTIONS TO OTHER NODES IN THE CLUSTER. */
  /* -------------------------------------------------------------------------
   */
  /* -------------------------------------------------------------------------
   */
  /*THIS ARRAY CONTAINS THE PROCESSOR ID'S OF THE NODES THAT ARE ALIVE. */
  /*CNO_OF_NODES SPECIFIES HOW MANY NODES THAT ARE CURRENTLY ALIVE. */
  /*CNODE_VERSION SPECIFIES THE NDB VERSION EXECUTING ON THE NODE. */
  /* -------------------------------------------------------------------------
   */
  UintR cpackedListIndex;
  Uint16 cpackedList[ABS_MAX_NDB_NODES];
  UintR cnodeData[ABS_MAX_NDB_NODES];
  UintR cnodeStatus[ABS_MAX_NDB_NODES];
  UintR cnoOfNodes;

  NdbNodeBitmask m_sr_nodes;
  NdbNodeBitmask m_sr_exec_sr_req;
  NdbNodeBitmask m_sr_exec_sr_conf;

  /* -------------------------------------------------------------------------
   */
  /* THIS VARIABLE CONTAINS THE DIRECTORY OF A HASH TABLE OF ALL ACTIVE */
  /* OPERATION IN THE BLOCK. IT IS USED TO BE ABLE TO QUICKLY ABORT AN */
  /* OPERATION WHERE THE CONNECTION WAS LOST DUE TO NODE FAILURES. IT IS */
  /* ACTUALLY USED FOR ALL ABORTS COMMANDED BY TC. */
  /* -------------------------------------------------------------------------
   */
  UintR preComputedRequestInfoMask;

#define TRANSID_HASH_SIZE 131072
  Uint32 *ctransidHash;
  Uint32 ctransidHashSize;

  Uint32 c_diskless;
  Uint32 c_o_direct;
  Uint32 c_o_direct_sync_flag;
  Uint32 m_use_om_init;
  Uint32 c_error_insert_table_id;

  /**
   * Rate-limited logging of replica rowid mismatch rejections (error 1245,
   * ZREPLICA_ROWID_MISMATCH), to both the node log and the cluster log
   * (warningEvent). At most two lines per 10 s window per instance with a
   * suppressed-occurrence count; the REF itself and the ERROR_INSERT 5118
   * escalation are never throttled. Unlike the DBTUP 899 logging there is
   * no started-gate: verification only runs in normal operation
   * (activeCreat == AC_NORMAL), never during copy/replay/restore.
   */
  NDB_TICKS m_rowid_mismatch_window_start;
  Uint32 m_rowid_mismatch_window_count;
  Uint32 m_rowid_mismatch_suppressed;
  void log_replica_rowid_mismatch(const TcConnectionrec *regTcPtr,
                                  Uint32 resolved_op, Uint32 localKey1,
                                  Uint32 localKey2);

  /**
   * Per-hop capability check for replica rowid forwarding: does the data
   * node we are about to forward an LQHKEYREQ to understand the
   * rowid-carrying ZINSERT_TTL/ZUPDATE/ZDELETE/ZWRITE shapes
   * (ndbd_replica_rowid_forwarding)? Evaluated by EVERY forwarding hop in
   * packLqhkeyreqLab -- the primary before attaching and every middle
   * replica before passing the flag on -- so mixed-version chains degrade
   * to the legacy rowid-less shapes exactly at the first unsupporting hop
   * (new->new->old: the middle strips; new->old->new: the primary strips
   * and the middle, having received no rowid, never self-attaches).
   * Inline: sits on the per-forwarded-operation hot path.
   *
   * ERROR_INSERT 5119 makes this node treat EVERY peer as unsupporting,
   * emulating an old-version next replica for mixed-version autotests on
   * a homogeneous cluster (arm on the middle's node to emulate an old
   * tail, on the primary's node to emulate an old middle). Send-side
   * only; receiver verification is unaffected.
   */
  bool replica_rowid_forwarding_supported(Uint32 nodeId) const {
#ifdef ERROR_INSERT
    if (ERROR_INSERTED(5119)) {
      return false;
    }
#endif
    return ndbd_replica_rowid_forwarding(getNodeInfo(nodeId).m_version);
  }

  /*
   * TTL related: insert semantics for an insert over an expired row (see
   * execLQHKEYREQ and ndbd_ttl_insert_as_insert). True when every replica
   * after this one in the operation's chain runs a version that supports
   * it. A node id that cannot be looked up counts as not supporting.
   */
  bool ttl_insert_as_insert_node_supported(Uint32 nodeId) const {
    if (nodeId == 0 || nodeId >= MAX_NDB_NODES) {
      return false;
    }
    return ndbd_ttl_insert_as_insert(getNodeInfo(nodeId).m_version);
  }
  bool ttl_insert_as_insert_supported(const TcConnectionrec *regTcPtr) const {
    const Uint32 laterReplicas =
        Uint32(regTcPtr->lastReplicaNo) - Uint32(regTcPtr->seqNoReplica);
    if (laterReplicas >= 1 &&
        !ttl_insert_as_insert_node_supported(regTcPtr->nextReplica)) {
      return false;
    }
    if (laterReplicas >= 2 &&
        !ttl_insert_as_insert_node_supported(regTcPtr->nodeAfterNext[0])) {
      return false;
    }
    if (laterReplicas >= 3 &&
        !ttl_insert_as_insert_node_supported(regTcPtr->nodeAfterNext[1])) {
      return false;
    }
    return true;
  }

  void evict(LogPartRecord::RedoPageCache &, Uint32 cnt,
             LogPartRecord *logPartPtrP);
  void do_evict(LogPartRecord::RedoPageCache &, Ptr<RedoCacheLogPageRecord>,
                LogPartRecord *logPartPtrP);
  void addCachePages(LogPartRecord::RedoPageCache &, Uint32 partNo,
                     Uint32 startPageNo, LogFileOperationRecord *,
                     LogPartRecord *logPartPtrP);
  void release(LogPartRecord::RedoPageCache &, LogPartRecord *logPartPtrP);

  struct RedoOpenFileCache {
    RedoOpenFileCache() : m_lru(m_pool), m_hits(0), m_close_cnt(0) {}

    LogFileRecord_fifo m_lru;
    LogFileRecord_pool m_pool;
    Uint32 m_hits;
    Uint32 m_close_cnt;
  } m_redo_open_file_cache;

  void openFileRw_cache(Signal *signal, LogFileRecordPtr olfLogFilePtr);
  void closeFile_cache(Signal *signal, LogFileRecordPtr logFilePtr, Uint32);
  void release(Signal *, RedoOpenFileCache &);

 public:
  void execINFO_GCP_STOP_TIMER(Signal *);
  Uint32 c_gcp_stop_timer;

  bool is_same_trans(Uint32 opId, Uint32 trid1, Uint32 trid2);
  void get_op_info(Uint32 opId, Uint32 *hash, Uint32 *gci_hi, Uint32 *gci_lo,
                   Uint32 *transId1, Uint32 *transId2);
  void accminupdate(Signal *, Uint32 opPtrI, const Local_key *);
  void accremoverow(Signal *, Uint32 opPtrI, const Local_key *);

  /**
   *
   */
  struct CommitAckMarker {
    static constexpr Uint32 TYPE_ID = RT_DBLQH_COMMIT_ACK_MARKER;
    Uint32 m_magic;

    CommitAckMarker() : m_magic(Magic::make(TYPE_ID)) {}

    ~CommitAckMarker() {}

    Uint32 transid1;
    Uint32 transid2;

    Uint32 apiRef;    // Api block ref
    Uint32 apiOprec;  // Connection Object in NDB API
    BlockReference tcRef;
    union {
      Uint32 nextPool;
      Uint32 nextHash;
    };
    Uint32 prevHash;
    Uint32 reference_count;
    bool in_hash;
    bool removed_by_fail_api;

    inline bool equal(const CommitAckMarker &p) const {
      return ((p.transid1 == transid1) && (p.transid2 == transid2));
    }
    
    inline Uint32 hashValue() const {
      return transid1 ^ (transid2 >> 12);
    }
  };
  static constexpr Uint32 DBLQH_COMMIT_ACK_MARKER_TRANSIENT_POOL_INDEX = 2;
  typedef Ptr<CommitAckMarker> CommitAckMarkerPtr;
  typedef TransientPool<CommitAckMarker> CommitAckMarker_pool;
  typedef DLHashTable<CommitAckMarker_pool> CommitAckMarker_hash;

  CommitAckMarker_pool m_commitAckMarkerPool;
  CommitAckMarker_hash m_commitAckMarkerHash;
  typedef CommitAckMarker_hash::Iterator CommitAckMarkerIterator;
  void execREMOVE_MARKER_ORD(Signal *signal);
  void scanMarkers(Signal *signal, Uint32 tcNodeFail, Uint32 i);
  bool check_tc_and_update_max_instance(BlockReference ref,
                                        TcNodeFailRecord *tcNodeFailPtr);

  void ndbdFailBlockCleanupCallback(Signal *signal, Uint32 failedNodeID,
                                    Uint32 ignoredRc);

/**
 * These are the costs in nanoseconds that we attach to certain events
 * in the LDM threads and Query threads.
 *
 * SCAN_CONF_RATE is the cost of scanning one row and applying some filter.
 * SCAN_REF_RATE is the cost of scanning one row and the filter returns
 * that row isn't read, so the read cost is removed.
 * SCAN_READ_RATE is the extra cost per word of data we send in the scan.
 * READ/WRITE_KEY_CONF_RATE is the cost of a small read/write operation.
 * READ/WRITE_KEY_REF_RATE is the same for a failed r/w operation.
 * KEY_READ/WRITE_RATE is the extra cost per word read/written.
 * INTERPRETER_RATE is the extra cost per interpreter instruction executed.
 */
#define SCAN_CONF_RATE 750
#define SCAN_REF_RATE 400
#define SCAN_READ_RATE 6
#define READ_KEY_CONF_RATE 1250
#define READ_KEY_REF_RATE 768
#define WRITE_KEY_CONF_RATE 4000
#define WRITE_KEY_REF_RATE 2000
#define KEY_READ_RATE 6
#define KEY_WRITE_RATE 12
#define INTERPRETER_RATE 12

#define RATE_REPORT_LIMIT_NS (256 * 1024) // Send when 256us been detected
#define MAX_RATE_REPORT_LIMIT_US (10 * 1000 * 1000)
#define DISK_SPACE_REPORT_LIMIT (64)
#define MEMORY_REPORT_LIMIT (16)

  struct DatabaseRecord {
    DatabaseRecord()
    {
      m_in_memory_page8k = 0;
      m_disk_space_page32k = 0;
      m_last_rep_in_memory_page8k = 0;
      m_last_rep_disk_space_page32k = 0;
      m_is_memory_quota_exceeded = false;
      m_is_disk_quota_exceeded = false;
      m_report_deferred = false;
      m_continue_delay = 0;
      m_memory_report_limit = 0;
      m_disk_space_report_limit = 0;
      m_rate_report_limit_ns = 0;
      m_is_user = 0;
    }
    DatabaseRecord(Dblqh &dblqh, Uint32);
    Uint32 m_magic;
    Uint32 m_database_id;
    Uint32 m_database_version;

    Uint64 prevHash;
    union {
      Uint64 nextPool;
      Uint64 nextHash;
    };

    std::atomic<unsigned int> m_in_memory_page8k;
    std::atomic<unsigned int> m_disk_space_page32k;
    std::atomic<Uint64> m_rate_usage;

    /* Last reported use of memory and disk */
    Uint32 m_last_rep_in_memory_page8k;
    Uint32 m_last_rep_disk_space_page32k;

    bool m_is_memory_quota_exceeded;
    bool m_is_disk_quota_exceeded;
    /* A report the full buffer turned away; execSEND_PACKED retries it. */
    bool m_report_deferred;

    Uint32 m_memory_report_limit;
    Uint32 m_disk_space_report_limit;
    Uint32 m_rate_report_limit_ns;
    NDB_TICKS m_last_quota_report_time;

    Uint32 m_continue_delay;

    Uint32 m_is_user;

    inline bool equal(const DatabaseRecord & p) const
    {
      return (p.m_database_id == m_database_id);
    }
    Uint32 hashValue() const;
  };
  typedef Ptr64<DatabaseRecord> DatabaseRecordPtr;
  typedef RecordPool64<RWPool64<DatabaseRecord> > DatabaseRecord_pool;
  DatabaseRecord_pool m_databaseRecordPool;
  typedef DL64HashTable<DatabaseRecord_pool, DatabaseRecord> DatabaseRecord_hash;
  DatabaseRecord_hash m_databaseRecordHash;
  NdbMutex m_database_hash_mutex;
  void lock_database_hash()
  {
    NdbMutex_Lock(&m_database_hash_mutex);
  }
  void unlock_database_hash()
  {
    NdbMutex_Unlock(&m_database_hash_mutex);
  }
  bool is_disk_quota_exceeded(Uint32 tableId, EmulatedJamBuffer *jamBuf);

  struct SendDatabaseQuotaRep {
    Uint32 m_database_id;
    Uint32 m_requestInfo;
    Uint32 m_diff_memory_usage;
    Uint32 m_diff_disk_space_usage;
    Uint32 m_rate_usage;
    Uint32 nextPool;
  };
#define ZSEND_DATABASE_QUOTA_REP_FILE_SIZE 200
  typedef Ptr<SendDatabaseQuotaRep> SendDatabaseQuotaRepPtr;
  SendDatabaseQuotaRep *c_send_database_quota_rec;
  Uint32 c_send_database_quota_rep_file_size;
  Uint32 m_num_send_database_quota_rep;
  /* Records with m_report_deferred set, retried after each drain. */
  Uint32 m_num_deferred_quota_reports;
  /* Hash bucket where the retry walk last stopped on a full buffer: the
   * next walk starts there, so a record turned away twice is reached
   * before any record deferred after it. */
  Uint64 m_deferred_walk_bucket;
  bool m_restart_completed;

  struct MonotonicCounters {
    MonotonicCounters() : operations(0) {}

    Uint64 operations;

    Uint32 build_event_rep(Signal *signal) const {
      /*
        Read saved value from CONTINUEB, subtract from
        counter and write to EVENT_REP
      */
      struct {
        const Uint64 *ptr;
        Uint64 old;
      } vars[] = {{&operations, 0}};
      const size_t num = sizeof(vars) / sizeof(vars[0]);

      signal->theData[0] = NDB_LE_OperationReportCounters;

      // Read old values from signal
      for (size_t i = 0; i < num; i++) {
        vars[i].old = (signal->theData[1 + (2 * i) + 1] |
                       (Uint64(signal->theData[1 + (2 * i)]) << 32));
      }

      // Write difference back to signal
      for (size_t i = 0; i < num; i++) {
        signal->theData[1 + i] = (Uint32)(*vars[i].ptr - vars[i].old);
      }
      return 1 + num;
    }

    Uint32 build_continueB(Signal *signal) const {
      /* Save current value of counters to CONTINUEB */
      const Uint64 *vars[] = {&operations};
      const size_t num = sizeof(vars) / sizeof(vars[0]);

      for (size_t i = 0; i < num; i++) {
        signal->theData[1 + i * 2] = Uint32(*vars[i] >> 32);
        signal->theData[1 + i * 2 + 1] = Uint32(*vars[i]);
      }
      return 1 + num * 2;
    }

  } c_Counters;

  Uint32 c_max_redo_lag;
  Uint32 c_max_redo_lag_counter;
  Uint64 cTotalLqhKeyReqCount;
  Uint32 c_max_parallel_scans_per_frag;

  Uint64 c_keyOverloads;

  /* All that apply */
  Uint64 c_keyOverloadsTcNode;
  Uint64 c_keyOverloadsReaderApi;
  Uint64 c_keyOverloadsPeerNode;
  Uint64 c_keyOverloadsSubscriber;

  Uint64 c_scanSlowDowns;

  /**
     Startup logging:

     c_fragmentsStarted:
       Total number of fragments started as part of node restart
     c_fragmentsStartedWithCopy:
       Number of fragments started by complete copy where no useful LCP was
       accessible for the fragment.

     c_fragmentCopyStart:
       Time of start of copy fragment
     c_fragmentsCopied:
       Number of fragments copied
     c_totalCopyRowsIns:
       Total number of rows inserted as part of copy process
     c_totalCopyRowsDel:
       Total number of rows deleted as part of copy process
     c_totalBytesCopied:
       Total number of bytes sent over the wire as part of the copy process
  */
  Uint32 c_fragmentsStarted;
  Uint32 c_fragmentsStartedWithCopy; /* Non trans -> 2PINR */

  Uint64 c_fragmentCopyStart;
  Uint32 c_fragmentsCopied;
  Uint64 c_totalCopyRowsIns;
  Uint64 c_totalCopyRowsDel;
  Uint64 c_totalBytesCopied;

  bool is_first_instance();
  bool is_copy_frag_in_progress();
  bool is_scan_ok(ScanRecord *, Fragrecord::FragStatus);
  void set_min_keep_gci(Uint32 max_completed_gci);

  void sendRESTORABLE_GCI_REP(Signal *, Uint32 gci);
  void start_synch_gcp(Signal *);
  void start_local_lcp(Signal *, Uint32 lcpId, Uint32 localLcpId);

  void execLCP_ALL_COMPLETE_CONF(Signal *);
  void execSET_LOCAL_LCP_ID_CONF(Signal *);
  void execCOPY_FRAG_NOT_IN_PROGRESS_REP(Signal *);
  void execCUT_REDO_LOG_TAIL_REQ(Signal *);

  bool c_encrypted_filesystem;

  /**
   * Variable keeping track of which GCI to keep in REDO log
   * after completing a LCP.
   */
  Uint32 c_max_keep_gci_in_lcp;
  Uint32 c_keep_gci_for_lcp;
  bool c_first_set_min_keep_gci;

  /**
   * Some code and variables to serialize access to NDBCNTR for
   * writes of the local sysfile.
   */
  bool c_start_phase_9_waiting;
  bool c_outstanding_write_local_sysfile;
  bool c_send_gcp_saveref_needed;

  /**
   * Variable that keeps track of maximum GCI that was recorded in the
   * LCP. When this GCI is safe on disk the entire LCP is safe on disk.
   */
  Uint32 c_max_gci_in_lcp;

  /* Have we sent WAIT_COMPLETE_LCP_CONF yet */
  bool c_local_lcp_sent_wait_complete_conf;

  /* Have we sent WAIT_ALL_COMPLETE_LCP_REQ yet */
  bool c_local_lcp_sent_wait_all_complete_lcp_req;

  /**
   * Current ongoing local LCP id, == 0 means distributed LCP */
  Uint32 c_localLcpId;
  bool is_local_lcp() const;

  /* Track if any node waiting for LCP */
  bool c_any_node_waiting_for_lcp;
  bool is_any_node_waiting_for_lcp();

  /* Counter for starting local LCP ordered by UNDO log overload */
  Uint32 c_current_local_lcp_table_id;

  /**
   * Set flag that indicates that first distributed LCP is started.
   * This means that we should distribute the signal
   * RESTORABLE_GCI_REP to the backup block even if first LCP isn't
   * done yet.
   */
  bool m_first_distributed_lcp_started;
  /**
   * 0/1 toggled for each local LCP executed to keep track of which
   * fragments have been started as part of this local LCP and which
   * haven't.
   */
  Uint8 c_current_local_lcp_instance;

  /* Variable set when local LCP starts and when it stops it is reset */
  bool c_local_lcp_started;

  /**
   * Variable set when local LCP is started due to UNDO log overload.
   */
  bool c_full_local_lcp_started;

  /* Is Copy Fragment process currently ongoing */
  bool c_copy_fragment_in_progress;

  void start_lcp_on_table(Signal *);
  void send_lastLCP_FRAG_ORD(Signal *);

  /**
   * Variables tracking state of Halt/Resume Copy Fragment process on
   * Client side (starting node). Also methods.
   * ------------------------------------------
   */

  /**
   * Is UNDO log currently overloaded
   * Going from false to true triggers sending HALT messages to
   * live node(s).
   * Going from true to false triggers sending RESUME messages to
   * live node(s).
   */
#define ZLCP_CHECK_INDEX 0
#define ZBACKUP_CHECK_INDEX 1
#define ZCOPY_FRAGREQ_CHECK_INDEX 2
  bool c_undo_log_overloaded;

  Uint32 c_num_nodes_in_our_nodegroup;
  Uint32 c_nodes_in_our_nodegroup[MAX_REPLICAS - 1];
  void setup_nodegroup_info();

  void send_prepare_copy_frag_conf(Signal *, PrepareCopyFragReq &, Uint32,
                                   Uint32);
  /**
   * Variables tracking state of Halt/Resume Copy Fragment process on
   * Server side (live node).
   */
  bool c_copy_frag_live_node_halted;
  Uint32 c_num_blocked_copy_fragment_processes;
  Uint32 c_blocked_copy_fragment_processes[ZMAX_PARALLEL_COPY_FRAGMENT_OPS];
  void block_copy_fragment_process(ScanRecord*, Uint32);
  void resume_one_copy_fragment_process(Signal*);
  void send_resume_copy_frag_conf(Signal*);
  void start_new_copyFragReq(Signal*);

  /**
   * Track CPU usage to adaptively change speed of live node copying to
   * starting nodes.
   *
   * cmaxWordsAtNodeRec keeps track of how many words that currently are
   * outstanding in a node recovery situation.
   *
   * cmaxParallelCopyFragment keeps track of the maximum number of parallel
   * copy fragments.
   *
   * c_active_copyFragReq tracks the current number of copy fragment
   * processes.
   *
   * ctotalMaxWordsAtNodeRec is the total amount of outstanding words we
   * are allowed to handle in all copy fragment processes combined at this
   * point in time.
   */
  Uint32 cmaxWordsAtNodeRec;
  Uint32 ctotalMaxWordsAtNodeRec;
  Uint32 cmaxParallelCopyFragment;
  Uint32 c_active_copyFragReq;
//#define STATS_PARALLEL_COPY_FRAGMENT
#ifdef STATS_PARALLEL_COPY_FRAGMENT
  Uint32 c_outstanding_words_copy_fragreq;
  Uint32 c_outstanding_rows_copy_fragreq;
  Uint32 c_rows_copy_fragreq;
  Uint32 c_words_copy_fragreq;
  Uint64 c_total_rows_copy_fragreq;
  Uint64 c_total_words_copy_fragreq;
#endif

  void update_cpu_usage(Signal*);
  void adjust_copyFragReq_rates(bool);
  void set_max_words_copy_fragreq();
  bool is_ok_to_start_copyFragReq();

  inline bool getAllowRead() const {
    return getNodeState().startLevel < NodeState::SL_STOPPING_3;
  }

  inline bool TRACE_OP_CHECK(const TcConnectionrec *regTcPtr);
#ifdef ERROR_INSERT
  void TRACE_OP_DUMP(const TcConnectionrec *regTcPtr, const char *pos);
#endif

  /* Master node id from READ_NODESCONF, kept current by NODE_FAILREP. */
  Uint32 c_master_node_id;

  Uint32 get_node_status(Uint32 nodeId) const;
  bool check_ndb_versions() const;

  void suspendFile(Signal *signal, Uint32 filePtrI, Uint32 millis,
                   LogPartRecord *logPartPtrP);
  void suspendFile(Signal *signal, Ptr<LogFileRecord> logFile, Uint32 millis);

  void send_runredo_event(Signal *, LogPartRecord *, Uint32 currgci);

  void sendFireTrigConfTc(Signal *signal, BlockReference ref, Uint32 Tdata[]);
  bool check_fire_trig_pass(Uint32 op, Uint32 pass);

  bool handleLCPSurfacing(Signal *signal);
  void commitAlterTable(TablerecPtr tablePtr, const AlterTabReq *req);
  void updateAccTTL(TablerecPtr tablePtr);
  bool is_disk_columns_in_table(Uint32 tableId);
  void sendSTART_FRAGCONF(Signal*);
  void handle_check_system_scans(Signal*);
  Uint32 c_check_scanptr_i[ZMAX_PARALLEL_COPY_FRAGMENT_OPS + 2];
  Uint32 c_check_scanptr_save_line[ZMAX_PARALLEL_COPY_FRAGMENT_OPS + 2];
  Uint32 c_check_scanptr_save_timer[ZMAX_PARALLEL_COPY_FRAGMENT_OPS + 2];

  AlterTabReq c_keep_alter_tab_req;
  Uint32 c_keep_alter_tab_req_len;
  Uint32 c_executing_redo_log;
  Uint32 c_num_fragments_created_since_restart;
  Uint32 c_fragments_in_lcp;
  bool c_wait_lcp_surfacing;
  Uint32 get_committed_mbytes(LogPartRecord *);
  void increment_committed_mbytes(LogPartRecord *, TcConnectionrec *);
  void decrement_committed_mbytes(LogPartRecord *, TcConnectionrec *);
  bool is_restore_phase_done();
  bool is_full_local_lcp_running();
  bool is_lcp_idle(LcpRecord *lcpPtrP);
  bool has_key_info(Uint32 opPtrI);
  Uint32 m_restart_local_latest_lcp_id;

 private:
  bool getNextTcConRec(Uint32 &next, TcConnectionrecPtr &tcConnectptr,
                       Uint32 max_loops);
  bool getNextScanRec(Uint32 &next, ScanRecordPtr &loc_scanptr,
                      Uint32 max_loops);
  bool getNextCommitAckMarker(Uint32 &next,
                              CommitAckMarkerPtr &commitAckMarkerPtr,
                              Uint32 max_loops);
  void checkPoolShrinkNeed(Uint32 pool_index,
                           const TransientFastSlotPool &pool);
  void sendPoolShrink(Uint32 pool_index);
  void shrinkTransientPools(Uint32 pool_index);

  /* Per-scan iteration state for CTE_SCAN_REQ.  Allocated on the first
   * batch, released on EndOfData.
   *
   *   - Non-agg (emit) path: pool i-value round-trips through DBSPJ
   *     (CONF.scanIterI -> REQ.scanIterI) so each concurrent scan has
   *     its own state.  Every CTE_SCAN_REQ re-carries its own AttrInfo
   *     section, so between batches the record needs none.
   *
   *     Within a batch the scan takes real-time breaks (RONDB-1124,
   *     cteScanEmitResults): it sends itself a CONTINUEB and goes on from
   *     there.  For the time of a break the record also holds the request
   *     of the batch (emitReq), what the batch has sent so far, and the
   *     AttrInfo in cinBuf as for an aggregation feed, and emitBreak
   *     says that the queued CONTINUEB owns the record: DBSPJ has no
   *     token of it yet for the first batch, and must not use the one it
   *     has (cteScanReqImpl refuses it).  A scan that ends without a
   *     break in its first batch never allocates a record.
   *
   *   - Agg-feed path: CONTINUEB (self-signal) can't carry sections,
   *     so the user's filter program has to survive on the server
   *     across batches.  On the first call we copy cinBuf into
   *     cinBufInline (or lc_ndbd_pool_malloc'd cinBufOverflow for
   *     programs larger than the inline cap) and pass the pool
   *     i-value through CONTINUEB; continuations resolve the state
   *     and reuse the copy.
   *
   * cinBuf() returns whichever buffer is populated.  Release always
   * frees cinBufOverflow via lc_ndbd_pool_free() if set. */
  static constexpr Uint32 CTE_SCAN_FILTER_INLINE_WORDS = 64;
  struct CteScanIterState {
    static constexpr Uint32 TYPE_ID = RT_DBLQH_CTE_SCAN_ITER;
    Uint32 m_magic;

    CteScanIterState() : m_magic(Magic::make(TYPE_ID)) {}

    Uint32  iterBucket;      // Hash table iterator: bucket index
    char   *iterRaw;         // Hash table iterator: raw entry pointer
    Uint32  groupsSent;      // Groups walked so far (0: the scan starts)
    Uint32  attrInfoLen;     // Words of filter data (0 = no filter)
    Uint32  cinBufInline[CTE_SCAN_FILTER_INLINE_WORDS];
    Uint32 *cinBufOverflow;  // nullptr if attrInfoLen fits inline
    Uint32  nextPool;
    Uint16  senderNodeId;    // Requesting DBSPJ node, for failure cleanup
    Uint16  coordinatorNodeId; // DBTC coordinator node; 0 for non-DBTC callers
    bool    aggFeed;         // Owned by a local continuation, not DBSPJ
    bool    emitBreak;       // Emit path, in a real-time break: owned by
                             // the queued continuation, not DBSPJ
    Uint32  emitRows;        // emitBreak: rows of the batch sent so far
    Uint32  emitRowsToSpj;   // emitBreak: ... of which to the requester
    CteScanReq emitReq;      // emitBreak: the request of the batch

    const Uint32 *cinBuf() const {
      return cinBufOverflow != nullptr ? cinBufOverflow : cinBufInline;
    }
  };
  static constexpr Uint32 DBLQH_CTE_SCAN_ITER_TRANSIENT_POOL_INDEX = 5;
  typedef TransientPool<CteScanIterState> CteScanIterState_pool;
  CteScanIterState_pool c_cteScanIterStatePool;

  static const Uint32 c_transient_pool_count = 6;
  TransientFastSlotPool* c_transient_pools[c_transient_pool_count];
  Bitmask<1> c_transient_pools_shrinking;

 public:
  enum FragmentLockStatusType {
    FRAGMENT_UNLOCKED = 0,
    FRAGMENT_LOCKED_IN_SCAN_MODE = 1,
    FRAGMENT_LOCKED_IN_READ_KEY_MODE = 2,
    FRAGMENT_LOCKED_IN_RK_WK_MODE = 3,
    FRAGMENT_LOCKED_IN_RK_REFRESH_MODE = 4,
    FRAGMENT_LOCKED_IN_WRITE_KEY_MODE = 5,
    FRAGMENT_LOCKED_IN_EXCLUSIVE_MODE = 6
  };
  alignas(NDB_CL) FragmentLockStatusType m_fragment_lock_status;
  FragmentLockStatusType m_old_fragment_lock_status;
  /**
   * Lock mutex statistical variables
   */
  Uint32 m_scan_frag_access;
  Uint32 m_scan_frag_access_contended;
  Uint32 m_scan_frag_access_cond_waits;
  Uint64 m_scan_frag_access_spinloops;
  Uint64 m_scan_frag_access_spintime;
  Uint64 m_scan_frag_access_waittime;

  Uint32 m_read_key_frag_access;
  Uint32 m_read_key_frag_access_contended;
  Uint32 m_read_key_frag_access_cond_waits;
  Uint64 m_read_key_frag_access_spinloops;
  Uint64 m_read_key_frag_access_spintime;
  Uint64 m_read_key_frag_access_waittime;

  Uint32 m_write_key_frag_access;
  Uint32 m_write_key_frag_access_contended;
  Uint32 m_write_key_frag_access_cond_waits;
  Uint64 m_write_key_frag_access_spinloops;
  Uint64 m_write_key_frag_access_spintime;
  Uint64 m_write_key_frag_access_waittime;

  Uint32 m_exclusive_frag_access;
  Uint32 m_exclusive_frag_access_contended;
  Uint32 m_exclusive_frag_access_cond_waits;
  Uint64 m_exclusive_frag_access_spinloops;
  Uint64 m_exclusive_frag_access_spintime;
  Uint64 m_exclusive_frag_access_waittime;

  Uint32 m_upgrade_frag_access;

  alignas(NDB_CL) NdbMutex *m_restore_mutex;
  NdbMutex *m_lock_acc_page_mutex;
  NdbMutex *m_lock_tup_page_mutex;
  Dblqh *c_restore_mutex_lqh;
  Uint32 *m_num_recover_active;
  Uint32 *m_instance_recover_active;
  Uint32 m_num_instances_active;
  Uint32 m_num_restore_threads;
  Uint32 m_num_restores_active;
  Uint32 m_num_local_restores_active;
  Uint32 m_num_copy_restores_active;
  Uint32 m_current_ldm_instance;

  Uint32 m_current_rebuild_indexes_ongoing;
  Uint32 m_next_table_rebuild_indexes;

  bool m_use_mutex_for_log_parts;
  void set_use_mutex_for_log_parts();

  Uint32 get_recover_thread_instance();
  void completed_restore(Uint32 instance);
  bool instance_completed_restore(Uint32 instance);
  void setup_query_thread_for_key_access(Uint32);
  void setup_query_thread_for_scan_access(Uint32);
  void setup_query_thread_for_cte_access();
  void setup_query_thread_for_restore_access(Uint32, Uint32);
  void reset_query_thread_access();
  void reset_restore_thread_access();

  Uint32 getDBACC() { return m_acc_block; }
  Uint32 getDBTUP() { return m_tup_block; }
  Uint32 getDBLQH() { return m_lqh_block; }
  Uint32 getDBTUX() { return m_tux_block; }
  Uint32 getBACKUP() { return m_backup_block; }
  Uint32 getRESTORE() { return m_restore_block; }
  bool check_expand_shrink_ongoing(Uint32, Uint32);
private:
  // Fast path is inline below (in header). Slow path — full
  // tcConnect_pool.seize + ACC/TUP seize with error unwinds — lives
  // out-of-line in DblqhMain.cpp as seize_op_rec_slow.
  bool seize_op_rec(TcConnectionrecPtr &tcConnectptr,
                    bool use_lock,
                    BlockReference tcRef,
                    EmulatedJamBuffer *jamBuf);
  bool seize_op_rec_slow(TcConnectionrecPtr &tcConnectptr,
                         bool use_lock,
                         BlockReference tcRef,
                         EmulatedJamBuffer *jamBuf)
      __attribute__((noinline));
  void release_op_rec(TcConnectionrecPtr tcConnectptr);
  void send_scan_fragref(Signal *, Uint32, Uint32, Uint32, Uint32, Uint32);
  void init_release_scanrec(Signal *signal, ScanRecord *);
  void releaseScanInterpreters(Signal *signal, ScanRecord *);
  void check_pgman_prep_lcp_active_prep_drop_tab(Signal *, Uint32);
  void check_pgman_prep_lcp_active_drop_tab(Signal *, Uint32);
  LogPartRecord *get_log_part_record(Uint32 instanceKey);
  void continue_srPhase3Start(Signal *);
  void continue_srGciLimits(Signal *);
  void continue_execSrCompletedLab(Signal *);
  void continue_srFourthComp(Signal *signal);
  void send_CONTINUEB_all(Signal *, Uint32);
  void init_restart_synch();
  void deinit_restart_synch();
  void restart_synch_state(Signal*, Uint32, Uint32);
  void start_send_exec_conf(Signal*);
  void get_table_frag_instance(Uint32 tableId,
                               Uint32 fragId,
                               Uint32 & instanceNo);
  bool get_table_frag_record(Uint32 tableId,
                             Uint32 fragId,
                             TablerecPtr & tabPtr,
                             FragrecordPtr & fragPtr);
  bool get_table_frag_record_can_fail(Uint32 tableId,
                                      Uint32 fragId,
                                      TablerecPtr & tabPtr,
                                      FragrecordPtr & fragPtr,
                                      Uint32 & instance);
  void prepare_queued_log_write(Signal*,
                                TcConnectionrec*,
                                LogPartRecord*,
                                Uint32);
  void handle_queued_log_write(Signal *, LogPartRecord *, TcConnectionrecPtr);
  void send_handle_queued_log_write(Signal *, TcConnectionrec *tcPtrP,
                                    LogPartRecord *logPartPtrP, Uint32);
  void queued_log_write(Signal *, LogPartRecord *);
  Uint32 count_free_log_pages(LogPartRecord *);

  void check_no_active_scans_at_drop_table(TablerecPtr);

  void lock_log_part(LogPartRecord *logPartPtrP);
  void unlock_log_part(LogPartRecord *logPartPtrP);
  void lock_log_part(LogPartRecord *logPartPtrP, EmulatedJamBuffer*);
  void unlock_log_part(LogPartRecord *logPartPtrP, EmulatedJamBuffer*);

  void print_fragment_mutex_stats(Signal *);
  void send_print_mutex_stats(Signal *);
  bool is_read_key_frag_access(TcConnectionrec *);
  bool is_read_key_delete_frag_access(TcConnectionrec *);
  bool is_write_key_frag_access(TcConnectionrec *);
  bool is_refresh_frag_access(TcConnectionrec *);
  bool is_scan_condition_ready(Fragrecord *);
  bool is_read_key_condition_ready(Fragrecord *, bool);
  bool is_write_key_condition_ready(Fragrecord *);
  bool is_exclusive_condition_ready(Fragrecord *);
#ifdef DEBUG_FRAGMENT_LOCK
  public:
  void print_fragment_lock(Uint32, Uint32);
  void debug_fragment_lock(Fragrecord *fragPtrP, Uint32 line);
  private:
#endif
  void acquire_frag_abort_access(Fragrecord *fragPtrP,
                                 TcConnectionrec *regTcPtr);
  void handle_acquire_frag_abort_access(Fragrecord *fragPtrP,
                                        TcConnectionrec *regTcPtr);
  void acquire_frag_prepare_key_access(Fragrecord *fragPtrP,
                                       TcConnectionrec *regTcPtr);
  void acquire_frag_scan_access(Fragrecord *fragPtrP,
                                TcConnectionrec *regTcPtr);
  void acquire_frag_scan_access_new(Fragrecord *fragPtrP,
                                    TcConnectionrec *regTcPtr);
  void release_frag_access(Fragrecord *fragPtrP);
  void handle_release_frag_access(Fragrecord *fragPtrP);

  void handle_acquire_scan_frag_access(Fragrecord *fragPtrP);

  // Fast path is inline below (in header) — it is the hot path for every
  // LQHKEYREQ. The contended slow path (spin + NdbCondition_Wait) is kept
  // out-of-line since it fires only under lock contention.
  void handle_acquire_read_key_frag_access(Fragrecord *fragPtrP, bool hold_lock,
                                           bool check_exclusive_waiters);
  void handle_acquire_read_key_frag_access_contended(
      Fragrecord *fragPtrP, bool check_exclusive_waiters)
      __attribute__((noinline));
  void handle_acquire_write_key_frag_access(Fragrecord *fragPtrP,
                                            bool hold_lock);
  void handle_acquire_exclusive_frag_access(Fragrecord *fragPtrP,
                                            bool hold_lock);
  void handle_release_scan_frag_access(Fragrecord *fragPtrP);
  void handle_release_read_key_frag_access(Fragrecord *fragPtrP);
  void handle_release_write_key_frag_access(Fragrecord *fragPtrP);
  void handle_release_exclusive_frag_access(Fragrecord *fragPtrP);
  void lock_table_exclusive(Tablerec *tablePtrP);
  void unlock_table_exclusive(Tablerec *tablePtrP);
  void init_frags_to_execute_sr();
  Uint32 get_frags_to_execute_sr();
  void handle_tc_failed_scans(Signal *signal,
                              NodeId nodeId,
                              Uint32 startPtrI);
  void send_handle_tc_failed_scans(Signal *signal,
                                   NodeId nodeId,
                                   Uint32 startPtrI);
  void handleCteNodeFailure(Signal *signal, Uint32 nodeId, Uint32 bucket);
  void handleCteScanNodeFailure(Signal *signal, Uint32 nodeId,
                                Uint32 startPtrI);
  void abortCteOnNodeFailure(Signal *signal, JoinAggregationState *state,
                             Uint32 nodeId);

  /* Frag lock checks */
  bool have_frag_scan_access() const;
  /*
    bool have_frag_read_key_access() const;
    bool have_frag_write_key_access() const;
    bool have_frag_exclusve_access() const;
  */

 public:
  void set_error_value(Uint32 val)
  {
    SET_ERROR_INSERT_VALUE(val);
  }
  void increment_usage_count_for_table(Uint32 tableId);
  void decrement_usage_count_for_table(Uint32 tableId);
  void reset_old_fragment_lock_status();
  FragmentLockStatusType get_fragment_lock_status();
  void acquire_frag_commit_access_write_key();
  void acquire_frag_commit_access_exclusive();

  TcConnectionrec *getOperationPtrP(Uint32 opPtrI);
  void release_frag_access() { release_frag_access(fragptr.p); }
  void release_prim_frag_access() { release_frag_access(prim_tab_fragptr.p); }
  void downgrade_exclusive_to_write_key(Fragrecord *fragPtrP);
  void downgrade_exclusive_to_read_key(Fragrecord *fragPtrP);
  void upgrade_to_exclusive_frag_access();
  void upgrade_to_exclusive_frag_access(Fragrecord *fragPtrP);
  void upgrade_to_exclusive_frag_access_no_return();
  void handle_upgrade_to_exclusive_frag_access(Fragrecord *fragPtrP);
  void upgrade_to_write_key_frag_access();
  void handle_upgrade_to_write_key_frag_access(Fragrecord *fragPtrP);
  void downgrade_from_exclusive_frag_access();
  void downgrade_from_exclusive_frag_access(Fragrecord *fragPtrP);
  void handle_downgrade_from_exclusive_frag_access(Fragrecord *fragPtrP);
  void downgrade_exclusive_to_scan();
  void lock_index_fragment();
  void unlock_index_fragment();
  Fragrecord *get_fragptr(Uint32 tableId, Uint32 fragId);
  LogPartRecord *getLogPart(Uint32 logPartPtrI) {
    LogPartRecordPtr logPartPtr;
    logPartPtr.i = logPartPtrI;
    ptrCheckGuard(logPartPtr, clogPartFileSize, logPartRecord);
    return logPartPtr.p;
  }
  bool getTableFragmentrec(Uint32 tableId,
                           Uint32 fragId,
                           TablerecPtr & tabPtr,
                           FragrecordPtr & fragPtr);
  Uint64 getTuxFragPtrI(EmulatedJamBuffer *jamBuf,
                        Uint32 tableId,
                        Uint32 fragId)
  {
    TablerecPtr tabPtr;
    FragrecordPtr fragPtr;
    if (likely(getTableFragmentrec(tableId,
                                   fragId,
                                   tabPtr,
                                   fragPtr)))
    {
      thrjamDebug(jamBuf);
      return fragPtr.p->tuxFragptr;
    }
    thrjamDebug(jamBuf);
    return RNIL64;
  }
  Uint64 getAccFragPtrI(Uint32 tableId,
                        Uint32 fragId)
  {
#if defined(VM_TRACE) || defined(ERROR_INSERT) || defined(EXTRA_JAM)
    EmulatedJamBuffer* const jamBuf = getThrJamBuf();
#endif
    TablerecPtr tabPtr;
    FragrecordPtr fragPtr;
    if (likely(getTableFragmentrec(tableId,
                                   fragId,
                                   tabPtr,
                                   fragPtr)))
    {
      thrjamDebug(jamBuf);
      return fragPtr.p->accFragptr;
    }
    thrjamDebug(jamBuf);
    return RNIL64;
  }
  Uint64 getTupFragPtrI(Uint32 tableId,
                        Uint32 fragId)
  {
#if defined(VM_TRACE) || defined(ERROR_INSERT) || defined(EXTRA_JAM)
    EmulatedJamBuffer* const jamBuf = getThrJamBuf();
#endif
    TablerecPtr tabPtr;
    FragrecordPtr fragPtr;
    if (likely(getTableFragmentrec(tableId,
                                   fragId,
                                   tabPtr,
                                   fragPtr)))
    {
      thrjamDebug(jamBuf);
      return fragPtr.p->tupFragptr;
    }
    thrjamDebug(jamBuf);
    return RNIL64;
  }

  bool setTuxFragPtrI(Uint32 tableId,
                      Uint32 fragId,
                      Uint64 fragPtrI);
  bool setTupFragPtrI(Uint32 tableId,
                      Uint32 fragId,
                      Uint64 fragPtrI);
  bool setAccFragPtrI(Uint32 tableId,
                      Uint32 fragId,
                      Uint64 fragPtrI);

  Uint32 getTableNumFragments(Uint32 tableId);

  Uint64 getNextTuxFragrec(Uint32 tableId,
                           Uint32 & index);
  Uint64 getNextTupFragrec(Uint32 tableId,
                           Uint32 & index);
  Uint64 getNextAccFragrec(Uint32 tableId,
                           Uint32 & index);
  Uint32 getNextTuxFragid(Uint32 tableId,
                          Uint32 & index);
  Uint32 getNextTupFragid(Uint32 tableId,
                          Uint32 & index);
  Uint32 getNextAccFragid(Uint32 tableId,
                          Uint32 & index);

  static Uint64 getTransactionMemoryNeed(
      const Uint32 ldm_instance_count,
      const ndb_mgm_configuration_iterator *mgm_cfg);

  static size_t getFragmentRecordSize()
  {
    return sizeof(struct Fragrecord);
  }
  static size_t getTableRecordSize()
  {
    return sizeof(struct Tablerec);
  }
  void reset_curr_ldm()
  {
    m_curr_lqh = this;
    c_acc->m_curr_acc = c_acc;
    c_tup->m_curr_tup = c_tup;
  }
  Dblqh *m_curr_lqh;
#define NUM_TRANSACTION_HASH_MUTEXES 4
  NdbMutex alloc_operation_mutex;
  NdbMutex transaction_hash_mutex[NUM_TRANSACTION_HASH_MUTEXES];
#if defined VM_TRACE || defined ERROR_INSERT
  Uint64 trans_hash_mutex_counter[NUM_TRANSACTION_HASH_MUTEXES];
#endif
  void lock_alloc_operation()
  {
    ndbassert(globalData.ndbMtQueryWorkers > 0);
    NdbMutex_Lock(&alloc_operation_mutex);
  }
  void unlock_alloc_operation()
  {
    ndbassert(globalData.ndbMtQueryWorkers > 0);
    NdbMutex_Unlock(&alloc_operation_mutex);
  }
  void lock_take_over_hash()
  {
    ndbassert(globalData.ndbMtQueryWorkers > 0);
    NdbMutex_Lock(&c_scanTakeOverMutex);
  }
  void unlock_take_over_hash()
  {
    ndbassert(globalData.ndbMtQueryWorkers > 0);
    NdbMutex_Unlock(&c_scanTakeOverMutex);
  }
  Uint32 m_first_qt_thr_no;
  Uint32 m_num_qt_our_rr_group;
  Uint32 m_qt_thr_no_our_rr_group[MAX_QUERY_INSTANCES_PER_RR_GROUP];
  void set_up_qt_our_rr_group();
  bool check_abort_signal_executed(Uint32, Uint32);
  void get_tc_ref(Uint32 tcPtrI,
                  Uint32 & tcOprec,
                  Uint32 & tcRef);
  /* Guarded variant of get_tc_ref: returns false (without crashing) if the
   * op index does not resolve to a valid TcConnectionrec, e.g. when the lock
   * holder is a scan op rather than a key op.  Used by deadlock discovery
   * (RONDB-1062) where the lock owner may be any kind of operation. */
  bool try_get_tc_ref(Uint32 tcPtrI,
                      Uint32 & tcOprec,
                      Uint32 & tcRef);
  /* Resolve a locking scan to its coordinating TC: given an LQH ScanRecord
   * index (as stored in DBACC ScanRec::scanUserptr), follow scanTcrec to the
   * scan's TcConnectionrec and return its TC ref + oprec (the oprec is the
   * TC ScanFragRec id).  Returns false (no crash) if the index is not a valid
   * ScanRecord of this LQH instance (e.g. a query-thread instance) or the
   * scan has no TC.  Used for scan<->scan deadlock detection (RONDB-1062). */
  bool try_get_scan_tc_ref(Uint32 scanPtrI,
                           Uint32 & tcOprec,
                           Uint32 & tcRef);

  bool is_ok_to_send_next_record(const TcConnectionrec *tcConPtrP);

  void update_memory_usage(Uint32 tabI,
                           Int32 num_8k_pages,
                           Uint32 line,
                           Uint32 pageId);
  void update_disk_space_usage(Uint32 tabI,
                               Int32 num_32k_pages,
                               Uint32 line,
                               Uint32 pageId);
  void update_rate_usage(Uint32 tableId, Uint64 userId, Uint32 added_rate);
  void send_database_quota_rep(DatabaseRecordPtr dbPtr, NDB_TICKS);
  void report_database_usage_after_restart();
  Uint32 get_delay(Uint32 tableId);
  void change_report_limits(DatabaseRecord *dbPtrP,
                            Uint32 rate_per_sec,
                            Uint32 in_memory_size_mbyte,
                            Uint32 disk_space_size_gbyte);

#ifdef DEBUG_USAGE_COUNT
  void insert_usage_count(Tablerec *tabPtrP,
                          TcConnectionrecPtr tcPtr)
  {
    jam();
    jamLine((Uint16)tcPtr.i);
    NdbMutex_Lock(&tabPtrP->m_usage_count);
    tcPtr.p->m_next_usage = tabPtrP->m_first_usage;
    tcPtr.p->m_next_block = tabPtrP->m_first_usage_block;
    tcPtr.p->m_prev_usage = RNIL;
    tcPtr.p->m_prev_block = nullptr;
    TcConnectionrecPtr firstTcPtr;
    firstTcPtr.i = tabPtrP->m_first_usage;
    if (firstTcPtr.i != RNIL)
    {
      jam();
      jamLine((Uint16)firstTcPtr.i);
      ndbrequire(tabPtrP->m_first_usage_block->tcConnect_pool.getValidPtr(firstTcPtr));
      firstTcPtr.p->m_prev_usage = tcPtr.i;
      firstTcPtr.p->m_prev_block = this;
    }
    tabPtrP->m_first_usage = tcPtr.i;
    tabPtrP->m_first_usage_block = this;
    NdbMutex_Unlock(&tabPtrP->m_usage_count);
  }
  void remove_usage_count(Tablerec *tabPtrP,
                          TcConnectionrecPtr tcPtr)
  {
    jam();
    jamLine((Uint16)tcPtr.i);
    NdbMutex_Lock(&tabPtrP->m_usage_count);
    if (tcPtr.i == tabPtrP->m_first_usage &&
        this == tabPtrP->m_first_usage_block)
    {
      jam();
      tabPtrP->m_first_usage = tcPtr.p->m_next_usage;
      tabPtrP->m_first_usage_block = tcPtr.p->m_next_block;
    }
    else
    {
      jam();
      TcConnectionrecPtr prevTcPtr;
      prevTcPtr.i = tcPtr.p->m_prev_usage;
      ndbrequire(prevTcPtr.i != RNIL);
      jamLine((Uint16)prevTcPtr.i);
      ndbrequire(tcPtr.p->m_prev_block->tcConnect_pool.getValidPtr(prevTcPtr));
      prevTcPtr.p->m_next_usage = tcPtr.p->m_next_usage;
      prevTcPtr.p->m_next_block = tcPtr.p->m_next_block;
    }
    if (tcPtr.p->m_next_usage != RNIL)
    {
      jam();
      TcConnectionrecPtr lastTcPtr;
      lastTcPtr.i = tcPtr.p->m_next_usage;
      jamLine((Uint16)lastTcPtr.i);
      ndbrequire(tcPtr.p->m_next_block->tcConnect_pool.getValidPtr(lastTcPtr));
      lastTcPtr.p->m_prev_usage = tcPtr.p->m_prev_usage;
      lastTcPtr.p->m_prev_block = tcPtr.p->m_prev_block;
    }
    tcPtr.p->m_prev_usage = RNIL;
    tcPtr.p->m_prev_usage = RNIL;
    tcPtr.p->m_next_block = nullptr;
    tcPtr.p->m_next_block = nullptr;
    NdbMutex_Unlock(&tabPtrP->m_usage_count);
  }
#endif
#if defined(USE_INIT_GLOBAL_VARIABLES)
  void checkInitGlobalVariables() override;
#endif
  Uint32 cattrInfoBuffer[ZATTR_BUFFER_SIZE + 16];
  Uint32 cevictBuffer[ZATTR_BUFFER_SIZE + 16];
  /* The words of the open requests of one redistributing state
   * (RedistBatch), split evenly between its remote destinations.  They
   * are allocated with the state (m_redist_batch_page, RONDB-1124); they
   * were an array of this block, shared by its states. */
  static constexpr Uint32 ZREDIST_BATCH_ARENA_WORDS = 16384;
};

inline bool Dblqh::check_expand_shrink_ongoing(Uint32 tableId, Uint32 fragId) {
  ndbrequire(tableId < ctabrecFileSize);
  tabptr.i = tableId;
  ptrAss(tabptr, tablerec);
  ndbrequire(getFragmentrec(fragId));
  return c_acc->check_expand_shrink_ongoing(fragptr.p->accFragptr);
}

inline void Dblqh::checkPoolShrinkNeed(const Uint32 pool_index,
                                       const TransientFastSlotPool &pool) {
#if defined(VM_TRACE) || defined(ERROR_INSERT)
  ndbrequire(pool_index < c_transient_pool_count);
  ndbrequire(c_transient_pools[pool_index] == &pool);
#endif
  if (pool.may_shrink()) {
    sendPoolShrink(pool_index);
  }
}

inline bool Dblqh::is_full_local_lcp_running() {
  return c_full_local_lcp_started;
}

inline bool Dblqh::is_restore_phase_done() {
  return (csrExecUndoLogState != EULS_IDLE);
}

inline void Dblqh::i_get_acc_ptr(ScanRecord *scanP, Uint32 *&acc_ptr,
                                 Uint32 index) {
  /* Return ptr to place where acc ptr for operation with given
   * index is stored.
   * If index == 0, it's stored in the ScanRecord, otherwise it's
   * stored in a segment linked from the ScanRecord.
   */
  if (index == 0) {
    acc_ptr = (Uint32 *)&scanP->scan_acc_op_ptr[0];
  } else {
    Uint32 segmentIVal, segment, segmentOffset;
    SegmentedSectionPtr segPtr;

    segment =
        (index + SectionSegment::DataLength - 1) / SectionSegment::DataLength;
    segmentOffset = (index - 1) % SectionSegment::DataLength;
    jamDebug();
    ndbassert(segment < ScanRecord::MaxScanAccSegments);

    segmentIVal = scanP->scan_acc_op_ptr[segment];
    getSection(segPtr, segmentIVal);

    acc_ptr = &segPtr.p->theData[segmentOffset];
  }
}

inline
bool
Dblqh::is_same_trans(Uint32 opId, Uint32 trid1, Uint32 trid2)
{
  /* Cannot use jam here, called from other thread */
  TcConnectionrecPtr regTcPtr;  
  regTcPtr.i= opId;
  ndbrequire(tcConnect_pool.getValidPtr(regTcPtr));
  return ((regTcPtr.p->transid[0] == trid1) &&
          (regTcPtr.p->transid[1] == trid2));
}

inline void Dblqh::get_op_info(Uint32 opId, Uint32 *hash, Uint32 *gci_hi,
                               Uint32 *gci_lo, Uint32 *transId1,
                               Uint32 *transId2) {
  TcConnectionrecPtr regTcPtr;
  regTcPtr.i = opId;
  m_fragment_lock_status = FRAGMENT_UNLOCKED;
  ndbrequire(tcConnect_pool.getValidPtr(regTcPtr));
  *hash = regTcPtr.p->hashValue;
  *gci_hi = regTcPtr.p->gci_hi;
  *gci_lo = regTcPtr.p->gci_lo;
  *transId1 = regTcPtr.p->transid[0];
  *transId2 = regTcPtr.p->transid[1];

  FragrecordPtr regFragptr;
  regFragptr.i = regTcPtr.p->fragmentptr;
  ndbrequire(c_fragment_pool.getPtr(regFragptr));
  fragptr = regFragptr;
  m_tc_connect_ptr = regTcPtr;
}

inline void Dblqh::accminupdate(Signal *signal, Uint32 opId,
                                const Local_key *key) {
  TcConnectionrecPtr regTcPtr;
  regTcPtr.i = opId;
  ndbrequire(tcConnect_pool.getValidPtr(regTcPtr));
  c_acc->execACCMINUPDATE(signal, regTcPtr.p->accConnectrec,
                          regTcPtr.p->accConnectPtrP, key->m_page_no,
                          key->m_page_idx);

  if (ERROR_INSERTED(5714)) {
    FragrecordPtr regFragptr;
    regFragptr.i = regTcPtr.p->fragmentptr;
    ndbrequire(c_fragment_pool.getPtr(regFragptr));
    if (regFragptr.p->m_copy_started_state == Fragrecord::AC_NR_COPY) {
      char buf[MAX_LOG_MESSAGE_SIZE];
      g_eventLogger->info(" LK: %s",
                          printLocal_Key(buf, MAX_LOG_MESSAGE_SIZE, *key));
    }
  }

  if (ERROR_INSERTED(5712) || ERROR_INSERTED(5713)) {
    char buf[MAX_LOG_MESSAGE_SIZE];
    g_eventLogger->info(" LK: %s",
                        printLocal_Key(buf, MAX_LOG_MESSAGE_SIZE, *key));
  }
  regTcPtr.p->m_row_id = *key;
}

inline void Dblqh::accremoverow(Signal *signal, Uint32 opId,
                                const Local_key *key) {
  TcConnectionrecPtr regTcPtr;
  regTcPtr.i = opId;
  ndbrequire(tcConnect_pool.getValidPtr(regTcPtr));
  c_acc->removerow(regTcPtr.p->accConnectrec, key);
}

inline bool Dblqh::TRACE_OP_CHECK(const TcConnectionrec *regTcPtr) {
  if (ERROR_INSERTED(5714)) {
    FragrecordPtr regFragptr;
    regFragptr.i = regTcPtr->fragmentptr;
    ndbrequire(c_fragment_pool.getPtr(regFragptr));
    return regFragptr.p->m_copy_started_state == Fragrecord::AC_NR_COPY;
  }

  return (ERROR_INSERTED(5712) &&
          (regTcPtr->operation == ZINSERT || regTcPtr->operation == ZDELETE)) ||
         ERROR_INSERTED(5713);
}

inline bool Dblqh::is_scan_ok(ScanRecord *scanPtrP,
                              Fragrecord::FragStatus fragstatus) {
  if (likely(fragstatus == Fragrecord::FSACTIVE)) {
    return true;
  } else if (likely(fragstatus == Fragrecord::ACTIVE_CREATION &&
                    scanPtrP->lcpScan)) {
    return true;
  }
  return false;
}

inline bool Dblqh::is_lcp_idle(LcpRecord *lcpPtrP) {
  if (lcpPtrP->lcpPrepareState == LcpRecord::LCP_IDLE &&
      lcpPtrP->lcpRunState == LcpRecord::LCP_IDLE)
    return true;
  return false;
}

inline bool
Dblqh::has_key_info(Uint32 opPtrI)
{
  /* Cannot use jam here, called from other thread */
  TcConnectionrecPtr opPtr;
  opPtr.i = opPtrI;
  if (tcConnect_pool.getValidPtr(opPtr)) {
    return (opPtr.p->keyInfoIVal != RNIL);
  }
  return false;
}

inline bool Dblqh::is_read_key_frag_access(TcConnectionrec *regTcPtr) {
  if (regTcPtr->operation == ZREAD || regTcPtr->operation == ZREAD_EX) {
    return true;
  }
  return false;
}

inline bool Dblqh::is_read_key_delete_frag_access(TcConnectionrec *regTcPtr) {
  if (regTcPtr->operation == ZDELETE) {
    return true;
  }
  return false;
}

inline bool Dblqh::is_refresh_frag_access(TcConnectionrec *regTcPtr) {
  if (regTcPtr->operation == ZREFRESH) {
    return true;
  }
  return false;
}

inline bool Dblqh::is_write_key_frag_access(TcConnectionrec *regTcPtr) {
  /**
   * ZINSERT_TTL is a ZINSERT that DBACC found an expired row for. The lock is
   * acquired again with this operation after a real-time break that loads
   * the row's disk page (setup_key_pointers), and DBTUP then upgrades it to
   * write key access to change the ordered indexes.
   */
  if (regTcPtr->operation == ZWRITE || regTcPtr->operation == ZUNLOCK ||
      regTcPtr->operation == ZUPDATE || regTcPtr->operation == ZINSERT ||
      regTcPtr->operation == ZINSERT_TTL) {
    return true;
  }
  return false;
}

inline bool Dblqh::is_scan_condition_ready(Fragrecord *fragPtrP) {
  if (fragPtrP->m_cond_exclusive_waiters > 0 ||
      fragPtrP->m_cond_write_key_waiters > 0 || fragPtrP->m_exclusive_locked ||
      fragPtrP->m_write_key_locked) {
    return false;
  }
  return true;
}

inline bool Dblqh::is_read_key_condition_ready(Fragrecord *fragPtrP,
                                               bool check_exclusive_waiters) {
  if ((fragPtrP->m_cond_exclusive_waiters > 0 && check_exclusive_waiters) ||
      fragPtrP->m_exclusive_locked) {
    return false;
  }
  return true;
}

// Fast path for read-key lock acquisition. The contended slow path
// (spin + NdbCondition_Wait) is out-of-line in DblqhMain.cpp; see
// handle_acquire_read_key_frag_access_contended.
//
// Uncontended case (~99% of LQHKEYREQs): update stat counter, grab
// mutex if caller did not already hold it, check condition, bump
// m_concurrent_read_key_count, release mutex, return. No stack frame
// or callee-save register spill needed in the inlined version —
// those costs used to be paid on every signal.
inline void Dblqh::handle_acquire_read_key_frag_access(
    Fragrecord *fragPtrP, bool hold_lock, bool check_exclusive_waiters) {
  m_read_key_frag_access++;
  ndbrequire(!DictTabInfo::isOrderedIndex(fragPtrP->tableType));
  if (!hold_lock) {
    NdbMutex_Lock(&fragPtrP->frag_mutex);
    DEB_FRAGMENT_LOCK(fragPtrP);
  }
  if (likely(is_read_key_condition_ready(fragPtrP, check_exclusive_waiters))) {
    fragPtrP->m_concurrent_read_key_count++;
    DEB_FRAGMENT_LOCK(fragPtrP);
    NdbMutex_Unlock(&fragPtrP->frag_mutex);
    jamDebug();
    return;
  }
  // Slow path assumes the mutex is held and the condition is not yet
  // satisfied. It spins, condition-waits, and releases the mutex before
  // returning with m_concurrent_read_key_count bumped.
  handle_acquire_read_key_frag_access_contended(fragPtrP,
                                                check_exclusive_waiters);
}

// Fast path for TC-connect-record seize. Uncontended case — shared
// free-record pool is nonempty — is inlined at the two callers
// (execLQHKEYREQ's query-thread / low-free branch, and
// execSCAN_FRAGREQ). The slow pool-seize + ACC/TUP seize with
// error-unwind paths live out-of-line in seize_op_rec_slow.
inline bool Dblqh::seize_op_rec(TcConnectionrecPtr &tcConnectptr,
                                 bool use_lock,
                                 BlockReference tcRef,
                                 EmulatedJamBuffer *jamBuf) {
  /* Cannot use jam here, called from other thread */
  if (ERROR_INSERTED(5031)) {
    thrjam(jamBuf);
    return false;
  }
  if (use_lock) {
    lock_alloc_operation();
  }
  if (likely(ctcNumFreeShared > 0 && !ERROR_INSERTED(5099))) {
    thrjamDebug(jamBuf);
#ifdef CONNECT_DEBUG
    ctcNumUseShared++;
#endif
    seizeTcrec(tcConnectptr, tcRef, ctcNumFreeShared,
               cfirstfreeTcConrecShared);
    if (use_lock) {
      unlock_alloc_operation();
    }
    return true;
  }
  return seize_op_rec_slow(tcConnectptr, use_lock, tcRef, jamBuf);
}

inline bool Dblqh::is_write_key_condition_ready(Fragrecord *fragPtrP) {
  /**
   * Write Key locks are only acquired by LDM threads. Thus we only
   * need to check against query thread being active here. No need
   * to check m_cond_exclusive_waiters or m_cond_write_key_waiters.
   */
  if (fragPtrP->m_concurrent_scan_count > 0) {
    return false;
  }
  return true;
}

inline bool Dblqh::is_exclusive_condition_ready(Fragrecord *fragPtrP) {
  /**
   * Write Key locks are only acquired by LDM threads. Thus we only
   * need to check against query thread being active here. No need
   * to check m_cond_exclusive_waiters or m_cond_write_key_waiters.
   */
  if (fragPtrP->m_concurrent_scan_count > 0 ||
      fragPtrP->m_concurrent_read_key_count > 0) {
    return false;
  }
  return true;
}

inline void
Dblqh::upgrade_to_write_key_frag_access()
{
  jamDebug();
  ndbassert(globalData.ndbMtQueryWorkers > 0);
  handle_upgrade_to_write_key_frag_access(fragptr.p);
}

inline void
Dblqh::upgrade_to_exclusive_frag_access_no_return()
{
  jamDebug();
  ndbassert(globalData.ndbMtQueryWorkers > 0);
  handle_upgrade_to_exclusive_frag_access(fragptr.p);
  m_old_fragment_lock_status = FRAGMENT_UNLOCKED;
}

inline void
Dblqh::upgrade_to_exclusive_frag_access()
{
  jamDebug();
  ndbassert(globalData.ndbMtQueryWorkers > 0);
  handle_upgrade_to_exclusive_frag_access(fragptr.p);
}

inline void
Dblqh::upgrade_to_exclusive_frag_access(Fragrecord *fragPtrP)
{
  jamDebug();
  ndbassert(globalData.ndbMtQueryWorkers > 0);
  handle_upgrade_to_exclusive_frag_access(fragPtrP);
}

inline void
Dblqh::downgrade_from_exclusive_frag_access()
{
  jamDebug();
  ndbassert(globalData.ndbMtQueryWorkers > 0);
  handle_downgrade_from_exclusive_frag_access(fragptr.p);
}

inline void
Dblqh::downgrade_from_exclusive_frag_access(Fragrecord *fragPtrP)
{
  jamDebug();
  ndbassert(globalData.ndbMtQueryWorkers > 0);
  handle_downgrade_from_exclusive_frag_access(fragPtrP);
}

inline void
Dblqh::acquire_frag_commit_access_write_key()
{
  jamDebug();
  ndbassert(globalData.ndbMtQueryWorkers > 0);
  {
    Fragrecord *fragPtrP = fragptr.p;
    if (m_fragment_lock_status == FRAGMENT_UNLOCKED) {
      jamDebug();
      NdbMutex_Lock(&fragPtrP->frag_mutex);
      DEB_FRAGMENT_LOCK(fragPtrP);
      /**
       * In Commit access we set m_cond_exclusive_waiters and
       * m_spin_exclusive_waiters to 1 to ensure that we don't start any
       * new read key operations and to ensure that no one is attempting
       * to wake us up since the awakeness was handled by the write key
       * variables. We need to do this under mutex protection such that
       * no reader is allowed to get in between. In addition we will
       * reset m_write_key_locked which is also set in commit access.
       *
       * Stop new scanners and read key operations from starting, but allow
       * read key operations to continue in parallel with this phase of
       * the commit processing.
       */
      fragPtrP->m_cond_exclusive_waiters = 1;
      fragPtrP->m_spin_exclusive_waiters = 1;
      handle_acquire_write_key_frag_access(fragPtrP, true);
    } else {
      ndbrequire(m_fragment_lock_status == FRAGMENT_LOCKED_IN_WRITE_KEY_MODE);
    }
  }
}

inline void
Dblqh::acquire_frag_commit_access_exclusive()
{
  jamDebug();
  ndbassert(globalData.ndbMtQueryWorkers > 0);
  {
    jamDebug();
    Fragrecord *fragPtrP = fragptr.p;
    ndbrequire(m_fragment_lock_status == FRAGMENT_LOCKED_IN_WRITE_KEY_MODE ||
               m_fragment_lock_status == FRAGMENT_UNLOCKED);
    NdbMutex_Lock(&fragPtrP->frag_mutex);
    DEB_FRAGMENT_LOCK(fragPtrP);
    fragPtrP->m_cond_exclusive_waiters = 0;
    fragPtrP->m_spin_exclusive_waiters = 0;
    fragPtrP->m_write_key_locked = false;
    handle_acquire_exclusive_frag_access(fragPtrP, true);
  }
}

inline void
Dblqh::acquire_frag_abort_access(Fragrecord *fragPtrP,
                                  TcConnectionrec *regTcPtr)
{
  jamDebug();
  ndbassert(globalData.ndbMtQueryWorkers > 0);
  handle_acquire_frag_abort_access(fragPtrP, regTcPtr);
}

inline void Dblqh::acquire_frag_prepare_key_access(Fragrecord *fragPtrP,
                                                   TcConnectionrec *regTcPtr)
{
  ndbassert(globalData.ndbMtQueryWorkers > 0);
  if (is_write_key_frag_access(regTcPtr)) {
    /**
     * Prepare for upgrade to write key fragment access, this will
     * happen when we come to the point where we need to update the
     * TUX index. Setting those variables ensures that no new scans
     * can start, but those already running can run to completion
     * and we don't wait for those until we upgrade the lock.
     */
    jamDebug();
    NdbMutex_Lock(&fragPtrP->frag_mutex);
    DEB_FRAGMENT_LOCK(fragPtrP);
    fragPtrP->m_cond_write_key_waiters = 1;
    fragPtrP->m_spin_write_key_waiters = 1;
    handle_acquire_read_key_frag_access(fragPtrP, true, false);
    m_fragment_lock_status = FRAGMENT_LOCKED_IN_RK_WK_MODE;
  } else if (is_refresh_frag_access(regTcPtr)) {
    /* Refresh requires exclusive access, prepare for this */
    jamDebug();
    NdbMutex_Lock(&fragPtrP->frag_mutex);
    DEB_FRAGMENT_LOCK(fragPtrP);
    fragPtrP->m_cond_exclusive_waiters = 1;
    fragPtrP->m_spin_exclusive_waiters = 1;
    handle_acquire_read_key_frag_access(fragPtrP, true, false);
    m_fragment_lock_status = FRAGMENT_LOCKED_IN_RK_REFRESH_MODE;
  } else {
    jamDebug();
    handle_acquire_read_key_frag_access(fragPtrP, false, true);
    m_fragment_lock_status = FRAGMENT_LOCKED_IN_READ_KEY_MODE;
  }
}

inline void
Dblqh::acquire_frag_scan_access(Fragrecord *fragPtrP,
                                       TcConnectionrec *regTcPtr)
{
  ndbassert(globalData.ndbMtQueryWorkers > 0);
  {
    if (m_fragment_lock_status == FRAGMENT_UNLOCKED)
    {
      jamDebug();
      handle_acquire_scan_frag_access(fragPtrP);
      return;
    }
    jamDebug();
    ndbassert(m_fragment_lock_status == FRAGMENT_LOCKED_IN_SCAN_MODE);
  }
}

inline void
Dblqh::acquire_frag_scan_access_new(Fragrecord *fragPtrP,
                                    TcConnectionrec *regTcPtr)
{
  ndbassert(globalData.ndbMtQueryWorkers > 0);
  jamDebug();
  handle_acquire_scan_frag_access(fragPtrP);
}

inline void Dblqh::reset_old_fragment_lock_status() {
  m_old_fragment_lock_status = FRAGMENT_UNLOCKED;
}

inline Dblqh::FragmentLockStatusType
Dblqh::get_fragment_lock_status()
{
  return m_fragment_lock_status;
}

inline void
Dblqh::release_frag_access(Fragrecord *fragPtrP)
{
  if (qt_likely(m_fragment_lock_status != FRAGMENT_UNLOCKED))
  {
    jamDebug();
    handle_release_frag_access(fragPtrP);
  }
  else
  {
    jamDebug();
  }
}

inline
Dblqh::TcConnectionrec*
Dblqh::getOperationPtrP(Uint32 opPtrI)
{
  /* Cannot use jam here, called from other thread */
  TcConnectionrecPtr opPtr;
  opPtr.i = opPtrI;
  ndbrequire(tcConnect_pool.getValidPtr(opPtr));
  return opPtr.p;
}

inline void Dblqh::lock_index_fragment() {
  /* m_concurrent_scan_count should only be used on primary table */
  ndbassert(fragptr.p->m_concurrent_scan_count == 0);
  ndbassert(fragptr.p->m_concurrent_read_key_count == 0);
  ndbassert(fragptr.i != RNIL);
  NdbMutex_Lock(&fragptr.p->frag_mutex);
}

inline void Dblqh::unlock_index_fragment() {
  NdbMutex_Unlock(&fragptr.p->frag_mutex);
}

inline void Dblqh::lock_log_part(LogPartRecord *logPartPtrP) {
  if (qt_likely(m_use_mutex_for_log_parts)) {
    jamDebug();
    NdbMutex_Lock(&logPartPtrP->m_log_part_mutex);
  }
}

inline void Dblqh::unlock_log_part(LogPartRecord *logPartPtrP) {
  if (qt_likely(m_use_mutex_for_log_parts)) {
    jamDebug();
    NdbMutex_Unlock(&logPartPtrP->m_log_part_mutex);
  }
}

inline void Dblqh::get_tc_ref(Uint32 tcPtrI,
                              Uint32 & tcOprec,
                              Uint32 & tcRef)
{
  TcConnectionrecPtr tcConnectptr;
  tcConnectptr.i = tcPtrI;
  ndbrequire(tcConnect_pool.getValidPtr(tcConnectptr));
  tcOprec = tcConnectptr.p->tcOprec;
  tcRef = tcConnectptr.p->tcBlockref;
}

inline bool Dblqh::try_get_tc_ref(Uint32 tcPtrI,
                                  Uint32 & tcOprec,
                                  Uint32 & tcRef)
{
  TcConnectionrecPtr tcConnectptr;
  tcConnectptr.i = tcPtrI;
  if (!tcConnect_pool.getValidPtr(tcConnectptr))
  {
    return false;
  }
  tcOprec = tcConnectptr.p->tcOprec;
  tcRef = tcConnectptr.p->tcBlockref;
  return true;
}

inline bool Dblqh::try_get_scan_tc_ref(Uint32 scanPtrI,
                                       Uint32 & tcOprec,
                                       Uint32 & tcRef)
{
  ScanRecordPtr sp;
  sp.i = scanPtrI;
  if (!c_scanRecordPool.getValidPtr(sp))
  {
    return false;
  }
  if (sp.p->scanTcrec == RNIL)
  {
    return false;
  }
  TcConnectionrecPtr tcConnectptr;
  tcConnectptr.i = sp.p->scanTcrec;
  if (!tcConnect_pool.getValidPtr(tcConnectptr))
  {
    return false;
  }
  /* For a scan the coordinating TC is the SCAN_FRAGCONF destination
   * (clientBlockref), and the TC-side handle is clientConnectrec (the TC
   * ScanFragRec id).  A scan does NOT set tcBlockref/tcOprec the way a key op
   * does, so using those (as try_get_tc_ref would) routes to an unknown node. */
  tcOprec = tcConnectptr.p->clientConnectrec;
  tcRef = tcConnectptr.p->clientBlockref;
  return true;
}

inline bool Dblqh::have_frag_scan_access() const {
  if (qt_likely(globalData.ndbMtQueryWorkers > 0))
    return (m_fragment_lock_status == FRAGMENT_LOCKED_IN_SCAN_MODE);

  return true;
}

inline void
Dblqh::lock_log_part(LogPartRecord *logPartPtrP,
                     EmulatedJamBuffer *jamBuf)
{
  if (qt_likely(m_use_mutex_for_log_parts))
  {
    thrjamDebug(jamBuf);
    NdbMutex_Lock(&logPartPtrP->m_log_part_mutex);
  }
}

inline void Dblqh::unlock_log_part(LogPartRecord *logPartPtrP,
                                   EmulatedJamBuffer *jamBuf)
{
  if (qt_likely(m_use_mutex_for_log_parts))
  {
    thrjamDebug(jamBuf);
    NdbMutex_Unlock(&logPartPtrP->m_log_part_mutex);
  }
}

inline bool
Dblqh::is_ok_to_send_next_record(const TcConnectionrec *tcConPtrP)
{
  if (tcConPtrP->copyCountWords < cmaxWordsAtNodeRec)
  {
    return true;
  }
  return false;
}

inline bool
Dblqh::is_local_lcp() const {
  return (c_localLcpId > 0);
}

inline bool
Dblqh::is_any_node_waiting_for_lcp() {
  return c_any_node_waiting_for_lcp;
}
#undef JAM_FILE_ID
#endif
