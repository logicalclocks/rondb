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

#ifndef DBTC_H
#define DBTC_H

#include <ndb_limits.h>
#include <portlib/NdbTick.h>
#include <trigger_definitions.h>
#include <AttributeList.hpp>
#include <Bitmask.hpp>
#include <DLHashTable.hpp>
#include <DataBuffer.hpp>
#include <IntrusiveList.hpp>
#include <KeyTable.hpp>
#include <RWPool.hpp>
#include <SignalCounter.hpp>
#include <SimulatedBlock.hpp>
#include <pc.hpp>
#include <RWPool64.hpp>
#include <Intrusive64List.hpp>
#include <DL64HashTable.hpp>
#include <signaldata/AttrInfo.hpp>
#include <signaldata/DihScanTab.hpp>
#include <signaldata/EventReport.hpp>
#include <signaldata/AlterDb.hpp>
#include <signaldata/CreateDatabase.hpp>
#include <signaldata/CreateDb.hpp>
#include <signaldata/CreateTable.hpp>
#include <signaldata/DropDb.hpp>
#include <signaldata/DropTable.hpp>
#include <signaldata/LqhKey.hpp>
#include <signaldata/LqhTransConf.hpp>
#include <signaldata/TcIndx.hpp>
#include <signaldata/TransIdAI.hpp>
#include <signaldata/TcContinueB.hpp>
#include <signaldata/TrigAttrInfo.hpp>
#include "CountingPool.hpp"
#include "TransientPool.hpp"
#include "TransientSlotPool.hpp"
#include "kernel/DbtcState.hpp"
#include "util/require.h"

#define JAM_FILE_ID 350

#define TIME_TRACK_HISTOGRAM_RANGES 32
#define TIME_TRACK_LOG_HISTOGRAM_RANGES 5
#define TIME_TRACK_INITIAL_RANGE_VALUE 50

#ifdef DBTC_C
/*
 * 2.2 LOCAL SYMBOLS
 * -----------------
 */

/**
 * Max number of outstanding Aborts, Commits, Completes.
 * This ensures that we don't overload the send buffers and
 * job buffers during abort/commit of a large transaction.
 *
 * In debug mode we always use very low setting to stress the
 * code that uses real-time breaks.
 *
 * In ERROR_INSERT mode (autotest) we can select either
 * production settings or debug settings dependent on what we
 * want to test.
 */
#if defined(ERROR_INSERT)

#define ZMAX_OUTSTANDING_ABORT_OPS 1024
#define ZMAX_OUTSTANDING_ABORT_OPS_RESTART 512
#define ZMAX_OUTSTANDING_COMMIT_OPS 512
#define ZMAX_OUTSTANDING_COMMIT_OPS_RESTART 256
#define ZMAX_RELEASE_PER_RT_BREAK 256
#define ZMAX_TAKEOVER_RELEASE_PER_RT_BREAK 512
#define ZMAX_OP_PER_RT_BREAK 3
#define ZMAX_SETUP_PER_RT_BREAK 3
#define ZMAX_COMMIT_PER_RT_BREAK 3
#define ZMAX_ABORT_PER_RT_BREAK 3
#define ZMAX_TIMEOUT_COUNTER 5000

#elif defined(VM_TRACE)

#define ZMAX_OUTSTANDING_ABORT_OPS 2
#define ZMAX_OUTSTANDING_ABORT_OPS_RESTART 1
#define ZMAX_OUTSTANDING_COMMIT_OPS 2
#define ZMAX_OUTSTANDING_COMMIT_OPS_RESTART 1
#define ZMAX_TAKEOVER_RELEASE_PER_RT_BREAK 1
#define ZMAX_RELEASE_PER_RT_BREAK 1
#define ZMAX_OP_PER_RT_BREAK 3
#define ZMAX_SETUP_PER_RT_BREAK 3
#define ZMAX_COMMIT_PER_RT_BREAK 3
#define ZMAX_ABORT_PER_RT_BREAK 3
#define ZMAX_TIMEOUT_COUNTER 100

#else

#define ZMAX_OUTSTANDING_ABORT_OPS 4096
#define ZMAX_OUTSTANDING_ABORT_OPS_RESTART 1024
#define ZMAX_OUTSTANDING_COMMIT_OPS 4096
#define ZMAX_OUTSTANDING_COMMIT_OPS_RESTART 4096
#define ZMAX_TAKEOVER_RELEASE_PER_RT_BREAK 2048
#define ZMAX_RELEASE_PER_RT_BREAK 512
#define ZMAX_OP_PER_RT_BREAK 3
#define ZMAX_SETUP_PER_RT_BREAK 3
#define ZMAX_COMMIT_PER_RT_BREAK 3
#define ZMAX_ABORT_PER_RT_BREAK 3
#define ZMAX_TIMEOUT_COUNTER 5000
#endif

#define Z8NIL 255
#define ZCLOSED 2
#define ZCOMMITING 0			 /* VALUE FOR TRANSTATUS        */
#define ZABORT_SETUP 1
#define ZCOMMIT_SETUP 2
#define ZCOMPLETE_SETUP 3
#define ZCONTINUE_ABORT_080 4
#define ZGCP_FILESIZE 10
#define ZINTSPH1 1
#define ZINTSPH2 2
#define ZINTSPH3 3
#define ZINTSPH6 6
#define ZLASTPHASE 255
#define ZNODEBUF_FILESIZE 2000
#define ZNR_OF_SEIZE 10
#define ZSCANREC_FILE_SIZE 100
#define ZSCAN_OPREC_FILE_SIZE 400
#define ZSPH1 1
#define ZTABREC_FILESIZE 16
#define ZTAKE_OVER_ACTIVE 1
#define ZTAKE_OVER_IDLE 0
#define ZTC_CONNECT_FILESIZE 200
#define ZTCOPCONF_SIZE 6

// ----------------------------------------
// Error Codes for Scan
// ----------------------------------------
#define ZNO_CONCURRENCY_ERROR 242
#define ZTOO_HIGH_CONCURRENCY_ERROR 244
#define ZNO_SCANREC_ERROR 245
#define ZNO_FRAGMENT_ERROR 246
#define ZSCAN_AI_LEN_ERROR 269
#define ZSCAN_LQH_ERROR 270
#define ZSCAN_FRAG_LQH_ERROR 274

#define ZSCANTIME_OUT_ERROR 296
#define ZSCANTIME_OUT_ERROR2 297

#define ZSCAN_PAR_RECEIVER_ID_ERROR 2201
#define ZSCAN_CONTINOUS_SCAN_LOCK_ERROR 2202
/* Not 2203, that is TcKeyRef::ReadRateOverflowError */
#define ZSCAN_PRUNE_PARTITION_HASH_ERROR 2204
/* A request named another rate limit user than its transaction's. */
#define ZRATE_LIMIT_USER_MISMATCH 2207

/**
 * A CTE JoinAgg main scan (CTEs + main aggregation program) received a
 * mid-fragment SCAN_FRAGCONF.  DBSPJ owns batch continuation for such
 * scans (handleJoinAggNextBatch); DBTC receiving one means broken row
 * accounting upstream.  Same error family as DBLQH's
 * ZCTE_AGG_FEED_SELF_REFERENCE (1269).
 */
#define ZCTE_AGG_BATCH_PROTOCOL_ERROR 1270

// ----------------------------------------
// Error Codes for transactions
// ----------------------------------------
#define ZSTATE_ERROR 202
#define ZLENGTH_ERROR 207  // Also Scan
#define ZERO_KEYLEN_ERROR 208
#define ZSIGNAL_ERROR 209
#define ZGET_ATTRBUF_ERROR 217  // Also Scan
#define ZGET_DATAREC_ERROR 218
#define ZMORE_AI_IN_TCKEYREQ_ERROR 220
#define ZTOO_MANY_FIRED_TRIGGERS 221
#define ZCOMMITINPROGRESS 230
#define ZROLLBACKNOTALLOWED 232
#define ZNO_FREE_TC_CONNECTION 233  // Also Scan
#define ZHIT_TC_CONNECTION_LIMIT 234
#define ZABORTINPROGRESS 237
#define ZPREPAREINPROGRESS 238
#define ZMEMORY_QUOTA_OVERFLOW_ERROR 239
#define ZWRONG_SCHEMA_VERSION_ERROR 241 // Also Scan
#define ZTOO_MANY_OPERATIONS_IN_TRANSACTION_ERROR 247
#define ZTOO_MANY_CONCURRENT_TRANSACTIONS_ERRROR 248
#define ZDISK_QUOTA_OVERFLOW_ERROR 239
#define ZNO_FRAG_LOCATION_RECORD_ERROR 251
#define ZTRANS_STATUS_ERROR 253
#define ZTIME_OUT_ERROR 266
#define ZSEIZE_API_COPY_ERROR 275
#define ZSCANINPROGRESS 276
#define ZABORT_ERROR 277
#define ZCOMMIT_TYPE_ERROR 278

#define ZNO_FREE_TC_MARKER 279
#define ZNO_FREE_TC_MARKER_DATABUFFER 273
#define ZNODE_SHUTDOWN_IN_PROGRESS 280
#define ZCLUSTER_SHUTDOWN_IN_PROGRESS 281
#define ZWRONG_STATE 282
#define ZINCONSISTENT_TRIGGER_STATE 293
#define ZCLUSTER_IN_SINGLEUSER_MODE 299

#define ZDROP_TABLE_IN_PROGRESS 283
#define ZNO_SUCH_TABLE 284
#define ZUNKNOWN_TABLE_ERROR 285
#define ZNODEFAIL_BEFORE_COMMIT 286
#define ZINDEX_CORRUPT_ERROR 287
#define ZSCAN_FRAGREC_ERROR 291
#define ZMISSING_TRIGGER_DATA 240
#define ZINCONSISTENT_INDEX_USE 4349

// ----------------------------------------
// Seize error
// ----------------------------------------
#define ZNO_FREE_API_CONNECTION 219
#define ZSYSTEM_NOT_STARTED_ERROR 203

// ----------------------------------------
// Release errors
// ----------------------------------------
#define ZINVALID_CONNECTION 229

#define ZNOT_FOUND 626
#define ZALREADYEXIST 630
#define ZNOTUNIQUE 893
#define ZFK_NO_PARENT_ROW_EXISTS 255
#define ZFK_CHILD_ROW_EXISTS 256

#define ZINVALID_KEY 290
#define ZUNLOCKED_IVAL_TOO_HIGH 294
#define ZBAD_DIST_KEY 298
#define ZTRANS_TOO_BIG 261
#define ZLQH_NO_SUCH_FRAGMENT_ID 1235
#define ZLQHKEY_PROTOCOL_ERROR 1237
#define ZDIRTY_OPERATION_ERROR 2200
#define ZDIRTY_WRITES_DISABLED 2208
#endif

class Dbdih;

class Dbtc : public SimulatedBlock {
 public:
  /**
   * In case of mt-TC...only one instance will perform actual take-over
   *   let this be TAKE_OVER_INSTANCE
   */
  static constexpr Uint32 TAKE_OVER_INSTANCE = 1;

  /*
   * TransactionState is exposed in Ndbinfo::TRANSACTIONS_TABLEID, values must
   * match.  New values added to ConnectionState must also be added in
   * dbtc_apiconnect_state and g_dbtc_apiconnect_state_desc.
   */
  enum ConnectionState {
    CS_CONNECTED = dbtc_apiconnect_state::CS_CONNECTED,                    // 0
    CS_DISCONNECTED = dbtc_apiconnect_state::CS_DISCONNECTED,              // 1
    CS_STARTED = dbtc_apiconnect_state::CS_STARTED,                        // 2
    CS_RECEIVING = dbtc_apiconnect_state::CS_RECEIVING,                    // 3
    CS_RESTART = dbtc_apiconnect_state::CS_RESTART,                        // 7
    CS_ABORTING = dbtc_apiconnect_state::CS_ABORTING,                      // 8
    CS_COMPLETING = dbtc_apiconnect_state::CS_COMPLETING,                  // 9
    CS_COMPLETE_SENT = dbtc_apiconnect_state::CS_COMPLETE_SENT,            // 10
    CS_PREPARE_TO_COMMIT = dbtc_apiconnect_state::CS_PREPARE_TO_COMMIT,    // 11
    CS_COMMIT_SENT = dbtc_apiconnect_state::CS_COMMIT_SENT,                // 12
    CS_START_COMMITTING = dbtc_apiconnect_state::CS_START_COMMITTING,      // 13
    CS_COMMITTING = dbtc_apiconnect_state::CS_COMMITTING,                  // 14
    CS_REC_COMMITTING = dbtc_apiconnect_state::CS_REC_COMMITTING,          // 15
    CS_WAIT_ABORT_CONF = dbtc_apiconnect_state::CS_WAIT_ABORT_CONF,        // 16
    CS_WAIT_COMPLETE_CONF = dbtc_apiconnect_state::CS_WAIT_COMPLETE_CONF,  // 17
    CS_WAIT_COMMIT_CONF = dbtc_apiconnect_state::CS_WAIT_COMMIT_CONF,      // 18
    CS_FAIL_ABORTING = dbtc_apiconnect_state::CS_FAIL_ABORTING,            // 19
    CS_FAIL_ABORTED = dbtc_apiconnect_state::CS_FAIL_ABORTED,              // 20
    CS_FAIL_PREPARED = dbtc_apiconnect_state::CS_FAIL_PREPARED,            // 21
    CS_FAIL_COMMITTING = dbtc_apiconnect_state::CS_FAIL_COMMITTING,        // 22
    CS_FAIL_COMMITTED = dbtc_apiconnect_state::CS_FAIL_COMMITTED,          // 23

    CS_FAIL_COMPLETED = dbtc_apiconnect_state::CS_FAIL_COMPLETED,  // 24
    CS_START_SCAN = dbtc_apiconnect_state::CS_START_SCAN,          // 25

    /**
     * Sending FIRE_TRIG_REQ
     */
    CS_SEND_FIRE_TRIG_REQ = dbtc_apiconnect_state::CS_SEND_FIRE_TRIG_REQ,  // 26

    /**
     * Waiting for FIRE_TRIG_CONF/REF (or operations generated by this)
     */
    CS_WAIT_FIRE_TRIG_REQ = dbtc_apiconnect_state::CS_WAIT_FIRE_TRIG_REQ, // 27
    CS_RELEASE = dbtc_apiconnect_state::CS_RELEASE // 28
  };

  enum OperationState {
    OS_CONNECTED = 1,
    OS_OPERATING = 2,
    OS_PREPARED = 3,
    OS_COMMITTING = 4,
    OS_COMMITTED = 5,
    OS_COMPLETING = 6,
    OS_COMPLETED = 7,

    OS_ABORTING = 9,
    OS_ABORT_SENT = 10,
    OS_TAKE_OVER = 11,
    /**
     * Fully received, waits in DBTC to be sent: an earlier operation of
     * the same row in the same transaction whose order with it matters
     * is in flight along another path, or the transaction has its limit
     * of operations in flight.
     * See Dbtc::mustWaitToSend().
     */
    OS_WAIT_DIH = 12,
    OS_WAIT_KEYINFO = 13,
    OS_WAIT_ATTR = 14,
    OS_WAIT_COMMIT_CONF = 15,
    OS_WAIT_ABORT_CONF = 16,
    OS_WAIT_COMPLETE_CONF = 17,

    OS_FIRE_TRIG_REQ = 19,

    OS_MAX_STATE_VAL = 19
  };

  enum AbortState { AS_IDLE = 0, AS_ACTIVE = 1 };

  enum HostState { HS_ALIVE = 0, HS_DEAD = 1 };

  enum LqhTransState {
    LTS_IDLE = 0,
    LTS_ACTIVE = 1,
    LTS_WAIT = 2
  };

  enum FailState { FS_IDLE = 0, FS_LISTENING = 1, FS_COMPLETING = 2 };

  enum SystemStartState { SSS_TRUE = 0, SSS_FALSE = 1 };

  enum TimeOutCheckState { TOCS_TRUE = 0, TOCS_FALSE = 1 };

  enum ReturnSignal {
    RS_NO_RETURN = 0,
    RS_TCKEYCONF = 1,
    RS_TC_COMMITCONF = 3,
    RS_TCROLLBACKCONF = 4,
    RS_TCROLLBACKREP = 5
  };

  enum IndexOperationState {
    IOS_NOOP = 0,
    IOS_INDEX_ACCESS = 1,
    IOS_INDEX_ACCESS_WAIT_FOR_TCKEYCONF = 2,
    IOS_INDEX_ACCESS_WAIT_FOR_TRANSID_AI = 3
  };

  enum IndexState {
    IS_BUILDING = 0,  // build in progress, start state at create
    IS_ONLINE = 1,    // ready to use
    IS_OFFLINE = 2    // not in use
  };

  /* Sub states of IndexOperation while waiting for TransId_AI
   * from index table lookup
   */
  enum IndexTransIdAIState {
    ITAS_WAIT_HEADER = 0,   // Initial state
    ITAS_WAIT_FRAGID = 1,   // Waiting for fragment id word
    ITAS_WAIT_KEY = 2,      // Waiting for (more) key information
    ITAS_ALL_RECEIVED = 3,  // All TransIdAI info received
    ITAS_WAIT_KEY_FAIL = 4  // Failed collecting key
  };

  class Dbdih *c_dih;
  /**--------------------------------------------------------------------------
   * LOCAL SYMBOLS PER 'SYMBOL-VALUED' VARIABLE
   *
   *
   *            NSYMB ZTC_CONNECT_FILESIZE  = 200
   *            NSYMB ZHOST_FILESIZE        = 16
   *            NSYMB ZDATABUF_FILESIZE     = 4000
   *            NSYMB ZATTRBUF_FILESIZE     = 4000
   *            NSYMB ZGCP_FILESIZE         = 10
   *
   *
   *  ABORTED CODES
   *  TPHASE    NSYMB ZSPH1 = 1
   *            NSYMB ZLASTPHASE = 255
   *
   *
   * LQH_TRANS
   *       NSYMB ZTRANS_ABORTED = 1
   *       NSYMB ZTRANS_PREPARED = 2
   *       NSYMB ZTRANS_COMMITTED = 3
   *       NSYMB ZCOMPLETED_LQH_TRANS = 4
   *       NSYMB ZTRANS_COMPLETED = 5
   *
   *
   * TAKE OVER
   *       NSYMB ZTAKE_OVER_IDLE = 0
   *       NSYMB ZTAKE_OVER_ACTIVE = 1
   *
   * ATTRBUF (ATTRBUF_RECORD)
   *          NSYMB ZINBUF_DATA_LEN = 24
   *          NSYMB ZINBUF_NEXTFREE = 25    (NOT USED )
   *          NSYMB ZINBUF_PREV = 26
   *          NSYMB ZINBUF_NEXT = 27
   -------------------------------------------------------------------------*/
  /*
    2.3 RECORDS AND FILESIZES
    -------------------------
  */
  typedef DataBufferSegment<11, RT_DBTC_ATTRIBUTE_BUFFER>
      AttributeBufferSegment;
  typedef TransientPool<AttributeBufferSegment> AttributeBuffer_pool;
  static constexpr Uint32 DBTC_ATTRIBUTE_BUFFER_TRANSIENT_POOL_INDEX = 0;
  typedef DataBuffer<11, AttributeBuffer_pool, RT_DBTC_ATTRIBUTE_BUFFER>
      AttributeBuffer;
  typedef LocalDataBuffer<11, AttributeBuffer_pool, RT_DBTC_ATTRIBUTE_BUFFER>
      LocalAttributeBuffer;

  /* **************************************************************** */
  /* ---------------------------------------------------------------- */
  /* ------------------- TRIGGER AND INDEX DATA --------------------- */
  /* ---------------------------------------------------------------- */
  /* **************************************************************** */
  /* ********* DEFINED TRIGGER DATA ********* */
  /* THIS RECORD FORMS LISTS OF ACTIVE        */
  /* TRIGGERS FOR EACH TABLE.                 */
  /* THE RECORDS ARE MANAGED BY A TRIGGER     */
  /* POOL WHERE A TRIGGER RECORD IS SEIZED    */
  /* WHEN A TRIGGER IS ACTIVATED AND RELEASED */
  /* WHEN THE TRIGGER IS DEACTIVATED.         */
  /* **************************************** */
  struct TcDefinedTriggerData {
    static constexpr Uint32 TYPE_ID = RT_DBTC_DEFINED_TRIGGER;
    Uint32 m_magic;

    TcDefinedTriggerData() :
      m_magic(Magic::make(TYPE_ID))
    {}

    /**
     * Trigger id, used to identify the trigger
     */
    UintR triggerId;

    Uint32 refCount;

    /**
     * Trigger type, defines what the trigger is used for
     */
    TriggerType::Value triggerType;

    /**
     * Trigger type, defines what the trigger is used for
     */
    TriggerEvent::Value triggerEvent;

    /**
     * Next ptr (used in pool/list)
     */
    union {
      Uint32 nextPool;
      Uint32 nextHash;
    };

    /**
     * Index id, only used by secondary_index triggers.  This is same as
     * index table id in DICT.
     **/
    union {
      Uint32 indexId;  // For unique index trigger
      Uint32 tableId;  // For reorg trigger
      Uint32 fkId;     // For FK trigger
    };

    /**
     * Prev pointer (used in hash)
     */
    Uint32 prevHash;

    Uint32 oldTriggerIds[2];  // For upgrade :(

    inline void print(NdbOut &s) const {
      s << "[DefinedTriggerData = " << triggerId << "]";
    }

    bool equal(const TcDefinedTriggerData &defined_trigger) const
    {
      return (triggerId == defined_trigger.triggerId);
    }
    Uint32 hashValue() const
    {
      return triggerId;
    }
  };
  static constexpr
    Uint32 DBTC_DEFINED_TRIGGER_RECORD_TRANSIENT_POOL_INDEX = 14;
  typedef Ptr<TcDefinedTriggerData> DefinedTriggerPtr;
  typedef TransientPool<TcDefinedTriggerData> TcDefinedTriggerData_pool;
  typedef DLHashTable<TcDefinedTriggerData_pool> TcDefinedTriggerData_hash;
  
  /**
   * Pool of trigger data record
   */
  TcDefinedTriggerData_pool c_theDefinedTriggerPool;
  RSS_AP_SNAPSHOT(c_theDefinedTriggerPool);

  /**
   * The hash table of triggers
   */  
  TcDefinedTriggerData_hash c_theDefinedTriggerHash;

  bool getDefinedTriggerData(DefinedTriggerPtr &defTriggerPtr,
                             Uint32 triggerId)
  {
    TcDefinedTriggerData triggerData;
    triggerData.triggerId = triggerId;
    if (c_theDefinedTriggerHash.find(defTriggerPtr, triggerData))
    {
      ndbassert(defTriggerPtr.p->triggerId == triggerId);
      return true;
    }
    return false;
  }

  alignas(64) AttributeBuffer_pool c_theAttributeBufferPool;
  RSS_AP_SNAPSHOT(c_theAttributeBufferPool);

  typedef DataBufferSegment<5, RT_DBTC_COMMIT_ACK_MARKER_BUFFER>
      CommitAckMarkerSegment;
  typedef TransientPool<CommitAckMarkerSegment> CommitAckMarkerBuffer_pool;
  static constexpr Uint32 DBTC_COMMIT_ACK_MARKER_BUFFER_TRANSIENT_POOL_INDEX =
      1;
  typedef DataBuffer<5, CommitAckMarkerBuffer_pool,
                     RT_DBTC_COMMIT_ACK_MARKER_BUFFER>
      CommitAckMarkerBuffer;
  typedef LocalDataBuffer<5, CommitAckMarkerBuffer_pool,
                          RT_DBTC_COMMIT_ACK_MARKER_BUFFER>
      LocalCommitAckMarkerBuffer;

  alignas(64) CommitAckMarkerBuffer_pool c_theCommitAckMarkerBufferPool;
  RSS_AP_SNAPSHOT(c_theCommitAckMarkerBufferPool);

  /* ********** FIRED TRIGGER DATA ********** */
  /* THIS RECORD FORMS LISTS OF FIRED         */
  /* TRIGGERS FOR A TRANSACTION.              */
  /* THE RECORDS ARE MANAGED BY A TRIGGER     */
  /* POOL WHERE A TRIGGER RECORD IS SEIZED    */
  /* WHEN A TRIGGER IS ACTIVATED AND RELEASED */
  /* WHEN THE TRIGGER IS DEACTIVATED.         */
  /* **************************************** */
  struct TcFiredTriggerData {
    static constexpr Uint32 TYPE_ID = RT_DBTC_FIRED_TRIGGER_DATA;

    TcFiredTriggerData() : m_magic(Magic::make(TYPE_ID)) {}

    Uint32 m_magic;

    /**
     * Trigger id, used to identify the trigger
     **/
    Uint32 triggerId;

    /**
     * The operation that fired the trigger
     */
    Uint32 fireingOperation;

    /**
     * The fragment id of the firing operation. This will be appended
     * to the Primary Key such that the record can be found even in the
     * case of user defined partitioning.
     */
    Uint32 fragId;

    /**
     * Used for scrapping in case of node failure
     */
    NodeId nodeId;

    /**
     * Trigger type, defines what the trigger is used for
     */
    TriggerType::Value triggerType;

    /**
     * Trigger type, defines what the trigger is used for
     */
    TriggerEvent::Value triggerEvent;

    /**
     * Trigger attribute info, primary key value(s)
     */
    AttributeBuffer::Head keyValues;

    /**
     * Trigger attribute info, attribute value(s) before operation
     */
    AttributeBuffer::Head beforeValues;

    /**
     * Trigger attribute info, attribute value(s) after operation
     */
    AttributeBuffer::Head afterValues;

    /**
     * Next ptr (used in list/hash)
     */
    union {
      Uint32 nextList;
      Uint32 nextHash;
    };

    /**
     * Prev pointer (used in list)
     */
    union {
      Uint32 prevList;
      Uint32 prevHash;
    };

    inline void print(NdbOut &s) const {
      s << "[FiredTriggerData = " << triggerId << "]";
    }

    inline Uint32 hashValue() const { return fireingOperation ^ nodeId; }

    inline bool equal(const TcFiredTriggerData &rec) const {
      return fireingOperation == rec.fireingOperation && nodeId == rec.nodeId;
    }
  };
  typedef Ptr<TcFiredTriggerData> FiredTriggerPtr;
  typedef TransientPool<TcFiredTriggerData> TcFiredTriggerData_pool;
  static constexpr Uint32 DBTC_FIRED_TRIGGER_DATA_TRANSIENT_POOL_INDEX = 2;
  typedef LocalDLFifoList<TcFiredTriggerData_pool>
      Local_TcFiredTriggerData_fifo;
  typedef DLHashTable<TcFiredTriggerData_pool> TcFiredTriggerData_hash;

  /**
   * Pool of trigger data record
   */
  alignas(64) TcFiredTriggerData_pool c_theFiredTriggerPool;
  TcFiredTriggerData_hash c_firedTriggerHash;
  RSS_AP_SNAPSHOT(c_theFiredTriggerPool);

  Uint32 c_maxNumberOfDefinedTriggers;

  // Max number of outstanding FireTrigRequests per transaction
  static const Uint32 MaxOutstandingFireTrigReqPerTrans = 32;

  struct AttrInfoRecord {
    /**
     * Pre-allocated AttrInfo signal
     */
    AttrInfo attrInfo;

    /**
     * Next ptr (used in pool/list)
     */
    union {
      Uint32 nextPool;
      Uint32 nextList;
    };
    /**
     * Prev pointer (used in list)
     */
    Uint32 prevList;
  };

  /* ************* INDEX DATA *************** */
  /* THIS RECORD FORMS LISTS OF ACTIVE        */
  /* INDEX FOR EACH TABLE.                    */
  /* THE RECORDS ARE MANAGED BY A INDEX       */
  /* POOL WHERE AN INDEX RECORD IS SEIZED     */
  /* WHEN AN INDEX IS CREATED AND RELEASED    */
  /* WHEN THE INDEX IS DROPPED.               */
  /* **************************************** */
  struct TcIndexData {
    static constexpr Uint32 TYPE_ID = RT_DBTC_INDEX_DATA;
    Uint32 m_magic;
    TcIndexData() :
      m_magic(Magic::make(TYPE_ID)),
      indexState(IS_OFFLINE)
    {}

    /**
     *  IndexState
     */
    IndexState indexState;

    /**
     * Index id, same as index table id in DICT
     */
    Uint32 indexId;

    /**
     * Index attribute list.  Only the length is used in v21x.
     */
    IndexAttributeList attributeList;

    /**
     * Primary table id, the primary table to be indexed
     */
    Uint32 primaryTableId;

    /**
     *  Primary key position in secondary table
     */
    Uint32 primaryKeyPos;

    /**
     * Next ptr (used in pool/hash)
     */
    union {
      Uint32 nextPool;
      Uint32 nextHash;
    };
    /**
     * Prev pointer (used in hash)
     */
    Uint32 prevHash;

    Uint32 hashValue() const
    {
      return indexId;
    }
    bool equal(const TcIndexData &index_data) const
    {
      return indexId == index_data.indexId;
    }
  };
  static constexpr Uint32 DBTC_INDEX_DATA_RECORD_TRANSIENT_POOL_INDEX = 13;
  typedef Ptr<TcIndexData> TcIndexDataPtr;
  typedef TransientPool<TcIndexData> TcIndexData_pool;
  typedef DLHashTable<TcIndexData_pool> TcIndexData_hash;

  /**
   * Pool of index data record
   */
  TcIndexData_pool c_theIndexPool;
  TcIndexData_hash c_theIndexHash;
  RSS_AP_SNAPSHOT(c_theIndexPool);
 
  /**
   * The list of defined indexes
   */  
  UintR c_maxNumberOfIndexes;

  bool getIndexDataOperation(TcIndexDataPtr &indexPtr, Uint32 indexId)
  {
    TcIndexData check;
    check.indexId = indexId;
    if (likely(c_theIndexHash.find(indexPtr, check)))
    {
      ndbassert(indexPtr.p->indexId == indexId);
      return true;
    }
    return false;
  }

  struct TcIndexOperation {
    static constexpr Uint32 TYPE_ID = RT_DBTC_INDEX_OPERATION;

    TcIndexOperation()
        : m_magic(Magic::make(TYPE_ID)),
          indexOpState(IOS_NOOP),
          pendingKeyInfo(0),
          keyInfoSectionIVal(RNIL),
          pendingAttrInfo(0),
          attrInfoSectionIVal(RNIL),
          transIdAIState(ITAS_WAIT_HEADER),
          pendingTransIdAI(0),
          transIdAISectionIVal(RNIL),
          indexReadTcConnect(RNIL),
          savedFlags(0) {}

    ~TcIndexOperation() {}

    Uint32 m_magic;

    // Index data
    Uint32 indexOpId;
    IndexOperationState indexOpState;  // Used to mark on-going TcKeyReq
    Uint32 pendingKeyInfo;
    Uint32 keyInfoSectionIVal;
    Uint32 pendingAttrInfo;
    Uint32 attrInfoSectionIVal;
    IndexTransIdAIState transIdAIState;
    Uint32 pendingTransIdAI;
    Uint32 transIdAISectionIVal;  // For accumulating TransId_AI
    Uint32 fragmentId;

    TcKeyReq tcIndxReq;
    UintR connectionIndex;
    UintR indexReadTcConnect;  //

    Uint32 savedFlags;  // Saved transaction flags

    /**
     * Next ptr (used in list)
     */
    Uint32 nextList;
    /**
     * Prev pointer (used in list)
     */
    Uint32 prevList;
  };

  typedef Ptr<TcIndexOperation> TcIndexOperationPtr;
  typedef TransientPool<TcIndexOperation> TcIndexOperation_pool;
  static constexpr Uint32 DBTC_INDEX_OPERATION_TRANSIENT_POOL_INDEX = 3;
  typedef LocalDLList<TcIndexOperation_pool> LocalTcIndexOperation_dllist;

  /**
   * Pool of index data record
   */
  alignas(64) TcIndexOperation_pool c_theIndexOperationPool;
  RSS_AP_SNAPSHOT(c_theIndexOperationPool);

  struct TcFKData {
    TcFKData() {}

    Uint32 m_magic;

    union {
      Uint32 key;
      Uint32 fkId;
    };

    /**
     * Columns used in parent table
     */
    IndexAttributeList parentTableColumns;

    /**
     * Columns used in child table
     */
    IndexAttributeList childTableColumns;

    Uint32 parentTableId;  // could be unique index table...
    Uint32 childTableId;   //
    Uint32 childIndexId;   // (could be tableId too)
    Uint32 bits;           // CreateFKImplReq::Bits

    Uint32 nextPool;
    Uint32 nextHash;
    Uint32 prevHash;

    Uint32 hashValue() const { return key; }

    bool equal(const TcFKData &obj) const { return key == obj.key; }
  };

  typedef CountingPool<RecordPool<RWPool<TcFKData>>> FK_pool;
  typedef KeyTable<FK_pool> FK_hash;

  FK_pool c_fk_pool;
  FK_hash c_fk_hash;

  /************************** TC CONNECT RECORD ************************/
  /* *******************************************************************/
  /* TC CONNECT RECORD KEEPS ALL INFORMATION TO CARRY OUT A TRANSACTION*/
  /* THE TRANSACTION CONTROLLER ESTABLISHES CONNECTIONS TO DIFFERENT   */
  /* BLOCKS TO CARRY OUT THE TRANSACTION. THERE CAN BE SEVERAL RECORDS */
  /* PER ACTIVE TRANSACTION. THE TC CONNECT RECORD COOPERATES WITH THE */
  /* API CONNECT RECORD FOR COMMUNICATION WITH THE API AND WITH THE    */
  /* LQH CONNECT RECORD FOR COMMUNICATION WITH THE LQH'S INVOLVED IN   */
  /* THE TRANSACTION. TC CONNECT RECORD IS PERMANENTLY CONNECTED TO A  */
  /* RECORD IN DICT AND ONE IN DIH. IT CONTAINS A LIST OF ACTIVE LQH   */
  /* CONNECT RECORDS AND A LIST OF STARTED BUT NOT ACTIVE LQH CONNECT  */
  /* RECORDS. IT DOES ALSO CONTAIN A LIST OF ALL OPERATIONS THAT ARE   */
  /* EXECUTED WITH THE TC CONNECT RECORD.                              */
  /*******************************************************************>*/
  /*       TC_CONNECT RECORD ALIGNED TO BE 128 BYTES                   */
  /*******************************************************************>*/
  struct TcConnectRecord {
    static constexpr Uint32 TYPE_ID = RT_DBTC_CONNECT_RECORD;

    TcConnectRecord()
        : m_magic(Magic::make(TYPE_ID)),
          commitAckMarker(RNIL),
          tcConnectstate(OS_CONNECTED),
          apiConnect(RNIL),
          nextList(RNIL),
          noOfNodes(0),
          m_overtakeable_operation(0),
          m_special_op_flags(0),
          prevList(RNIL),
          triggeringOperation(RNIL),
          indexOp(RNIL),
          currentTriggerId(RNIL) {
      NdbTick_Invalidate(&m_start_ticks);
      thePendingTriggers.init();
    }

    Uint32 m_magic;
    //---------------------------------------------------
    // First 16 byte cache line. Those variables are only
    // used in error cases.
    //---------------------------------------------------
    UintR tcOprec;      /* TC OPREC of operation being taken over       */
    Uint16 failData[4]; /* Failed nodes when taking over an operation   */
    UintR nextTcFailHash;

    //---------------------------------------------------
    // Second 16 byte cache line. Those variables are used
    // from LQHKEYCONF to sending COMMIT and COMPLETED.
    //---------------------------------------------------
    UintR lastLqhCon;         /* Connect record in last replicas Lqh record   */
    Uint16 lastLqhNodeId;     /* Node id of last replicas Lqh                 */
    Uint16 m_execAbortOption; /* TcKeyReq::ExecuteAbortOption */
    UintR commitAckMarker;    /* CommitMarker I value */

    //---------------------------------------------------
    // Third 16 byte cache line. The hottest variables.
    //---------------------------------------------------
    OperationState tcConnectstate; /* THE STATE OF THE CONNECT*/
    UintR apiConnect;              /* POINTER TO API CONNECT RECORD */
    UintR nextList;                /* NEXT TC RECORD*/
    Uint8 dirtyOp;
    Uint8 opSimple;
    Uint8 lastReplicaNo; /* NUMBER OF THE LAST REPLICA IN THE OPERATION */
    Uint8 noOfNodes;     /* TOTAL NUMBER OF NODES IN OPERATION          */
    Uint8 operation;     /* OPERATION TYPE                              */
                         /* 0 = READ REQUEST                            */
                         /* 1 = UPDATE REQUEST                          */
                         /* 2 = INSERT REQUEST                          */
                         /* 3 = DELETE REQUEST                          */
    Uint8 m_overtakeable_operation;
    Uint8 m_util_flag;
    Uint16 m_special_op_flags; // See ApiConnectRecord::SpecialOpFlags
    enum SpecialOpFlags {
      SOF_NORMAL = 0,
      SOF_INDEX_TABLE_READ = 1,  // Read index table
      SOF_REORG_TRIGGER = 4,     // A reorg trigger
      SOF_REORG_MOVING = 8,      // A record that should be moved
      SOF_TRIGGER = 16,          // A trigger
      SOF_REORG_COPY = 32,
      SOF_REORG_DELETE = 64,
      SOF_DEFERRED_UK_TRIGGER = 128,  // Op has deferred trigger
      SOF_DEFERRED_FK_TRIGGER = 256,
      SOF_LOCK_FREE_READ = 512,       // LQH reads without row lock but still
                                      // replies to TC (normal protocol)
      SOF_FULLY_REPLICATED_TRIGGER = 1024
      ,SOF_UTIL_FLAG = 2048            // Sender to TC is DBUTIL (higher prio)
      ,SOF_BATCH_SAFE = 4096           // Batching is safe for this operation
      ,SOF_BATCH_UNSAFE = 8192         // Batching is unsafe for this operation
    };

    static inline bool isIndexOp(Uint16 flags) {
      return (flags & SOF_INDEX_TABLE_READ) != 0;
    }

    //---------------------------------------------------
    // Fourth 16 byte cache line. The mildly hot variables.
    // tcNodedata expands 4 Bytes into the next cache line
    // with indexes almost never used.
    //---------------------------------------------------
    UintR clientData; /* SENDERS OPERATION POINTER              */
    UintR prevList;   /* DOUBLY LINKED LIST OF TC CONNECT RECORDS*/
    UintR savePointId;

    Uint16 tcNodedata[4];
    /* Instance key to send to LQH.  Receiver maps it to actual instance. */
    Uint16 lqhInstanceKey;
    /**
     * Block number to send request to
     * DBLQH/V_QUERY
     */
    Uint16 recBlockNo;

    BlockReference lqhkeyreq_ref;

    // Trigger data
    UintR numFiredTriggers;       // As reported by lqhKeyConf
    UintR numReceivedTriggers;    // FIRE_TRIG_ORD
    UintR triggerExecutionCount;  // No of outstanding op due to triggers
    UintR savedState[LqhKeyConf::SignalLength];
    /**
     * The list of pending fired triggers
     */
    Local_TcFiredTriggerData_fifo::Head thePendingTriggers;

    UintR triggeringOperation;  // Which operation was "cause" of this op

    // Index data
    UintR indexOp;
    UintR currentTriggerId;
    union {
      Uint32 attrInfoLen;
      Uint32 triggerErrorCode;
    };
    NDB_TICKS m_start_ticks;

    /**
     * Same-row serialization and the limit on operations in flight,
     * see Dbtc::mustWaitToSend().
     *
     * SF_IN_FLIGHT: sent to LQH, LQHKEYCONF or LQHKEYREF not received
     * yet, counted in ApiConnectRecord::m_ops_in_flight. Committed reads
     * are never counted, they do not report back.
     * A write or locked read in flight has its key (transaction, table,
     * fragment, row hash) in m_row_table_id, m_row_frag_id and m_row_hash.
     * SF_ROW_KEY: it is linked into c_row_key_hash under that key through
     * m_row_key_next/m_row_key_prev. Its bucket is computed again from
     * apiConnect, m_row_table_id and m_row_hash, none of which changes
     * while it is linked. One sent while nothing else of its transaction
     * was in flight or waiting is not linked yet, see
     * ApiConnectRecord::m_unlinked_row_op.
     * SF_READ: that operation is a locked read, executed in tcNodedata[0]
     * only, ordered against a write only when its savePointId is higher.
     * SF_READ_VIA_LDM: and sent to DBLQH there, not through DBSPJ or
     * V_QUERY, so along the same link as a write's first replica.
     * SF_PARKED: the operation owns the cache record in m_parked_cache;
     * it waits to be sent (OS_WAIT_DIH, linked through m_parked_next into
     * its transaction's queue), or it was resumed and the cache record is
     * not released yet (packLqhkeyreq040Lab()).
     *
     * Only m_send_flags is set when the record is seized; every other
     * field here is set before its flag and read only while the flag is
     * set, so committed reads and most other operations never touch them.
     */
    enum SendFlags {
      SF_IN_FLIGHT = 1,
      SF_ROW_KEY = 2,
      SF_READ = 4,
      SF_READ_VIA_LDM = 8,
      SF_PARKED = 16
    };
    Uint8 m_send_flags = 0;
    Uint16 m_row_frag_id;
    static_assert(MAX_NDB_PARTITIONS <= 65536,
                  "m_row_frag_id holds a fragment id");
    Uint32 m_row_hash;
    Uint32 m_row_table_id;
    Uint32 m_row_key_next;
    Uint32 m_row_key_prev;
    Uint32 m_parked_cache;
    Uint32 m_parked_next;
  };

  typedef Ptr<TcConnectRecord> TcConnectRecordPtr;
  typedef TransientPool<TcConnectRecord> TcConnectRecord_pool;
  static constexpr Uint32 DBTC_CONNECT_RECORD_TRANSIENT_POOL_INDEX = 4;
  typedef LocalDLCFifoList<TcConnectRecord_pool> LocalTcConnectRecord_fifo;

  struct QueueRecord
  {
    struct QueueRecord *m_next_queued_req_tc;
    struct QueueRecord *m_next_queued_req_db;
    struct QueueRecord *m_prev_queued_req_db;
    NDB_TICKS m_queued_ticks;
    Uint32 apiPtrI;
    Uint32 m_signal_length;
    Uint32 m_gsn;
    Uint32 m_num_sections;
    Uint32 m_key_length;
    Uint32 m_ai_length;
    Uint32 m_receiver_id_length;
  };

  /************************** API CONNECT RECORD ***********************
   * The API connect record contains the connection record to which the
   * application connects.
   *
   * The application can send one operation at a time.  It can send a
   * new operation immediately after sending the previous operation.
   * Thereby several operations can be active in one transaction within TC.
   * This is achieved by using the API connect record.
   * Each active operation is handled by the TC connect record.
   * As soon as the TC connect record has sent the
   * request to the LQH it is ready to receive new operations.
   * The LQH connect record takes care of waiting for an operation to
   * complete.
   * When an operation has completed on the LQH connect record,
   * a new operation can be started on this LQH connect record.
   *******************************************************************
   *
   *       API CONNECT RECORD ALIGNED TO BE 256 BYTES
   ********************************************************************/

  /*******************************************************************>*/
  // We break out the API Timer for optimisation on scanning rather than
  // on fast access.
  /*******************************************************************>*/
  struct ApiConTimers {
    static constexpr Uint32 TYPE_ID = RT_DBTC_API_CONNECT_TIMERS;
    static constexpr Uint32 INDEX_BITS = 3;
    static constexpr Uint32 INDEX_MASK = (1 << INDEX_BITS) - 1;
    static constexpr Uint32 INDEX_MAX_COUNT = (1 << INDEX_BITS) - 2;

    struct TimerEntry {
      Uint32 m_timer;
      Uint32 m_apiConnectRecord;
    };

    ApiConTimers()
        : m_magic(Magic::make(TYPE_ID)),
          m_count(0),
          m_top(0),
          nextList(RNIL),
          prevList(RNIL) {}

    static void static_asserts() {
      static_assert(sizeof(ApiConTimers) == sizeof(TimerEntry) << INDEX_BITS);
    }

    Uint32 m_magic;
    Uint16 m_count;
    Uint16 m_top;
    Uint32 nextList;
    Uint32 prevList;
    TimerEntry m_entries[INDEX_MAX_COUNT];
  };

  typedef Ptr<ApiConTimers> ApiConTimersPtr;
  typedef TransientPool<ApiConTimers> ApiConTimers_pool;
  static constexpr Uint32 DBTC_API_CONNECT_TIMERS_TRANSIENT_POOL_INDEX = 5;
  typedef LocalDLFifoList<ApiConTimers_pool> LocalApiConTimers_list;

  alignas(64) ApiConTimers_pool c_apiConTimersPool;
  RSS_AP_SNAPSHOT(c_apiConTimersPool);
  LocalApiConTimers_list::Head c_apiConTimersList;
  ApiConTimers *c_currentApiConTimers;

  /**
   * Limit the resource (signal/job buffer) usage of a transaction
   * by limiting :
   * - max cascading scans (FK child scans) and
   * - trigger operations.
   * An FK child scan is executed alone exclusively.
   */
  static const Uint8 MaxCascadingScansPerTransaction = 1;
  static const Uint32 MaxExecutingTriggerOpsPerTrans = 32;

  struct ApiConnectRecord {
    static constexpr Uint32 TYPE_ID = RT_DBTC_API_CONNECT_RECORD;

    enum ConnectionKind { CK_NONE = 0, CK_FREE, CK_USER, CK_COPY, CK_FAIL };

    ApiConnectRecord();

    Uint32 m_magic;
    //---------------------------------------------------
    // First cache line. Hot variables.
    //---------------------------------------------------
    enum TransactionFlags
    {
      TF_INDEX_OP_RETURN = 1,
      TF_TRIGGER_PENDING = 2, // Used to mark waiting for a CONTINUEB
      TF_EXEC_FLAG       = 4,
      TF_COMMIT_ACK_MARKER_RECEIVED = 8,
      TF_DEFERRED_CONSTRAINTS = 16, // check constraints in deferred fashion
      TF_DEFERRED_UK_TRIGGERS = 32, // trans has deferred UK triggers
      TF_DEFERRED_FK_TRIGGERS = 64, // trans has deferred FK triggers
      TF_DISABLE_FK_CONSTRAINTS = 128,
      TF_LATE_COMMIT = 256 // Wait sending apiCommit until complete phase done
      ,TF_SINGLE_EXEC_FLAG = 512
      ,TF_REPLICA_APPLIER = 1024
      ,TF_NOT_OUTSTANDING_FLAG = 2048
      // Exempt from TransactionInactiveTimeout (TCKEYREQ attrLen bit 18),
      // gets EXEMPT_TRANSACTION_INACTIVE_TIMEOUT instead
      ,TF_EXEMPT_INACTIVE_TIMEOUT = 4096

      ,TF_END = 0
    };
    Uint32 m_flags;

    Uint32 m_apiConTimer;
    Uint32 m_apiConTimer_line;  // Last line updating timer
    ConnectionState apiConnectstate;
    ConnectionKind apiConnectkind;
    UintR transid[2];
    LocalTcConnectRecord_fifo::Head tcConnect;

    Uint8 tckeyrec; // Changed from R
    Uint8 tcindxrec;
    enum ApiFailStates
    {
      AFS_API_OK = 0,
      AFS_API_FAILED = 1,
      AFS_API_DISCONNECTED = 2
    };
    Uint8 apiFailState;
    Uint8 singleUserMode;
    Uint8 m_pre_commit_pass;
    Uint8 m_count_parallel_transactions;

    // number of on-going cascading scans (FK child scans) at a transaction.
    Uint8 cascading_scans_count;

    // Trigger execution loop active
    bool m_inExecuteTriggers;

    //---------------------------------------------------
    // Second 16 byte cache line. Hot variables.
    //---------------------------------------------------
    UintR lqhkeyconfrec;
    UintR cachePtr;
    UintR currSavePointId;
    UintR counter;
    Uint32 finish_trans_counter;

    //---------------------------------------------------
    // Third 16 byte cache line. First and second cache
    // line plus this will be enough for copy API records.
    // Variables used in late phases.
    //---------------------------------------------------
    UintR nextGcpConnect;
    UintR prevGcpConnect;
    UintR gcpPointer;
    UintR ndbapiConnect;

    //---------------------------------------------------
    // Fourth 16 byte cache line. Only used in late phases.
    // Plus 4 bytes of error handling.
    //---------------------------------------------------
    UintR nextApiConnect;  // free, freeFail, ctransidFailHash, PREPARE_COMMIT
    BlockReference ndbapiBlockref;
    UintR apiCopyRecord;
    Uint64 globalcheckpointid;

    //---------------------------------------------------
    // Second 64 byte cache line starts. First 16 byte
    // cache line in this one. Variables primarily used
    // in early phase.
    //---------------------------------------------------
    UintR lqhkeyreqrec;
    union {
      Uint32 buddyPtr;
      Int32 pendingTriggers;  // For deferred triggers
    };
    union {
      UintR apiScanRec;
      UintR commitAckMarker;
    };
    Uint32 nextTcOperation;
    bool send_abort_done;
    bool setup_fail_data;
    bool send_fail_data_process_ongoing;
    bool check_fail_data_process_ongoing;

    /**
     * num_commit_ack_markers
     *
     * Number of operations sent by this transaction
     * to LQH with their CommitAckMarker flag set.
     *
     * Includes marked operations currently in-progress and
     * those which prepared successfully,
     * Excludes failed operations (LQHKEYREF)
     */
    Uint32 num_commit_ack_markers;
    Uint32 m_write_count;
    Uint32 m_exec_count;
    Uint32 m_exec_write_count;
    Uint32 m_simple_read_count;
    Uint32 m_concurrent_overtakeable_operations;
    Uint32 m_tc_hbrep_timer;
    ReturnSignal returnsignal;
    AbortState abortState;

    Uint32 timeOutCounter;
    Uint32 takeOverRec;

    Uint16 m_special_op_flags;  // Used to mark on-going TcKeyReq as indx table

    Uint16 returncode;
    Uint16 takeOverInd;
    //---------------------------------------------------
    // Error Handling variables. If cache line 32 bytes
    // ensures that cache line is still only read in
    // early phases.
    //---------------------------------------------------
    UintR currentTcConnect;
    BlockReference tcBlockref;
    UintR failureNr;

    //---------------------------------------------------
    // Second 64 byte cache line. Third 16 byte cache line
    // in this one. Variables primarily used in early phase
    // and checked in late phase.
    // Fourth cache line is the tcSendArray that is used
    // when two and three operations are responded to in
    // parallel. The first two entries in tcSendArray is
    // part of the third cache line.
    //---------------------------------------------------
    //---------------------------------------------------
    // timeOutCounter is used waiting for ABORTCONF, COMMITCONF
    // and COMPLETECONF
    //---------------------------------------------------
    UintR tcSendArray[6];
    NdbNodeBitmask m_transaction_nodes;

    // Trigger data

    /**
     * The list of fired triggers
     */
    Local_TcFiredTriggerData_fifo::Head theFiredTriggers;

    // Count the outstanding FIRE_TRIG_REQs of a transaction.
    // Limit it in order to avoid job buffer overload
    Uint32 m_outstanding_fire_trig_req;

    // First and last indices of the local tc connect pointers that will
    // be used to send fire trigger reqs when resumed in execFireTrigConf
    // or in execCONTINUEB
    UintR m_firstTcConnectPtrI_FT;
    UintR m_lastTcConnectPtrI_FT;

    // Index data

    UintR noIndexOp;  // No outstanding index ops

    // Index op return context
    UintR indexOp;
    UintR clientData;
    Uint32 errorData;
    UintR attrInfoLen;
    Uint32 immediateTriggerId;  // Id of trigger op being fired NOW
    Uint32 firedFragId;

    /**
     * Operations sent to LQH and not yet answered (SF_IN_FLIGHT), and the
     * first-in, first-out queue of operations that wait to be sent
     * (OS_WAIT_DIH), see Dbtc::mustWaitToSend(). m_resume_scheduled: a
     * CONTINUEB ZRESUME_PARKED_OPS is on its way.
     *
     * m_unlinked_row_op: a write or locked read sent while nothing else of
     * the transaction was in flight or waiting, not linked into
     * c_row_key_hash (most batches have one operation). It is linked when
     * another operation is checked against the key table, see
     * Dbtc::linkUnlinkedRowOp().
     */
    Uint32 m_ops_in_flight = 0;
    Uint32 m_unlinked_row_op = RNIL;
    Uint32 m_parked_ops = 0;
    Uint32 m_parked_head = RNIL;
    Uint32 m_parked_tail = RNIL;
    bool m_resume_scheduled = false;

#ifdef ERROR_INSERT
    Uint32 continueBCount;  // ERROR_INSERT 8082
#endif
    UintR accumulatingIndexOp;
    UintR executingIndexOp;
    NDB_TICKS m_start_ticks;
    LocalTcIndexOperation_dllist::Head theSeizedIndexOperations;
    UintR tcIndxSendArray[6];

    /**
     * RONDB-1062 proactive deadlock discovery.
     *
     * Wait-for edges for which THIS transaction is the "collector" — the
     * endpoint with the smaller hash(transid) of the edge's two endpoints
     * (DBACC routes each edge to that endpoint's TC).  For each other
     * transaction X we remember whether this transaction waits-on X and/or
     * is waited-on-by X (a directed wait-for edge in each direction), with
     * the ctcTimer of the latest observation for freshness.  A 2-cycle
     * deadlock is detected when, for some X, both directions are recorded
     * and fresh; the collector (== this transaction, always local) is then
     * aborted.  This is a small fixed-size cache; under heavy contention an
     * edge may be evicted (the timeout backstop still catches those).
     */
    enum DeadlockDir { DLD_WAITS_ON = 1, DLD_WAITED_BY = 2 };
    static constexpr Uint32 MAX_DEADLOCK_EDGES = 4;
    struct DeadlockEdge {
      Uint32 transId1;   // the OTHER endpoint's transaction id
      Uint32 transId2;
      Uint32 timer;      // ctcTimer at last update (freshness)
      Uint32 direction;  // bitmask of DeadlockDir; 0 == empty slot
      /* RONDB-1062 deadlock enrichment (Phase A): the table contended on in
       * each direction.  WAITS_ON: the table this txn's blocked op wanted (the
       * other txn held it); WAITED_BY: the table the other txn's blocked op
       * wanted (this txn held it).  RNIL until that direction is reported.  On
       * a detected 2-cycle these two give the table(s) involved (dedup when
       * equal) for later reporting to the NDB API. */
      Uint32 tableIdWaitsOn;
      Uint32 tableIdWaitedBy;
      /* RONDB-1062 (Phase B): this collector's deadlocking operation, as the
       * API operation pointer (TcConnectRecord::clientData of the collector's
       * own waiting key op).  Captured on the WAITS_ON direction (the collector
       * is the waiter there) so it survives even when the cycle is closed by
       * the WAITED_BY report.  RNIL for a scan/takeover victim or if unknown. */
      Uint32 victimOpRef;
    };
    DeadlockEdge m_deadlock_edges[MAX_DEADLOCK_EDGES];

    bool isExecutingDeferredTriggers() const {
      return apiConnectstate == CS_SEND_FIRE_TRIG_REQ ||
             apiConnectstate == CS_WAIT_FIRE_TRIG_REQ;
    }

    // Number of on-going trigger operations at a transaction
    // Limit them in order to avoid the transaction
    // overloading node resources (signal/job buffers).
    Uint32 m_executing_trigger_ops;

    /**
     * The release id the API node sent in TCSEIZEREQ, 0 if it sent none:
     * a TCRELEASEREQ releases the record only with the same one.  See
     * execTCRELEASEREQ.
     */
    Uint32 m_releaseId;

    /**
     * Start of TCKEYREQ signals belonging to this
     * transaction/API connection. It should only be one
     * transaction since an API connection can only handle
     * one transaction at a time.
     */
    Uint32 m_num_queued;
    Uint32 m_num_queued_outstanding;
    Uint64 m_queuedDatabasePtrI;
    Uint64 m_parallel_transactions_db;
    QueueRecord *m_first_queued_req;
    QueueRecord *m_last_queued_req;

    /**
     * The rate limit user of the transaction: the user id and version that
     * the request starting the transaction named, m_user_id RNIL when it
     * named none.  See set_trans_user.  Every request of the transaction
     * is accounted to this user, also one that names none, and one that
     * names another user aborts the transaction.
     * m_queuedDatabasePtrI cannot stand in for it: releaseDirtyRead
     * releases it when a dirty read completes with nothing else
     * outstanding, while later operations of the transaction may still
     * wait in the rate queue.
     */
    Uint32 m_user_id;
    Uint32 m_user_id_version;

    /**
     * ExecTriggersGuard
     *
     * Used to avoid recursive calls of executeTriggers
     */
    class ExecTriggersGuard {
      ApiConnectRecord *m_recPtr;

     public:
      ExecTriggersGuard(ApiConnectRecord *recPtr) {
        if (recPtr->m_inExecuteTriggers) {
          m_recPtr = NULL;
        } else {
          m_recPtr = recPtr;
          m_recPtr->m_inExecuteTriggers = true;
        }
      }

      ~ExecTriggersGuard() {
        if (m_recPtr) {
          assert(m_recPtr->m_inExecuteTriggers == true);
          m_recPtr->m_inExecuteTriggers = false;
        }
      }

      bool canExecNow() const {
        assert(m_recPtr == NULL || m_recPtr->m_inExecuteTriggers);
        return (m_recPtr != NULL);
      }
    };
  };

  typedef TransientPool<ApiConnectRecord> ApiConnectRecord_pool;
  static constexpr Uint32 DBTC_API_CONNECT_RECORD_TRANSIENT_POOL_INDEX = 6;
  typedef LocalDLFifoList<ApiConnectRecord_pool, IA_GcpConnect>
      LocalApiConnectRecord_gcp_list;
  typedef LocalSLFifoList<ApiConnectRecord_pool, IA_ApiConnect>
      LocalApiConnectRecord_api_fifo;
  typedef LocalSLList<ApiConnectRecord_pool, IA_ApiConnect>
      LocalApiConnectRecord_api_list;
  typedef Ptr<ApiConnectRecord> ApiConnectRecordPtr;

  class PrefetchApiConTimer {
   public:
    PrefetchApiConTimer(const ApiConTimers_pool &pool,
                        ApiConnectRecordPtr apiConPtr, bool for_write)
        : m_apiConTimers(NULL), m_timer_index(0), checked(false) {
      m_apiConPtr = apiConPtr;
      const Uint32 apiConTimer = m_apiConPtr.p->m_apiConTimer;
      ApiConTimersPtr apiConTimers;
      require(apiConTimer != RNIL);
      apiConTimers.i = apiConTimer >> ApiConTimers::INDEX_BITS;
      if (for_write) {
        require(pool.getUncheckedPtrRW(apiConTimers));
      } else {
        require(pool.getUncheckedPtrRO(apiConTimers));
      }
      m_timer_index = apiConTimer & ApiConTimers::INDEX_MASK;
      m_apiConTimers = apiConTimers.p;
    }

    bool check_ptr() {
      if (unlikely(!Magic::check_ptr(m_apiConTimers))) {
        return false;
      }
      assert(m_timer_index < m_apiConTimers->m_top);
      assert(m_apiConTimers->m_count > 0);
      assert(m_apiConTimers->m_entries[m_timer_index].m_apiConnectRecord ==
             m_apiConPtr.i);
      checked = true;
      return true;
    }

    void set_timer(Uint32 value, Uint32 line) {
      if (!checked) {
        require(check_ptr());
      }
      m_apiConTimers->m_entries[m_timer_index].m_timer = value;
      m_apiConPtr.p->m_apiConTimer_line = line;
    }

    Uint32 get_timer() {
      if (!checked) {
        require(check_ptr());
      }
      return m_apiConTimers->m_entries[m_timer_index].m_timer;
    }

   private:
    ApiConnectRecordPtr m_apiConPtr;
    ApiConTimers *m_apiConTimers;
    Uint32 m_timer_index;
    bool checked;
  };

  void setApiConTimer(ApiConnectRecordPtr apiConPtr, Uint32 value, Uint32 line)
#ifdef DBTC_MAIN
      ;
#else
  {
    const Uint32 apiConTimer = apiConPtr.p->m_apiConTimer;
    ApiConTimersPtr apiConTimers;
    ndbrequire(apiConTimer != RNIL);
    apiConTimers.i = apiConTimer >> ApiConTimers::INDEX_BITS;
    c_apiConTimersPool.getPtr(apiConTimers);
    const Uint32 timer_index = apiConTimer & ApiConTimers::INDEX_MASK;
    ndbassert(timer_index < apiConTimers.p->m_top);
    ndbassert(apiConTimers.p->m_count > 0);
    ndbassert(apiConTimers.p->m_entries[timer_index].m_apiConnectRecord ==
              apiConPtr.i);

    apiConTimers.p->m_entries[timer_index].m_timer = value;
    apiConPtr.p->m_apiConTimer_line = line;
  }
#endif
  Uint32 getApiConTimer(const ApiConnectRecordPtr apiConPtr) const {
    const Uint32 apiConTimer = apiConPtr.p->m_apiConTimer;
    ApiConTimersPtr apiConTimers;
    ndbrequire(apiConTimer != RNIL);
    apiConTimers.i = apiConTimer >> ApiConTimers::INDEX_BITS;
    c_apiConTimersPool.getPtr(apiConTimers);
    const Uint32 timer_index = apiConTimer & ApiConTimers::INDEX_MASK;
    ndbassert(timer_index < apiConTimers.p->m_top);
    ndbassert(apiConTimers.p->m_count > 0);
    ndbassert(apiConTimers.p->m_entries[timer_index].m_apiConnectRecord ==
              apiConPtr.i);

    return apiConTimers.p->m_entries[timer_index].m_timer;
  }

  bool seizeApiConTimer(ApiConnectRecordPtr apiConPtr) {
    ndbrequire(apiConPtr.p->m_apiConTimer == RNIL);
    if (unlikely(c_currentApiConTimers == NULL) ||
        (c_currentApiConTimers->m_top == ApiConTimers::INDEX_MAX_COUNT)) {
      jam();
      ApiConTimersPtr apiConTimersptr;
      if (unlikely(!c_apiConTimersPool.seize(apiConTimersptr))) {
        jam();
        return false;
      }
      LocalApiConTimers_list timers_list(c_apiConTimersPool,
                                         c_apiConTimersList);
      timers_list.addLast(apiConTimersptr);
      c_currentApiConTimers = apiConTimersptr.p;
    }
    ApiConTimers *apiConTimers = c_currentApiConTimers;
    const Uint32 timer_index = apiConTimers->m_top;
    const Uint32 apiConTimer =
        (c_apiConTimersList.getLast() << ApiConTimers::INDEX_BITS) |
        timer_index;
    apiConTimers->m_entries[timer_index].m_timer = 0;
    apiConTimers->m_entries[timer_index].m_apiConnectRecord = apiConPtr.i;
    apiConTimers->m_top++;
    apiConTimers->m_count++;
    apiConPtr.p->m_apiConTimer = apiConTimer;
    apiConPtr.p->m_apiConTimer_line = 0;
    return true;
  }

  void releaseApiConTimer(ApiConnectRecordPtr apiConPtr) {
    const Uint32 apiConTimer = apiConPtr.p->m_apiConTimer;
    ndbrequire(apiConTimer != RNIL);

    ApiConTimersPtr apiConTimers;
    apiConTimers.i = apiConTimer >> ApiConTimers::INDEX_BITS;
    c_apiConTimersPool.getPtr(apiConTimers);
    const Uint32 timer_index = apiConTimer & ApiConTimers::INDEX_MASK;
    apiConTimers.p->m_entries[timer_index].m_timer = 0;
    apiConTimers.p->m_entries[timer_index].m_apiConnectRecord = RNIL;
    ndbassert(apiConTimers.p->m_count > 0);
    apiConTimers.p->m_count--;
    if (apiConTimers.p->m_count == 0) {
      jam();
      LocalApiConTimers_list timers_list(c_apiConTimersPool,
                                         c_apiConTimersList);
      timers_list.remove(apiConTimers);
      c_apiConTimersPool.release(apiConTimers);
      checkPoolShrinkNeed(DBTC_API_CONNECT_TIMERS_TRANSIENT_POOL_INDEX,
                          c_apiConTimersPool);
      if (apiConTimers.p == c_currentApiConTimers) {
        jam();
        if (timers_list.last(apiConTimers)) {
          c_currentApiConTimers = apiConTimers.p;
        } else {
          c_currentApiConTimers = NULL;
        }
      }
    }
    apiConPtr.p->m_apiConTimer = RNIL;
  }

  void check_blockref(BlockReference ref) {
    Uint32 nodeId = refToNode(ref);
    ndbrequire(nodeId > 0 && nodeId < MAX_NODES);
  }
  // ********************** CACHE RECORD **************************************
  //---------------------------------------------------------------------------
  // This record is used between reception of TCKEYREQ and sending of LQHKEYREQ
  // It is separated so as to improve the cache hit rate and also to minimise
  // the necessary memory storage in NDB Cluster.
  //---------------------------------------------------------------------------

  struct CacheRecord {
    static constexpr Uint32 TYPE_ID = RT_DBTC_CACHE_RECORD;

    CacheRecord() : m_magic(Magic::make(TYPE_ID)) {}

    Uint32 m_magic;

    /* Fields used by TCKEYREQ/TCINDXREQ/SCANTABREQ */
    Uint32 keyInfoSectionI;  /* KeyInfo section I-val */
    Uint32 attrInfoSectionI; /* AttrInfo section I-val */

    // TODO : Consider using section length + other vars for this
    UintR currReclenAi; /* AttrInfo words received so far */
    Uint16 attrlength;  /* Total AttrInfo length */
    Uint16 save1;       /* KeyInfo words received so far */
    Uint16 keylen;      /* KEY LENGTH SENT BY REQUEST SIGNAL */

    /* Distribution information */
    // TODO : Consider placing this info into other records
    Uint8 distributionKeyIndicator;
    Uint8 viaSPJFlag; /* Send request via the SPJ block.*/
    UintR distributionKey;
    /* End of fields used by TCKEYREQ/TCINDXREQ/SCANTABREQ */

    /* TCKEYREQ/TCINDXREQ only fields */
    UintR schemaVersion; /* SCHEMA VERSION USED IN TRANSACTION         */
    UintR tableref;      /* POINTER TO THE TABLE IN WHICH THE FRAGMENT EXISTS*/

    UintR fragmentid; /* THE COMPUTED FRAGMENT ID                     */
    UintR hashValue;  /* THE HASH VALUE USED TO LOCATE FRAGMENT       */

    Uint8 m_special_hash;  // collation or distribution key
    Uint8 m_no_hash;       // Hash not required for LQH (special variant)
    Uint8 m_no_disk_flag;
    Uint8 m_op_queue;
    Uint8 lenAiInTckeyreq; /* LENGTH OF ATTRIBUTE INFORMATION IN TCKEYREQ */

    Uint8 fragmentDistributionKey; /* DIH generation no */

    /**
     * EXECUTION MODE OF OPERATION
     * 0 = NORMAL EXECUTION, 1 = INTERPRETED EXECUTION
     */
    Uint8 opExec;
    Uint8 m_interpreted_insert;
    Uint8 m_read_committed_base;
    Uint8 m_noWait;

    /* Use of Long signals */
    Uint8 isLongTcKeyReq; /* Incoming TcKeyReq used long signal */
    Uint32 scanInfo;

    Uint32 scanTakeOverInd;
    Uint32 unlockNodeId; /* NodeId for unlock operation */
    /*
     * TTL related
     */
    Uint8 m_ttl_ignore;
    Uint8 m_ttl_only_expired;
    /*
     * Ring Buffer related
     */
    Uint8 m_ring_buffer_op;
    Uint8 m_ring_buffer_show_meta;
    /*
     * Aggregation on a primary-key read (RONDB-1124 WP-F F1b): forwarded
     * to DBLQH in the LQHKEYREQ attrLen word, which validates it.
     */
    Uint8 m_agg_read;
    /**
     * The inputs of the operation's DIGETNODESREQ that are not in the
     * fields above, saved so that an operation that waited to be sent
     * asks DBDIH again (see Dbtc::getNodesForOperation()).
     */
    Uint8 m_dih_any_node;
    Uint8 m_ttl_table;
    Uint8 m_ttl_can_go_to_replica;
    UintR m_distr_hash_value;
    Uint32 m_fired_frag_id;
    /* End of TCKEYREQ/TCINDXREQ only fields */
  };

  typedef Ptr<CacheRecord> CacheRecordPtr;
  typedef TransientPool<CacheRecord> CacheRecord_pool;
  static constexpr Uint32 DBTC_CACHE_RECORD_TRANSIENT_POOL_INDEX = 7;
  CacheRecord m_local_cache_record;

  /* ************************ HOST RECORD ********************************** */
  /********************************************************/
  /* THIS RECORD CONTAINS ALIVE-STATUS ON ALL NODES IN THE*/
  /* SYSTEM                                               */
  /********************************************************/
  struct HostRecord {
    Bitmask<(MAX_NDBMT_LQH_WORKERS+1+31)/32> lqh_pack_mask;
    struct PackedWordsContainer lqh_pack[MAX_NDBMT_LQH_WORKERS+1];
    struct PackedWordsContainer packTCKEYCONF;
    HostState hostStatus;
    LqhTransState lqhTransStatus;
    bool inPackedList;

    Uint32 m_location_domain_id;
    Uint32 m_round_robin_instance;

    /* Discrete states of API failure handling for logs etc */
    enum ApiFailStates {
      AF_IDLE,
      AF_CHECK_TRANS,
      AF_CHECK_MARKERS,
      AF_CHECK_MARKERS_WAIT_TC_TAKEOVER,
      AF_CHECK_MARKERS_WAIT_TRANS
    };
    Uint32 m_af_state;
    /* Independent steps of Data node failure handling */
    enum NodeFailBits {
      NF_TAKEOVER = 0x1,
      NF_CHECK_SCAN = 0x2,
      NF_CHECK_TRANSACTION = 0x4,
      NF_BLOCK_HANDLE = 0x8,
      NF_NODE_FAIL_BITS = 0xF  // All bits...
    };
    enum NF_CHECK_TRANSACTION_PHASES {
      NF_CT_TIMEOUT_TRANSACTIONS = 0,
      NF_CT_WAIT_TRANSACTIONS = 1
    };

    Uint32 m_nf_bits; /* Node fail handling state */
    /**
     * Failure number (cfailure_nr) at which this node was last declared
     * failed in NODE_FAILREP, 0 if the node has not failed during our
     * lifetime.  Used to detect stale and duplicate TAKE_OVERTCCONF and
     * to select nodes for the TAKE_OVERTCCONF rebroadcast at master
     * take over.
     */
    Uint32 m_fail_no;
    NdbNodeBitmask _m_lqh_trans_conf;
    /**
     * Indicator if any history to track yet
     *
     * Tracking scan and scan errors (API node)
     * Tracking read key, write key and index key operations
     * (API node and primary DB node)
     * Tracking scan frag and scan frag errors (API node)
     * Tracking transactions (API node)
     */
    Uint32 time_tracked;
    Uint64 time_track_scan_histogram[TIME_TRACK_HISTOGRAM_RANGES];
    Uint64 time_track_scan_error_histogram[TIME_TRACK_HISTOGRAM_RANGES];
    Uint64 time_track_read_key_histogram[TIME_TRACK_HISTOGRAM_RANGES];
    Uint64 time_track_write_key_histogram[TIME_TRACK_HISTOGRAM_RANGES];
    Uint64 time_track_index_key_histogram[TIME_TRACK_HISTOGRAM_RANGES];
    Uint64 time_track_key_error_histogram[TIME_TRACK_HISTOGRAM_RANGES];
    Uint64 time_track_scan_frag_histogram[TIME_TRACK_HISTOGRAM_RANGES];
    Uint64 time_track_scan_frag_error_histogram[TIME_TRACK_HISTOGRAM_RANGES];
    Uint64 time_track_transaction_histogram[TIME_TRACK_HISTOGRAM_RANGES];
    Uint64 time_track_transaction_error_histogram[TIME_TRACK_HISTOGRAM_RANGES];
  };
  Uint32 m_my_location_domain_id;

  typedef Ptr<HostRecord> HostRecordPtr;

  /* *********** TABLE RECORD ********************************************* */

  /********************************************************/
  /* THIS RECORD CONTAINS THE CURRENT SCHEMA VERSION OF   */
  /* ALL TABLES IN THE SYSTEM.                            */
  /********************************************************/
  struct TableRecord {
    TableRecord()
    {
      databaseRecord = RNIL64;
      m_partition_hash_base_key_count = 0;
      m_partition_hash_detail_key_count = 0;
      m_partition_hash_fanout = 1;
    }
    Uint64 databaseRecord;
    Uint32 currentSchemaVersion;
    Uint16 m_flags;
    Uint8 tableType;
    Uint8 singleUserMode;

    enum {
      TR_ENABLED = 1 << 0,
      TR_DROPPING = 1 << 1,
      TR_STORED_TABLE = 1 << 2,
      TR_PREPARED     = 1 << 3
      ,TR_USER_DEFINED_PARTITIONING = 1 << 4
      ,TR_READ_BACKUP = (1 << 5)
      ,TR_FULLY_REPLICATED = (1<<6)
      ,TR_DELAY_COMMIT = (1 << 7)
      ,TR_HASH_FUNCTION = (1 << 8)
    };
    Uint8 get_enabled() const { return (m_flags & TR_ENABLED) != 0; }
    Uint8 get_dropping() const { return (m_flags & TR_DROPPING) != 0; }
    Uint8 get_storedTable() const { return (m_flags & TR_STORED_TABLE) != 0; }
    Uint8 get_prepared() const { return (m_flags & TR_PREPARED) != 0; }
    void set_enabled(Uint8 f) {
      f ? m_flags |= (Uint16)TR_ENABLED : m_flags &= ~(Uint16)TR_ENABLED;
    }
    void set_dropping(Uint8 f) {
      f ? m_flags |= (Uint16)TR_DROPPING : m_flags &= ~(Uint16)TR_DROPPING;
    }
    void set_storedTable(Uint8 f) {
      f ? m_flags |= (Uint16)TR_STORED_TABLE
        : m_flags &= ~(Uint16)TR_STORED_TABLE;
    }
    void set_prepared(Uint8 f) {
      f ? m_flags |= (Uint16)TR_PREPARED : m_flags &= ~(Uint16)TR_PREPARED;
    }

    Uint8 get_user_defined_partitioning() const {
      return (m_flags & TR_USER_DEFINED_PARTITIONING) != 0;
    }

    void set_user_defined_partitioning(Uint8 f) {
      f ? m_flags |= (Uint16)TR_USER_DEFINED_PARTITIONING
        : m_flags &= ~(Uint16)TR_USER_DEFINED_PARTITIONING;
    }

    Uint8 noOfKeyAttr;
    Uint8 hasCharAttr;
    Uint8 noOfDistrKeys;
    Uint8 hasVarKeys;
    Uint8 m_disk_based;
    Uint8 m_partition_hash_base_key_count;
    Uint8 m_partition_hash_detail_key_count;
    Uint16 m_partition_hash_fanout;
    Uint32 m_ttl_sec;
    Uint32 m_ttl_col_no;
    Uint32 m_primary_table_id;
    Uint32 tmp_ttl_sec;
    Uint32 tmp_ttl_col_no;

    bool checkTable(Uint32 schemaVersion) const {
      return !get_dropping() &&
             ((/** normal transaction path */
               get_enabled() &&
               table_version_major(schemaVersion) ==
                   table_version_major(currentSchemaVersion)) ||
              (/**
                * unique index is relaxed for DbUtil and transactions ongoing
                * while index is created
                */
               get_prepared() && schemaVersion == currentSchemaVersion &&
               DictTabInfo::isUniqueIndex(tableType)));
    }

    Uint32 getErrorCode(Uint32 schemaVersion) const;
  };
  typedef Ptr<TableRecord> TableRecordPtr;

  /**
   * Specify the location of a fragment.
   * The primaryBlockRef is the location of the primary partition.
   * The preferredBlockRef is the preferred location using READ
   * BACKUP and/or location domains. The block reference is always
   * pointing to a LQH where the data resides.
   *
   * primaryBlockRef is only used to sort out which SCAN_FRAGREQ to
   * SPJ the fragment should be sent to. When using MultiFragFlag
   * (currently only used by DBSPJ) we will divide the query into
   * a set of SPJ workers, each handling a subset of the root
   * table. The primaryBlockRef is used to decide which SPJ worker
   * should handle this fragment. The preferredBlockRef decides
   * the placement of the SPJ worker still, this means that we can
   * have multiple SPJ workers on the same node.
   */
  struct ScanFragLocation {
    Uint32 primaryBlockRef;
    Uint32 preferredBlockRef;
    Uint32 fragId;
  };

#define NUM_FRAG_LOCATIONS_IN_ARRAY 32

  struct ScanFragLocationRec {
    static constexpr Uint32 TYPE_ID = RT_DBTC_FRAG_LOCATION;

    ScanFragLocationRec() : m_magic(Magic::make(TYPE_ID)), nextList(RNIL) {}

    Uint32 m_magic;

    /**
     * Next ptr (used in pool/list)
     */
    Uint32 nextList;

    Uint32 m_first_index;
    Uint32 m_next_index;
    struct ScanFragLocation m_frag_location_array[NUM_FRAG_LOCATIONS_IN_ARRAY];
  };

  typedef Ptr<ScanFragLocationRec> ScanFragLocationPtr;
  typedef TransientPool<ScanFragLocationRec> ScanFragLocation_pool;
  static constexpr Uint32 DBTC_FRAG_LOCATION_TRANSIENT_POOL_INDEX = 8;
  typedef SLFifoList<ScanFragLocation_pool> ScanFragLocation_list;
  typedef LocalSLFifoList<ScanFragLocation_pool> Local_ScanFragLocation_list;

  alignas(64) ScanFragLocation_pool m_fragLocationPool;
  RSS_AP_SNAPSHOT(m_fragLocationPool);

  /**
   * There is max 16 ScanFragRec's for
   * each scan started in TC. Each ScanFragRec is used by
   * a scan fragment "process" that scans one fragment at a time.
   * It will receive max 16 tuples in each request
   */
  struct ScanFragRec {
    static constexpr Uint32 TYPE_ID = RT_DBTC_SCAN_FRAGMENT;
    ScanFragRec();
    /**
     * ScanFragState
     *  WAIT_GET_PRIMCONF : Waiting for DIGETPRIMCONF when starting a new
     *   fragment scan (Obsolete; Checked for, but never set)
     *  LQH_ACTIVE : The scan process has sent a command to LQH and is
     *   waiting for the response
     *  LQH_ACTIVE_CLOSE : The scan process has sent close to LQH and is
     *   waiting for the response (Unused)
     *  DELIVERED : The result have been delivered, this scan frag process
     *   are waiting for a SCAN_NEXTREQ to tell us to continue scanning
     *  RETURNING_FROM_DELIVERY : SCAN_NEXTREQ received and continuing scan
     *   soon (Unused)
     *  QUEUED_FOR_DELIVERY : Result queued in TC and waiting for delivery
     *   to API
     *  COMPLETED : The fragment scan processes has completed and finally
     *    sent a SCAN_PROCCONF
     */
    enum ScanFragState {
      IDLE = 0,
      WAIT_GET_PRIMCONF = 1,
      LQH_ACTIVE = 2,
      DELIVERED = 4,
      QUEUED_FOR_DELIVERY = 6,
      COMPLETED = 7
    };
    Uint32 m_magic;
    // Timer for checking timeout of this fragment scan
    Uint32 scanFragTimer;

    // Fragment id as reported back by DIGETNODESREQ
    Uint32 lqhScanFragId;

    // Blockreference of LQH
    BlockReference lqhBlockref;

    // getNodeInfo.m_connectCount, set at seize used so that
    // I don't accidentally kill a starting node
    Uint32 m_connectCount;

    // State of this fragment scan
    ScanFragState scanFragState;

    // Id of the ScanRecord this fragment scan belongs to
    Uint32 scanRec;

    // The value of fragmentCompleted in the last received SCAN_FRAGCONF
    Uint8 m_scan_frag_conf_status;

    Uint8 m_apiPtr_index;

    inline void startFragTimer(Uint32 timeVal) { scanFragTimer = timeVal; }
    inline void stopFragTimer(void) { scanFragTimer = 0; }

    Uint32 m_ops;
    Uint32 m_apiPtr[4];
    Uint32 m_totalLen;
    Uint32 m_hasMore;
    Uint32 nextList;
    Uint32 prevList;
    NDB_TICKS m_start_ticks;
  };

  typedef Ptr<ScanFragRec> ScanFragRecPtr;
  typedef TransientPool<ScanFragRec> ScanFragRec_pool;
  static constexpr Uint32 DBTC_SCAN_FRAGMENT_TRANSIENT_POOL_INDEX = 9;
  typedef SLList<ScanFragRec_pool> ScanFragRec_sllist;
  typedef DLList<ScanFragRec_pool> ScanFragRec_dllist;
  typedef LocalDLList<ScanFragRec_pool> Local_ScanFragRec_dllist;

  /**
   * Stable DBTC-owned handle for a DBSPJ CTE request.
   *
   * DBSPJ currently uses the originating SCAN_FRAGREQ senderData as
   * Request::m_senderData and echoes it in CTE phase control signals.
   * That value is a ScanFragRec pool index today, but this record treats
   * it as an opaque DBSPJ request key so CTE coordination is not tied to
   * ScanFragRec lifetime.
   *
   * The active/complete masks are reserved for future parallel CTE
   * scheduling where multiple CTE groups may be in flight independently.
   */
  struct CteScanFragHandle {
    static constexpr Uint32 TYPE_ID = RT_DBTC_CTE_SCAN_FRAG_HANDLE;

    CteScanFragHandle()
        : m_magic(Magic::make(TYPE_ID)),
          nextList(RNIL),
          nextHash(RNIL),
          prevHash(RNIL),
          m_scanFragPtrI(RNIL),
          m_dbspjRef(0),
          m_scanPtrI(RNIL),
          m_transId1(0),
          m_transId2(0),
          m_activeMask(0),
          m_cteReportedMask(0),
          m_completeMask(0) {}

    Uint32 m_magic;
    Uint32 nextList;
    Uint32 nextHash;
    Uint32 prevHash;
    Uint32 m_scanFragPtrI;
    BlockReference m_dbspjRef;
    Uint32 m_scanPtrI;
    Uint32 m_transId1;
    Uint32 m_transId2;
    Uint32 m_activeMask;
    // DAG scheduler: bit c set = this worker has reported CTE c's
    // local scan completion (CTE_PHASE_COMPLETE_REP).  Dedup + timer
    // coverage vs ScanRecord::m_cteStartedMask.
    Uint64 m_cteReportedMask;
    Uint32 m_completeMask;

    Uint32 hashValue() const {
      return m_scanFragPtrI ^ m_transId1 ^ m_transId2;
    }
    bool equal(const CteScanFragHandle &handle) const {
      return m_scanFragPtrI == handle.m_scanFragPtrI &&
             m_transId1 == handle.m_transId1 &&
             m_transId2 == handle.m_transId2;
    }
  };
  typedef Ptr<CteScanFragHandle> CteScanFragHandlePtr;
  typedef TransientPool<CteScanFragHandle> CteScanFragHandle_pool;
  static constexpr Uint32 DBTC_CTE_SCAN_FRAG_HANDLE_TRANSIENT_POOL_INDEX = 16;
  typedef SLFifoList<CteScanFragHandle_pool> CteScanFragHandle_list;
  typedef LocalSLFifoList<CteScanFragHandle_pool>
      Local_CteScanFragHandle_list;
  typedef DLHashTable<CteScanFragHandle_pool> CteScanFragHandle_hash;

  /**
   * Each scan allocates one ScanRecord to store information
   * about the current scan
   *
   */
  struct ScanRecord {
    static constexpr Uint32 TYPE_ID = RT_DBTC_SCAN_RECORD;
    ScanRecord()
        : m_magic(Magic::make(TYPE_ID)), scanState(IDLE), scanApiRec(RNIL) {
      NdbTick_Invalidate(&m_start_ticks);
    }
    /** NOTE! This is the old comment for ScanState. - MASV
     *       STATE TRANSITIONS OF SCAN_STATE. SCAN_STATE IS THE STATE
     *       VARIABLE OF THE RECEIVE AND DELIVERY PROCESS.
     *       THE PROCESS HAS THREE STEPS IT GOES THROUGH.
     *       1) THE INITIAL STATES WHEN RECEIVING DATA FOR THE SCAN.
     *          - WAIT_SCAN_TAB_INFO
     *          - WAIT_AI
     *          - WAIT_FRAGMENT_COUNT
     *       2) THE EXECUTION STATES WHEN THE SCAN IS PERFORMED.
     *          - SCAN_NEXT_ORDERED
     *          - DELIVERED
     *          - QUEUED_DELIVERED
     *       3) THE CLOSING STATE WHEN THE SCAN PROCESS IS CLOSING UP
     *          EVERYTHING.
     *          - CLOSING_SCAN
     *       INITIAL START WHEN SCAN_TABREQ RECEIVED
     *       -> WAIT_SCAN_TAB_INFO (IF ANY SCAN_TABINFO TO BE RECEIVED)
     *       -> WAIT_AI (IF NO SCAN_TAB_INFO BUT ATTRINFO IS RECEIVED)
     *       -> WAIT_FRAGMENT_COUNT (IF NEITHER SCAN_TABINFO OR ATTRINFO
     *                               RECEIVED)
     *
     *       WAIT_SCAN_TAB_INFO TRANSITIONS:
     *       -> WAIT_SCAN_TABINFO (WHEN MORE SCAN_TABINFO RECEIVED)
     *       -> WAIT_AI (WHEN ATTRINFO RECEIVED AFTER RECEIVING ALL
     *                    SCAN_TABINFO)
     *       -> WAIT_FRAGMENT_COUNT (WHEN NO ATTRINFO RECEIVED AFTER
     *                               RECEIVING ALL SCAN_TABINFO )
     *       WAIT_AI TRANSITIONS:
     *       -> WAIT_AI (WHEN MORE ATTRINFO RECEIVED)
     *       -> WAIT_FRAGMENT_COUNT (WHEN ALL ATTRINFO RECEIVED)
     *
     *       WAIT_FRAGMENT_COUNT TRANSITIONS:
     *       -> SCAN_NEXT_ORDERED
     *
     *       SCAN_NEXT_ORDERED TRANSITIONS:
     *       -> DELIVERED (WHEN FIRST SCAN_FRAGCONF ARRIVES WITH OPERATIONS
     *                     TO REPORT IN IT)
     *       -> CLOSING_SCAN (WHEN SCAN IS CLOSED BY SCAN_NEXTREQ OR BY SOME
     *                        ERROR)
     *
     *       DELIVERED TRANSITIONS:
     *       -> SCAN_NEXT_ORDERED (IF SCAN_NEXTREQ ARRIVES BEFORE ANY NEW
     *                             OPERATIONS TO REPORT ARRIVES)
     *       -> QUEUED_DELIVERED (IF NEW OPERATION TO REPORT ARRIVES BEFORE
     *                            SCAN_NEXTREQ)
     *       -> CLOSING_SCAN (WHEN SCAN IS CLOSED BY SCAN_NEXTREQ OR BY SOME
     *                        ERROR)
     *
     *       QUEUED_DELIVERED TRANSITIONS:
     *       -> DELIVERED (WHEN SCAN_NEXTREQ ARRIVES AND QUEUED OPERATIONS
     *                     TO REPORT ARE SENT TO THE APPLICATION)
     *       -> CLOSING_SCAN (WHEN SCAN IS CLOSED BY SCAN_NEXTREQ OR BY
     *                        SOME ERROR)
     */
    enum ScanState {
      IDLE = 0,
      WAIT_SCAN_TAB_INFO = 1,
      WAIT_AI = 2,
      WAIT_FRAGMENT_COUNT = 3,
      RUNNING = 4,
      CLOSING_SCAN = 5,
      WAIT_JOIN_AGG_SETUP = 6,
      WAIT_JOIN_AGG_COMPLETE = 7,
      WAIT_JOIN_AGG_RELEASE = 8,
      WAIT_CTE_COMPLETE = 9  // Retired by the DAG scheduler (scans and
                             // redistributes overlap, so the scan stays
                             // RUNNING through the CTE stage); value kept
                             // so state dumps stay decodable.
    };

    // State of this scan
    Uint32 m_magic;
    ScanState scanState;
    Uint32 scanKeyInfoPtr;
    Uint32 scanAttrInfoPtr;

    // List of fragment locations as reported by DIH
    ScanFragLocation_list::Head m_fragLocations;

    ScanFragRec_dllist::Head m_running_scan_frags;  // Currently in LQH
    union {
      Uint32 m_queued_count;
      Uint32 scanReceivedOperations;
    };
    ScanFragRec_dllist::Head m_queued_scan_frags;     // In TC !sent to API
    ScanFragRec_dllist::Head m_delivered_scan_frags;  // Delivered to API

    // Id of the next fragment to be scanned. Used by scan fragment
    // processes when they are ready for the next fragment
    Uint32 scanNextFragId;

    /*
     * For partition-hash fanout pruning this is the first raw hash value in
     * the fanout interval. scanNextFragId remains a relative interval offset.
     * DBTC sends firstHash + offset to DIH with distr_key_indicator = 0 so DIH
     * applies the current table distribution mapping. This intentionally does
     * not assume that fanout divides the current fragment count.
     */
    Uint32 scanFirstHashValue;

    // Total number of fragments in the table we are scanning
    Uint32 scanNoFrag;

    // Length of expected attribute information
    Uint32 m_booked_fragments_count;

    // Reference to ApiConnectRecord
    Uint32 scanApiRec;

    // Number of scan frag processes that belong to this scan
    Uint32 scanParallel;

    // Schema version used by this scan
    Uint32 scanSchemaVersion;

    // Index of stored procedure belonging to this scan
    Uint32 scanStoredProcId;

    // The index of table that is scanned
    Uint32 scanTableref;
    Uint32 m_scan_cookie;
    Uint32 m_schema_version_scan_cookie;

    // Number of operation records per scanned fragment
    // Max number of bytes per batch
    Uint16 batch_size_rows;
    Uint32 batch_byte_size;

    Uint32 m_scan_block_no;

    Uint32 scanRequestInfo;  // ScanFrag format

    // Close is ordered
    bool m_close_scan_req;
    // scanError has reported a failure to the API.
    bool m_scan_error_sent;
    // All SCAN_FRAGCONS should be passed on to the API as SCAN_TABCONFS.
    // This is needed to correctly propagate 'node masks' when scanning via the
    // SPJ block.
    bool m_pass_all_confs;

    /**
     * Use 4 or 5 word extended conf signal, where opcount, total_len & active
     * are sent as separate words. 4 or 5 word extended format is decided
     * based on 'ndbd_send_active_bitmask(<version>)'
     */
    bool m_extended_conf;
    bool m_read_committed_base;

    /**
     * m_scan_dist_key_flag: scan is pruned, m_scan_dist_key holds the prune
     * value from ScanTabReq::distributionKey.
     * m_scan_dist_key_interval_flag: m_scan_dist_key is a grouped
     * partition-hash base hash and the scan covers the fanout interval of
     * fragments starting at it. Only valid together with
     * m_scan_dist_key_flag on tables with partition hash fanout > 1.
     * Without it a pruned scan always covers exactly one fragment.
     * m_scan_dist_key_part_id_flag: m_scan_dist_key is a distinct fragment
     * id and the scan covers exactly that fragment. Set by explicit scan
     * partitioning (SO_PARTITION_ID, setPartitionId()), also allowed on
     * tables with partition hash fanout (e.g. TTL purge scans). Never
     * valid together with m_scan_dist_key_interval_flag.
     */
    bool m_scan_dist_key_flag;
    bool m_scan_dist_key_interval_flag;
    bool m_scan_dist_key_part_id_flag;
    bool m_par_ordered_scan_flag;
    /* Scan in a replica applier transaction, never stopped by a rate limit */
    bool m_is_replica_applier;
    Uint32 m_scan_dist_key;
    Uint32 m_read_any_node;
    NDB_TICKS m_start_ticks;

    Uint32 m_ttl_purge_window_size;

    // Join aggregation state (Phase 7)
    Uint32 m_aggProgramPtrI;
    Uint32 *m_aggColumnMeta;
    Uint32 m_aggColumnMetaLen;
    Uint32 m_aggKeysSectionPtrI;
    Uint32 m_aggReceiverId;  // API-side NdbReceiver ID for agg results
    Uint32 m_aggResultRows;  // Total main aggregate rows reported by DBLQH
    Uint32 m_aggReleaseOutstanding;  // Waited RELEASE replies only
    Uint32 m_joinAggSetupRequestId;  // Full sequence echoed by SETUP replies
    Uint32 m_joinAggQueryTag;      // Identity tag for this query's SETUPs
                                   // (sequence, NOT scanptr.i)
    bool m_joinAgg;
    bool m_hasMainAggProgram;      // True if main query has an agg program
    bool m_aggPhaseFailed;         // Error received during current agg phase
    bool m_cteAborting;            // Closing workers and draining CTE completions
    bool m_cteStatesClosed;        // RONDB-1124 B2.7: closeReadyCteStates sent
    Uint32 m_aggErrorCode;         // Error code from first failure
    /**
     * Root fragments bundled per SPJ worker (SCAN_FRAGREQ) for JoinAgg
     * queries. Decoded from SCAN_TABREQ storedProcId bits 16-17
     * (ScanTabReq::getFragsPerWorker); 1 unless the API opted in to
     * multi-fragment bundling. Drives the chunked SPJ-instance
     * assignment in sendDihGetNodesLab.
     */
    Uint32 m_fragsPerWorker;

    /**
     * Parallel scans of a pushed query (RONDB-1124), all 0 when the API
     * did not ask (ScanTabReq::getParallelScansFlag).
     *
     * m_parallelScansAsked: the API asked, with the parallel scans word
     * of SCAN_TABREQ (ScanTabReq::getParallelScansPos).
     * m_parallelScansHint: the number of fragment scans the query may
     * run at once as the API named it, 0 for the data nodes' own.
     * m_parallelScansBudget: that number as DBTC took it when the scan
     * started (parallelScansBudget()).
     * m_requestsFixed: DBTC must not put the root fragments into fewer
     * DBSPJ requests than the API prepared.
     * m_dbtcBundles: DBTC may decide on its own how the root fragments go
     * into DBSPJ requests, over several data nodes too
     * (startParallelScans).
     * m_spjRequestsTarget: the DBSPJ requests DBTC wants for the query,
     * no more than the budget; 0 when it leaves them as the API prepared
     * them. sendDihGetNodesLab sizes its chunks of root fragments for it.
     * m_parallelScansShare: budget / the requests the query got, at least
     * one: what each request scans at once, sent with its SCAN_FRAGREQ
     * (ScanFragReq::setParallelScansShare).
     */
    Uint32 m_parallelScansHint;
    Uint32 m_parallelScansBudget;
    Uint32 m_spjRequestsTarget;
    Uint32 m_parallelScansShare;
    bool m_parallelScansAsked;
    bool m_requestsFixed;
    bool m_dbtcBundles;

    /**
     * Per-node join agg state, dynamically allocated via
     * lc_ndbd_pool_malloc only for JoinAgg queries to avoid ~620
     * bytes overhead in every ScanRecord. Sized to MAX_NDB_NODES
     * (the runtime cluster max) rather than ABS_MAX_NDB_NODES.
     *
     * Phase L (E.1): m_aggOwnerInstances stores the LDM instance on
     * each remote node that owns COMPLETE / (CTE-only) REDISTRIBUTE
     * / FINAL_REP for the per-node aggStateKey at the same index.
     * Echoed in JOIN_AGG_SETUP_CONF, used to address subsequent
     * COMPLETE_REQs.  Same shape as m_aggStateKeys[]; both arrays
     * live in the tail buffer allocated alongside this struct.  See
     * cte_filter_phase_l.md.
     */
    struct JoinAggNodeState {
      NdbNodeBitmask m_aggNodes;
      NdbNodeBitmask m_setupNodesPending;
      NdbNodeBitmask m_releaseNodesPending;
      Uint32 *m_aggOwnerInstances;  // Points into tail buffer:
                                    //   &m_aggStateKeys[maxNodes]
      Uint32 m_aggStateKeys[];  // Flexible array member, sized at allocation
    };
    JoinAggNodeState *m_joinAggNodes;  // nullptr when not JoinAgg

    // CTE materialization state — dynamically allocated when m_numCtes > 0.
    // m_cteInfos and m_cteAggNodeState are a single contiguous allocation:
    //   [CteInfo * numCtes] [JoinAggNodeState* * numCtes]
    // Freed via lc_ndbd_pool_free(m_cteInfos).

    struct CteInfo {
      Uint64 depMask;           // Bitmask: bit c set = depends on cteId c
      Uint32 tableId;
      Uint32 schemaVersion;
      Uint32 aggProgramPtrI;    // Section ptr to this CTE's agg program
      Uint32 *columnMeta;       // QueryMemory copy of this CTE's metadata
      Uint32 columnMetaLen;
      Uint32 scanReports;       // Workers that reported this CTE's scans done
      Uint32 m_flags;           // Bit 0 = CTE_SINGLE_ROW (no GROUP BY)
      /* RONDB-1124: RNIL, or the section with the result of this scalar
       * CTE (CTE_EXPORT_SCALAR) as linked entries, from the
       * JOIN_AGG_COMPLETE_CONF of this node's DBLQH.  Sent to the DBSPJ
       * workers with the READY signals; released with the query. */
      Uint32 scalarValuesPtrI;
    };

    Uint32 m_numCtes;               // Number of CTE definitions (0 if no CTEs)
    // DAG scheduler (cte_dag_scheduler_plan.md): scheduling is purely
    // depMask-driven — there are no phases.  The index into m_cteInfos
    // IS the cteId (depMask bits index the same array).
    Uint64 m_cteStartedMask;        // CTEs whose scans were kicked off
    Uint64 m_cteReadyMask;          // CTEs redistributed cluster-wide
    Uint32 m_ctesReadyCount;        // popcount of m_cteReadyMask
    CteInfo *m_cteInfos;            // nullptr when m_numCtes == 0
    JoinAggNodeState **m_cteAggNodeState;  // nullptr when m_numCtes == 0
    Uint32 m_aggSetupOutstanding;    // SETUP replies for main + all CTEs
    enum JoinAggSetupState {
      AGG_SETUP_NOT_STARTED,
      AGG_SETUP_IN_FLIGHT,
      AGG_SETUP_DONE,
      AGG_SETUP_CANCELLED
    } m_aggSetupState;

    /* RONDB-1120 P4 (H2 remnant, joinagg_setup_overlap_plan.md): the
     * COMPLETE boundaries no longer wait for SETUP_CONFs (per-node
     * identity-addressed hybrid), but the READY transition still does
     * — the P2b key/owner carriers built at READY / START_MAIN need
     * every CONF.  cteMarkReady defers here; joinAggSetupRoundDone
     * replays the deferred bits when the last CONF arrives.  Trips
     * only under ERROR_INSERT / extreme starvation: by
     * redistribute-CONF time the SETUP CONFs have virtually always
     * arrived. */
    Uint64 m_cteReadyDeferredMask;  // bit c = cteMarkReady(c) deferred

    // CTE COMPLETE coordination (Step 3)
    CteScanFragHandle_list::Head m_cteScanFragHandles;
    Uint32 m_cteScanReportsExpected;  // Live DBSPJ workers (report threshold
                                      // for every CTE's CteInfo::scanReports)
    // E-17: every SCAN_FRAGREQ is sent, so m_cteScanReportsExpected is
    // final.  Until then no CTE starts its redistribution.
    bool m_cteFragScansSent;

    // Phase L (C): per-aggregation completion records.  Singly-linked
    // list of AggCompleteRecord owned by this scan.  Records cover both
    // CTE materialization completion (KIND_CTE) and main-query
    // aggregation completion (KIND_MAIN); each is identified by an
    // encoded requestId carried in every JOIN_AGG_COMPLETE_REQ and
    // echoed in CONF/REF.  Stale or duplicate replies are detected by
    // record-state mismatch and dropped silently.
    //
    // DAG scheduler: multiple KIND_CTE records may be in flight at
    // once (one per redistributing CTE); stale CTE_PHASE_COMPLETE_REPs
    // are dropped by the per-handle m_cteReportedMask instead of a
    // phase discriminator.  See cte_dag_scheduler_plan.md.
    Uint32 m_aggRecordsHead;       // RNIL or first AggCompleteRecord
    Uint32 m_aggRecordsCount;      // Total live records on this scan
    Uint32 m_mainAggRecI;          // Main-SELECT aggregation record, RNIL if none
  };
  typedef Ptr<ScanRecord> ScanRecordPtr;
  typedef TransientPool<ScanRecord> ScanRecord_pool;
  static constexpr Uint32 DBTC_SCAN_RECORD_TRANSIENT_POOL_INDEX = 10;

  /**
   * Phase L (C): unified aggregation-completion record.
   *
   * One record per JOIN_AGG_COMPLETE_REQ wave: per CTE in a phase
   * for KIND_CTE, or one for the whole main-SELECT aggregation for
   * KIND_MAIN.  DBTC encodes the record's pool index into the REQ's
   * requestId field; DBLQH echoes it untouched in CONF/REF.  When
   * the reply arrives DBTC decodes the requestId, looks up the
   * record, and decrements its per-record m_outstanding — instead
   * of sharing one counter across phases / CTEs / kind as the
   * legacy scan-level counters did.  Stale or duplicate replies are
   * detected by record-state mismatch and dropped silently.
   *
   * The m_aggStateKeys[] array indexes by senderNodeId so DBTC can
   * verify the reply's aggStateKey matches what we sent.
   *
   * See cte_filter_phase_l.md.
   */
  struct AggCompleteRecord {
    static constexpr Uint32 TYPE_ID = RT_DBTC_AGG_COMPLETE_RECORD;
    AggCompleteRecord() : m_magic(Magic::make(TYPE_ID)) {}

    Uint32 m_magic;
    Uint32 nextPool;
    Uint32 m_nextI;                              // singly-linked, RNIL = tail
    Uint32 m_scanPtrI;                           // owning ScanRecord
    enum Kind {
      KIND_MAIN = 0,
      KIND_CTE = 1
    } m_kind;
    Uint32 m_cteIndex;                           // CTE index, RNIL for KIND_MAIN
    Uint32 m_aggStateKeys[ABS_MAX_NDB_NODES];    // per-node aggKey we sent
    NdbNodeBitmask m_aggNodesPending;            // CONFs still expected
    Uint32 m_outstanding;                        // |m_aggNodesPending|
    enum State {
      REC_IDLE = 0,
      REC_WAIT_COMPLETE = 1,
      REC_COMPLETE = 2,
      REC_FAILED = 3
    } m_state;
    Uint32 m_errorCode;
#ifdef ERROR_INSERT
    NdbNodeBitmask m_testCteBarrierNodes;
#endif
  };
  typedef Ptr<AggCompleteRecord> AggCompleteRecordPtr;
  typedef TransientPool<AggCompleteRecord> AggCompleteRecord_pool;
  static constexpr Uint32
      DBTC_AGG_COMPLETE_RECORD_TRANSIENT_POOL_INDEX = 15;

  /**
   * Phase L (C): requestId encoding for JOIN_AGG_COMPLETE_REQ.
   *
   * Top bit set = AggCompleteRecord pool index in the lower 31 bits.
   * Top bit clear = legacy free-form requestId (e.g. scanApiRec).
   *
   * Distinguishes Phase-L records from any pre-Phase-L sender that
   * still uses the field as a free-form correlation token.  A pool
   * index of 31 bits accommodates up to ~2 billion records — the
   * pool is sized far below this in practice.
   */
  static constexpr Uint32 AGG_COMPLETE_REQ_ID_TAG = 0x80000000;
  static Uint32 makeAggCompleteRequestId(Uint32 recI) {
    return AGG_COMPLETE_REQ_ID_TAG | recI;
  }
  static bool isAggCompleteRequestId(Uint32 reqId) {
    return (reqId & AGG_COMPLETE_REQ_ID_TAG) != 0;
  }
  static Uint32 decodeAggCompleteRequestId(Uint32 reqId) {
    return reqId & ~AGG_COMPLETE_REQ_ID_TAG;
  }

  /*************************************************************************>*/
  /*                     GLOBAL CHECKPOINT INFORMATION RECORD                */
  /*                                                                         */
  /*       THIS RECORD IS USED TO STORE THE GLOBALCHECKPOINT NUMBER AND A
   *       COUNTER DURING THE COMPLETION PHASE OF THE TRANSACTION            */
  /*************************************************************************>*/
  struct GcpRecord
  {
    static constexpr Uint32 TYPE_ID = RT_DBTC_GCP_RECORD;

    GcpRecord() : m_magic(Magic::make(TYPE_ID)) {}

    Uint32 m_magic;
    Uint16 gcpNomoretransRec;
    LocalApiConnectRecord_gcp_list::Head apiConnectList;
    UintR nextList;
    Uint32 line_written;
    Uint64 gcpId;
    NDB_TICKS m_received_ticks;
  };
  typedef Ptr<GcpRecord> GcpRecordPtr;
  typedef TransientPool<GcpRecord> GcpRecord_pool;
  static constexpr Uint32 DBTC_GCP_RECORD_TRANSIENT_POOL_INDEX = 11;
  typedef LocalSLFifoList<GcpRecord_pool> LocalGcpRecord_list;

  /*************************************************************************>*/
  /*               TC_FAIL_RECORD                                            */
  /*       THIS RECORD IS USED WHEN HANDLING TAKE OVER OF ANOTHER FAILED
   *       TC NODE.       */
  /*************************************************************************>*/
  struct TcFailRecord {
    Uint16 queueList[ABS_MAX_NDB_NODES];
    Uint8 takeOverProcState[ABS_MAX_NDB_NODES];
    UintR completedTakeOver;
    UintR currentHashIndexTakeOver;
    Uint32 maxInstanceId;
    Uint32 first_apiConnectPtrI;
    bool   takeOverFailed;
    bool   handledOneTransaction;
    Uint32 takeOverInstanceId;
    FailState failStatus;
    Uint16 queueIndex;
    Uint16 takeOverNode;
    Uint16 sent_count;
  };
  typedef Ptr<TcFailRecord> TcFailRecordPtr;

 public:
  Dbtc(Block_context &, Uint32 instanceNumber = 0);
  ~Dbtc() override;

 private:
  BLOCK_DEFINES(Dbtc);

  // Transit signals
  void execPACKED_SIGNAL(Signal *signal);
  void execABORTED(Signal *signal);
  void execATTRINFO(Signal *signal);
  void execCONTINUEB(Signal *signal);
  void execKEYINFO(Signal *signal);
  void execSCAN_NEXTREQ(Signal *signal);
  void execSCAN_PROCREQ(Signal *signal);
  void execSCAN_PROCCONF(Signal *signal);
  void execTAKE_OVERTCCONF(Signal *signal);
  void execLQHKEYREF(Signal *signal);
  void execTRANSID_AI_R(Signal *signal);
  void execKEYINFO20_R(Signal *signal);
  void execROUTE_ORD(Signal *signal);
  // Received signals
  void execSET_DOMAIN_ID_REQ(Signal *signal);
  void execDUMP_STATE_ORD(Signal *signal);
  void execDBINFO_SCANREQ(Signal *signal);
  void execSEND_PACKED(Signal *signal);
  void execCOMPLETED(Signal *signal);
  void execCOMMITTED(Signal *signal);
  void execDIGETNODESREF(Signal *signal, ApiConnectRecordPtr apiConnectptr);
  void execDIVERIFYCONF(Signal *signal);
  void execDIH_SCAN_TAB_REF(Signal *signal, ScanRecordPtr scanptr,
                            ApiConnectRecordPtr apiConnectptr);
  void execDIH_SCAN_TAB_CONF(Signal *signal, ScanRecordPtr scanptr,
                             TableRecordPtr tabPtr,
                             ApiConnectRecordPtr apiConnectptr);
  void execGCP_NOMORETRANS(Signal *signal);
  void execLQHKEYCONF(Signal *signal);
  void execNDB_STTOR(Signal *signal);
  void execREAD_NODESCONF(Signal *signal);
  void execREAD_NODESREF(Signal *signal);
  void execSTTOR(Signal *signal);
  void execTC_COMMITREQ(Signal *signal);
  void execTC_CLOPSIZEREQ(Signal *signal);
  void execTCGETOPSIZEREQ(Signal *signal);
  void execTCKEYREQ(Signal *signal);
  void execTCRELEASEREQ(Signal *signal);
  void execTCSEIZEREQ(Signal *signal);
  void execTCROLLBACKREQ(Signal *signal);
  void execTC_HBREP(Signal *signal);
  void execTC_SCHVERREQ(Signal *signal);
  void execTAB_COMMITREQ(Signal *signal);
  void execSCAN_TABREQ(Signal *signal);
  int parseJoinAggKeyInfo(Signal *signal, ScanRecordPtr scanptr,
                          SectionHandle &handle, Uint32 keyLen,
                          NodeId apiNodeId);
  void releaseJoinAggResources(Signal *signal, ScanRecordPtr scanPtr);
  void execSCAN_TABINFO(Signal *signal);
  void execSCAN_FRAGCONF(Signal *signal);
  void execSCAN_FRAGREF(Signal *signal);
  void execJOIN_AGG_SETUP_CONF(Signal *signal);
  void execJOIN_AGG_SETUP_REF(Signal *signal);
  void execJOIN_AGG_COMPLETE_CONF(Signal *signal);
  void execJOIN_AGG_COMPLETE_REF(Signal *signal);
  void execJOIN_AGG_RELEASE_CONF(Signal *signal);
  void execJOIN_AGG_SEND_REQ(Signal *signal);
  void execCTE_SCAN_COMPLETE_REP(Signal *signal);
  void execCTE_PHASE_COMPLETE_REP(Signal *signal);
  void sendCteCompleteReqsForCte(Signal *signal, ScanRecordPtr scanptr,
                                 Uint32 cteId);
  void cteFragScansSent(Signal *signal, ScanRecordPtr scanptr);

  /* RONDB-1062 proactive deadlock discovery (DBACC wait-for edge). */
  void execDBACC_WAITFOR_REP(Signal *signal);
  /* Record a wait-for edge and return the index of the slot it landed in (the
   * caller reads that slot's direction to test for a 2-cycle and its stored
   * table ids / victim op for the deadlock detail report).  victimOpRef is the
   * collector's deadlocking op (clientData), stored only on the WAITS_ON
   * direction. */
  Uint32 recordDeadlockEdge(ApiConnectRecord *regApiPtr, Uint32 otherTransId1,
                            Uint32 otherTransId2, Uint32 direction,
                            Uint32 contendedTableId, Uint32 victimOpRef);
  /* Send the version-gated GSN_TC_DEADLOCK_REP to the victim's API node just
   * before aborting it (no-op if the API node is too old to understand it). */
  void sendDeadlockDetailRep(Signal *signal, ApiConnectRecordPtr apiConnectptr,
                             Uint32 tableId1, Uint32 tableId2,
                             Uint32 victimOpRef);

  /* Phase L (C): allocate / look up / release aggregation completion
   * records.  Records are linked into ScanRecord::m_aggRecordsHead and
   * survive across phase boundaries so late or duplicate
   * JOIN_AGG_COMPLETE_CONFs can be deduplicated by record-state lookup. */
  bool seizeAggCompleteRecord(AggCompleteRecordPtr &recPtr,
                              ScanRecordPtr scanptr);
  bool getValidAggCompleteRecord(AggCompleteRecordPtr &recPtr);
  void releaseAggCompleteRecords(ScanRecordPtr scanptr);
  void completeCteAggregation(Signal *signal, ScanRecordPtr scanptr,
                              AggCompleteRecordPtr rec);
  void cancelCteAggregation(Signal *signal, ScanRecordPtr scanptr,
                            AggCompleteRecordPtr rec);
  void abortCteQuery(Signal *signal, ScanRecordPtr scanptr);
  void closeReadyCteStates(Signal *signal, ScanRecordPtr scanptr);
  bool cteCompletionsOutstanding(ScanRecordPtr scanptr);
  /* DAG scheduler (cte_dag_scheduler_plan.md): per-CTE readiness. */
  void cteMarkReady(Signal *signal, ScanRecordPtr scanptr, Uint32 cteId);
  /* RONDB-1120 P2b: build the key/owner transport section (format:
   * CteStartMainReq::KeysSectionNum).  onlyCteId selects one CTE's
   * block; RNIL emits the main block (when the main query aggregates)
   * plus every CTE's block.  Returns RNIL on alloc failure. */
  Uint32 buildJoinAggKeySection(ScanRecordPtr scanptr, Uint32 onlyCteId);
  /* RONDB-1124: the result of a scalar CTE for the filter of a CTE scan */
  void keepCteScalarValues(ScanRecordPtr scanptr, Uint32 cteIndex,
                           Uint32 senderNodeId, SectionHandle &handle);
  Uint32 buildCteScalarValuesSection(ScanRecordPtr scanptr);
  bool appendSectionCopy(Uint32 &dstPtrI, Uint32 srcPtrI);
  void broadcastCteReady(Signal *signal, ScanRecordPtr scanptr,
                         Uint32 cteId);
  /* True while the CTE stage is still driving (some CTE not yet
   * redistributed cluster-wide). */
  static bool cteStageActive(const ScanRecord *scanP) {
    return scanP->m_numCtes > 0 &&
           scanP->m_ctesReadyCount < scanP->m_numCtes;
  }
  void sendCteStartMainReqs(Signal *signal, ScanRecordPtr scanptr);
  void execREAD_CONFIG_REQ(Signal *signal);
  void execLQH_TRANSCONF(Signal *signal);
  void execCOMPLETECONF(Signal *signal);
  void execCOMMITCONF(Signal *signal);
  void execABORTCONF(Signal *signal);
  void execNODE_FAILREP(Signal *signal);
  void execINCL_NODEREQ(Signal *signal);
  void execTIME_SIGNAL(Signal *signal);
  void execAPI_FAILREQ(Signal *signal);
  void execSCAN_HBREP(Signal *signal);

  void execABORT_ALL_REQ(Signal *signal);

  void execCREATE_TRIG_IMPL_REQ(Signal *signal);
  void execDROP_TRIG_IMPL_REQ(Signal *signal);
  void execFIRE_TRIG_ORD(Signal *signal);
  void execTRIG_ATTRINFO(Signal *signal);
  void execCREATE_INDX_IMPL_REQ(Signal *signal);
  void execDROP_INDX_IMPL_REQ(Signal *signal);
  void execTCINDXREQ(Signal *signal);
  void execINDXKEYINFO(Signal *signal);
  void execINDXATTRINFO(Signal *signal);
  void execALTER_INDX_IMPL_REQ(Signal *signal);
  void execSIGNAL_DROPPED_REP(Signal *signal);

  void execFIRE_TRIG_REF(Signal *);
  void execFIRE_TRIG_CONF(Signal *);

  void execCREATE_FK_IMPL_REQ(Signal *signal);
  void execDROP_FK_IMPL_REQ(Signal *signal);
  void execUPD_QUERY_DIST_ORD(Signal *);

  void execCREATE_DB_REQ(Signal*);
  void execALTER_DB_REQ(Signal*);
  void execCONNECT_TABLE_DB_REQ(Signal*);
  void execDISCONNECT_TABLE_DB_REQ(Signal*);
  void execCOMMIT_DB_REQ(Signal*);
  void execDROP_DB_REQ(Signal*);
  void execDATABASE_QUOTA_REP(Signal*);
  void execDATABASE_RATE_ORD(Signal*);
  void execRATE_OVERLOAD_REP(Signal*);
  void execQUOTA_OVERLOAD_REP(Signal*);

  // Index table lookup
  void execTCKEYCONF(Signal *signal);
  void execTCKEYREF(Signal *signal);
  void execTRANSID_AI(Signal *signal);
  void execTCROLLBACKREP(Signal *signal);

  void execCREATE_TAB_REQ(Signal *signal);
  void execPREP_DROP_TAB_REQ(Signal *signal);
  void execDROP_TAB_REQ(Signal *signal);
  void checkWaitDropTabFailedLqh(Signal *, NodeId nodeId, Uint32 tableId);
  void execALTER_TAB_REQ(Signal *signal);
  void set_timeout_value(Uint32 timeOut);
  void set_appl_timeout_value(Uint32 timeOut);
  void set_no_parallel_takeover(Uint32);
  void updateBuddyTimer(ApiConnectRecordPtr);

  struct DatabaseRecord;
  DatabaseRecord* getDatabaseRecord(Uint32 databaseId);

  // Statement blocks
  void updatePackedList(Signal* signal, HostRecord* ahostptr, 
			Uint16 ahostIndex);
  void clearTcNodeData(Signal* signal, 
                       UintR TLastLqhIndicator,
                       UintR Tstart);
  void errorReport(Signal* signal, int place);
  void warningReport(Signal* signal, int place, Uint32 oprec);
  void printState(Signal* signal,
                  int place,
                  ApiConnectRecordPtr apiConnectptr,
                  bool force_trace = false);
  int seizeTcRecord(Signal* signal, ApiConnectRecordPtr apiConnectptr);
  int seizeCacheRecord(Signal* signal,
                       CacheRecordPtr& cachePtr,
                       ApiConnectRecord* regApiPtr);
  void releaseCacheRecord(ApiConnectRecordPtr transPtr, CacheRecord*);
  void TCKEY_abort(Signal* signal,
                   int place,
                   ApiConnectRecordPtr apiConnectptr);
  void check_tc_hbrep(Signal *signal, ApiConnectRecordPtr const apiConnectptr,
                      bool scan = false);
  void copyFromToLen(UintR* sourceBuffer, UintR* destBuffer, UintR copyLen);
  void sendPackedTCKEYCONF(Signal* signal,
                           HostRecord * ahostptr,
                           UintR hostId);
  void sendPackedSignal(Signal* signal,
                        struct PackedWordsContainer * container);
  Uint32 sendCommitLqh(Signal* signal,
                       TcConnectRecord * regTcPtr,
                       ApiConnectRecord* regApiPtr);
  Uint32 sendCompleteLqh(Signal* signal,
                         TcConnectRecord * const regTcPtr,
                         ApiConnectRecord* const regApiPtr);

  void startSendFireTrigReq(Signal*, Ptr<ApiConnectRecord>);

  void sendFireTrigReq(Signal*, Ptr<ApiConnectRecord>);

  Uint32 sendFireTrigReqLqh(Signal*, Ptr<TcConnectRecord>, Uint32 pass, ApiConnectRecord* regApiPtr);

  void checkWaitFireTrigConfDone(Signal*,
                                 Ptr<ApiConnectRecord>);

/**
 * These use modulo 2 hashing, so these need to be a number which is 2^n.
 * TC_FAIL_HASH_SIZE must be divisible by 16.
 */
#define TC_FAIL_HASH_SIZE 524288
#define TRANSID_FAIL_HASH_SIZE 2048

  void sendTCKEY_FAILREF(Signal *signal, ApiConnectRecord *);
  void sendTCKEY_FAILCONF(Signal *signal, ApiConnectRecord *);
  void routeTCKEY_FAILREFCONF(Signal *signal, const ApiConnectRecord *,
                              Uint32 gsn, Uint32 len);
  void execTCKEY_FAILREFCONF_R(Signal *signal);
  void timer_handling(Signal *signal);
  void checkStartTimeout(Signal *signal);
  void checkStartFragTimeout(Signal *signal);
  void timeOutFoundFragLab(Signal *signal, Uint32 TscanConPtr);
  void timeOutLoopStartFragLab(Signal *signal, Uint32 TscanConPtr);
  int releaseAndAbort(Signal *signal, ApiConnectRecord *regApiPtr);

  void scan_for_read_backup(Signal *, Uint32, Uint32, Uint32);
  void releaseMarker(ApiConnectRecord *const regApiPtr);

  Uint32 get_transid_fail_bucket(Uint32 transid1);
  void insert_transid_fail_hash(Uint32 transid1, ApiConnectRecordPtr apiConnectptr);
  void remove_from_transid_fail_hash(Uint32 transid1,
                                     ApiConnectRecordPtr apiConnectptr);
  Uint32 get_tc_fail_bucket(Uint32 transid1, Uint32 tcOprec);
  void insert_tc_fail_hash(Uint32 transid1, Uint32 tcOprec);
  void remove_takeover_transaction(Signal *signal, ApiConnectRecordPtr);

  void initTcFail(Signal* signal);
  void releaseTakeOver(Signal* signal, ApiConnectRecordPtr apiConnectptr);
  void setFailData(Uint16 data);
  bool setupFailData(Signal* signal, ApiConnectRecordPtr regApiPtr, Uint32 type);
  bool findApiConnectFail(Signal* signal,
                          Uint32 transid1,
                          Uint32 transid2,
                          ApiConnectRecordPtr& apiConnectptr);
  void initApiConnectFail(Signal* signal,
                          Uint32 transid1,
                          Uint32 transid2,
                          LqhTransConf::OperationStatus transStatus,
                          Uint32 reqinfo, BlockReference applRef, Uint64 gci,
                          NodeId nodeId, ApiConnectRecordPtr apiConnectptr);
  void updateApiStateFail(Signal *signal, Uint32 transid1, Uint32 transid2,
                          LqhTransConf::OperationStatus transStatus,
                          Uint32 reqinfo, BlockReference applRef, Uint64 gci,
                          NodeId nodeId, ApiConnectRecordPtr apiConnectptr);
  bool findTcConnectFail(Signal *signal, Uint32 transid1, Uint32 transid2,
                         Uint32 tcOprec, ApiConnectRecordPtr apiConnectptr);
  void initTcConnectFail(Signal *signal, Uint32 instanceKey, Uint32 tcOprec,
                         Uint32 reqinfo,
                         LqhTransConf::OperationStatus transStatus,
                         NodeId nodeId, Uint32 apiConnectPtr);
  void updateTcStateFail(Signal *signal, Uint32 instanceKey, Uint32 tcOprec,
                         Uint32 reqinfo,
                         LqhTransConf::OperationStatus transStatus,
                         NodeId nodeId, ApiConnectRecordPtr apiConnecptr);

  bool handleFailedApiConnection(Signal *, Uint32 *TloopCount,
                                 Uint32 TapiFailedNode, bool apiNodeFailed,
                                 ApiConnectRecordPtr apiConnectptr);
  void set_api_fail_state(Uint32 TapiFailedNode, bool apiNodeFailed,
                          ApiConnectRecord *regApiPtr);
  void handleApiFailState(Signal *signal, UintR anApiConnectptr);
  void handleFailedApiNode(Signal *signal, UintR aFailedNode,
                           UintR anApiConnectPtr);
  void handleScanStop(Signal *signal, UintR aFailedNode);
  void initScanTcrec(Signal *signal);
  Uint32 initScanrec(ScanRecordPtr, const class ScanTabReq *,
                     const UintR scanParallel, const Uint32 apiPtr[],
                     Uint32 numReceiverIds, Uint32 apiConnectPtr,
                     bool parallelScansAsked, Uint32 parallelScansWord);
  void initScanfragrec(Signal *signal);
  void releaseScanResources(Signal *, ScanRecordPtr,
                            ApiConnectRecordPtr apiConnectptr,
                            bool not_started = false);
  ScanRecordPtr seizeScanrec(Signal *signal);

  void sendDihGetNodesLab(Signal *, ScanRecordPtr, ApiConnectRecordPtr);
  bool sendDihGetNodeReq(Signal *, ScanRecordPtr,
                         ScanFragLocationPtr &fragLocationPtr,
                         Uint32 scanFragId, bool is_multi_spj_scan,
                         bool ttl_can_go_to_replica);
  void get_next_frag_location(ScanFragLocationPtr fragLocationPtr,
                              Uint32 &fragId, Uint32 &primaryBlockRef,
                              Uint32 &preferredBlockRef);
  void get_and_step_next_frag_location(ScanFragLocationPtr &fragLocationPtr,
                                       ScanRecord *scanPtrP, Uint32 &fragId,
                                       Uint32 &primaryBlockRef,
                                       Uint32 &preferredBlockRef);
  void sendFragScansLab(Signal *, ScanRecordPtr, ApiConnectRecordPtr);
  bool sendScanFragReq(Signal *, ScanRecordPtr, ScanFragRecPtr,
                       ScanFragLocationPtr &fragLocationPtr,
                       ApiConnectRecordPtr const apiConnectptr);
  bool registerCteScanFragHandle(ScanRecordPtr, ScanFragRecPtr,
                                 ApiConnectRecordPtr const);
  void retireCteScanFragHandle(ScanRecordPtr, Uint32 scanFragPtrI);
  bool cteAggResponsesOutstanding(ScanRecordPtr);
  bool getCteScanFragForTimer(ScanRecordPtr, CteScanFragHandlePtr,
                              ScanFragRecPtr &);
  void stopCteScanFragTimer(ScanRecordPtr, CteScanFragHandlePtr);
  void startCteScanFragTimer(ScanRecordPtr, CteScanFragHandlePtr,
                             ApiConnectRecordPtr const);
  bool isCteScanFragTimerStopped(ScanRecordPtr, ScanFragRecPtr);

  void sendScanTabConf(Signal* signal, ScanRecordPtr, ApiConnectRecordPtr);
  void send_close_scan(Signal*, ScanFragRecPtr, const ApiConnectRecordPtr);
  void close_scan_req(Signal*, ScanRecordPtr, bool received_req, ApiConnectRecordPtr apiConnectptr);
  void close_scan_req_send_conf(Signal*, ScanRecordPtr, ApiConnectRecordPtr apiConnectptr);
  /* Returns false when the setup round cannot proceed to fragment
   * scans: nothing could be sent (scan already aborted here) or a
   * send failure or failed SETUP destination was recorded (scan stays in
   * WAIT_JOIN_AGG_SETUP; the trickling responses drive the abort). */
  bool sendJoinAggSetupReqs(Signal *, ScanRecordPtr, ApiConnectRecordPtr);
  /* RONDB-1120 P2c: build the pre-CONF aggKeys section for the root
   * SCAN_FRAGREQs — full structure (queryTag block, main node list,
   * CTE metadata blocks) with all aggStateKey / ownerInstance words
   * RNIL; consumers resolve by identity, the P2b READY/START_MAIN
   * carriers deliver the real keys.  Returns false on alloc failure
   * (scan aborted here). */
  bool buildAggKeysSection(Signal *, ScanRecordPtr);
  /* Cancelled SETUP replies are cleanup only and cannot hold up close. */
  bool joinAggSetupResponsesOutstanding(const ScanRecord *scanP) const {
    return scanP->m_aggSetupState == ScanRecord::AGG_SETUP_IN_FLIGHT &&
           scanP->m_aggSetupOutstanding != 0;
  }
  void sendJoinAggSetupNodeFailure(Signal *, ScanRecordPtr,
                                   Uint32 failedNodeId, Uint32 cteIndex);
  void reconcileJoinAggSetup(Signal *, ScanRecordPtr);
  void cancelJoinAggSetup(ScanRecord *scanP) {
    if (scanP->m_joinAgg) {
      scanP->m_aggSetupState = ScanRecord::AGG_SETUP_CANCELLED;
      scanP->m_cteReadyDeferredMask = 0;
    }
  }
  void recordJoinAggError(ScanRecord *scanP, Uint32 errorCode) {
    scanP->m_aggPhaseFailed = true;
    if (scanP->m_aggErrorCode == 0) {
      scanP->m_aggErrorCode = errorCode;
    }
  }
  bool joinAggCompleteResponsesOutstanding(ScanRecordPtr);
  void tryAbortJoinAgg(Signal *, ScanRecordPtr);
  /* Finish SETUP independently of scanState; replay deferred READY
   * transitions on success, or abort after active COMPLETE work drains. */
  void joinAggSetupRoundDone(Signal *, ScanRecordPtr);
  /* RONDB-1120 P2c: a SETUP_CONF dropped as stale announces a state
   * DBTC will never release through the scan (its key was unknown at
   * teardown) — reclaim it with a keyed fire-and-forget RELEASE. */
  void sendStaleSetupReclaim(Signal *, Uint32 senderRef, Uint32 senderData,
                             Uint32 requestId, Uint32 aggStateKey);
  Uint32 findJoinAggHeartbeatScanFrag(ScanRecordPtr, Uint32 nodeId);
  void sendJoinAggCompleteReqs(Signal *, ScanRecordPtr);
  void sendJoinAggScanTabConf(Signal *,
                              ScanRecordPtr,
                              ApiConnectRecordPtr);
  /* Every COMPLETE_CONF of a main join aggregation is in: send the
   * aggregate SCAN_TABCONF and the pure EndOfData, release the scan. */
  void completeJoinAggMainScan(Signal *, ScanRecordPtr, ApiConnectRecordPtr);
#ifdef ERROR_INSERT
  /* ERROR_INSERT 8323: the API's close of a scan whose end is held. */
  bool crossHeldJoinAggEnd(Signal *, ScanRecordPtr, ApiConnectRecordPtr);
  /* ERROR_INSERT 8323: send the held answer to a crossed close. */
  void sendHeldCloseConf(Signal *, ApiConnectRecordPtr, BlockReference);
#endif
  void sendJoinAggReleaseReqs(Signal *, ScanRecordPtr);
  void joinAggAbortAfterRelease(Signal *, ScanRecordPtr);

  void checkGcpFinished(Signal* signal);
  void commitGciHandling(Signal* signal,
                         Uint64 Tgci,
                         ApiConnectRecordPtr apiConnectptr,
                         Uint32 line);
  void copyApi(Signal *signal,
               Ptr<ApiConnectRecord> dst,
               Ptr<ApiConnectRecord> src);
  void DIVER_node_fail_handling(Signal* signal, Uint64 Tgci, ApiConnectRecordPtr apiConnectptr);
  void gcpTcfinished(Signal* signal, Uint64 gci, Uint32 line);
  void handleGcp(Signal* signal, ApiConnectRecordPtr);
  void hash(Signal* signal, CacheRecord * regCachePtr);
  bool handle_special_hash(Uint32 dstHash[4], 
                           const Uint32* src,
                           Uint32 srcLen,
                           const Uint32 tabPtrI,
                           bool distr,
                           bool use_new_hash_function);
  bool handle_partition_hash(Uint32 dstHash[4],
                             const Uint32 *src,
                             Uint32 srcLen,
                             const Uint32 tabPtrI,
                             const Uint32 *keyPartLen,
                             bool use_new_hash_function);
  
  void initApiConnect(Signal* signal);
  void initApiConnectRec(Signal* signal, 
			 ApiConnectRecord * const regApiPtr,
			 bool releaseIndexOperations = false);
  void inithost(Signal* signal);
  void initialiseScanrec(Signal* signal);
  void initTable(Signal* signal);
  void initialiseTcConnect(Signal* signal);
  void linkApiToGcp(Ptr<GcpRecord>, Ptr<ApiConnectRecord>);
  void linkGciInGcilist(Ptr<GcpRecord>);
  void linkTcInConnectionlist(Signal* signal, ApiConnectRecord* regApiPtr);
  void releaseAbortResources(Signal* signal,
                             ApiConnectRecordPtr apiConnectptr,
                             bool first = true);
  void releaseApiCon(Signal* signal, UintR aApiConnectPtr);
  void releaseApiConCopy(Signal* signal, ApiConnectRecordPtr apiConnectptr);
  void releaseApiConnectFail(ApiConnectRecordPtr apiConnectptr);
  void releaseAttrinfo(CacheRecordPtr cachePtr, ApiConnectRecord* regApiPtr);
  void releaseKeys(CacheRecord* regCachePtr);
  void releaseDirtyRead(Signal*, ApiConnectRecordPtr, TcConnectRecord*);
  void releaseDirtyWrite(Signal* signal, ApiConnectRecordPtr apiConnectptr);
  bool releaseTcCon(Signal *signal,
                    Uint32 & loop_count,
                    bool detach,
                    ApiConnectRecord* regApiPtr);
  void releaseTcConnectFail(TcConnectRecordPtr);
  void releaseTransResources(Signal* signal, ApiConnectRecordPtr apiConnectptr);
  void checkPoolShrinkNeed(Uint32 pool_index, const TransientFastSlotPool& pool);
  void sendPoolShrink(Uint32 pool_index);
  bool seizeApiConnect(Signal *signal, ApiConnectRecordPtr &apiConnectptr);
  bool seizeApiConnectCopy(Signal *signal, ApiConnectRecord *regApiPtr);
  bool seizeApiConnectFail(Signal *signal, ApiConnectRecordPtr &apiConnectptr);
  [[noreturn]] void crash_gcp(Uint32 line, const char msg[]);
  void seizeGcp(Ptr<GcpRecord> & dst, Uint64 gci, Uint32 line);
  void seizeTcConnectFail(Signal* signal);
  Ptr<ApiConnectRecord> sendApiCommitAndCopy(Signal* signal,
                                             ApiConnectRecordPtr apiConnectptr);
  void sendApiCommitSignal(Signal* signal, Ptr<ApiConnectRecord>);
  void sendApiLateCommitSignal(Signal* signal, Ptr<ApiConnectRecord> apiCopy);
  void sendContinueTimeOutControl(Signal* signal, Uint32 TapiConPtr);
  void sendlqhkeyreq(Signal* signal, 
                     BlockReference TBRef,
                     CacheRecord*,
                     ApiConnectRecord* regApiPtr);
  void sendSystemError(Signal* signal, int line);
  void sendtckeyconf(Signal* signal, UintR TcommitFlag, ApiConnectRecordPtr apiConnectptr);
  void unlinkApiConnect(Ptr<GcpRecord>, Ptr<ApiConnectRecord>);
  void unlinkAndReleaseGcp(Ptr<GcpRecord>);
  void unlinkReadyTcCon(ApiConnectRecord *regApiPtr);
  void handleFailedOperation(Signal *signal, const LqhKeyRef *const lqhKeyRef,
                             bool gotLqhKeyRef);
  void markOperationAborted(ApiConnectRecord *const regApiPtr,
                            TcConnectRecord *const regTcPtr);
  void clearCommitAckMarker(ApiConnectRecord *const regApiPtr,
                            TcConnectRecord *const regTcPtr);
  // Trigger and index handling
  int saveINDXKEYINFO(Signal* signal,
                      TcIndexOperation* indexOp,
                      const Uint32 *src, 
                      Uint32 len);
  bool receivedAllINDXKEYINFO(TcIndexOperation* indexOp);
  int saveINDXATTRINFO(Signal* signal,
                        TcIndexOperation* indexOp,
                        const Uint32 *src, 
                        Uint32 len);
  bool receivedAllINDXATTRINFO(TcIndexOperation* indexOp);
  Uint32 saveTRANSID_AI(Signal* signal,
                        TcIndexOperation* indexOp, 
                        const Uint32 *src,
                        Uint32 len);
  bool receivedAllTRANSID_AI(TcIndexOperation* indexOp);
  void readIndexTable(Signal* signal,
                      ApiConnectRecordPtr transPtr,
                      TcIndexOperation* indexOp,
                      Uint32 special_op_flags);
  void executeIndexOperation(Signal* signal, 
			     ApiConnectRecord* regApiPtr,
			     TcIndexOperation* indexOp);
  bool seizeIndexOperation(ApiConnectRecord* regApiPtr,
			   TcIndexOperationPtr& indexOpPtr);
  void releaseIndexOperation(ApiConnectRecord* regApiPtr,
			     TcIndexOperation* indexOp);
  void releaseAllSeizedIndexOperations(
               Signal *signal,
               LocalTcIndexOperation_dllist::Head *seized_index_head,
               Uint32 & loop_count,
               bool detach);
  void setupIndexOpReturn(ApiConnectRecord* regApiPtr,
			  TcConnectRecord* regTcPtr);

  void saveTriggeringOpState(Signal* signal,
			     TcConnectRecord* trigOp);
  void restoreTriggeringOpState(Signal* signal, 
				TcConnectRecord* trigOp);
  void trigger_op_finished(Signal* signal,
                           ApiConnectRecordPtr,
                           Uint32 triggerPtrI,
                           TcConnectRecord* triggeringOp,
                           Uint32 returnCode);
  void continueTriggeringOp(Signal *signal, TcConnectRecord *trigOp,
                            ApiConnectRecordPtr);

  void executeTriggers(Signal *signal, ApiConnectRecordPtr const *transPtr);
  void waitToExecutePendingTrigger(Signal *signal,
                                   ApiConnectRecordPtr transPtr);
  bool executeTrigger(Signal *signal, TcFiredTriggerData *firedTriggerData,
                      ApiConnectRecordPtr const *transPtr,
                      TcConnectRecordPtr *opPtr);
  void executeIndexTrigger(Signal *signal,
                           TcDefinedTriggerData *definedTriggerData,
                           TcFiredTriggerData *firedTriggerData,
                           ApiConnectRecordPtr const *transPtr,
                           TcConnectRecordPtr *opPtr);
  Uint32 appendDataToSection(Uint32 &sectionIVal, AttributeBuffer &src,
                             AttributeBuffer::DataBufferIterator &iter,
                             Uint32 len);
  bool appendAttrDataToSection(Uint32 &sectionIVal, AttributeBuffer &values,
                               bool withHeaders, Uint32 &attrId, bool &hasNull);
  void insertIntoIndexTable(Signal *signal,
                            TcFiredTriggerData *firedTriggerData,
                            ApiConnectRecordPtr const *transPtr,
                            TcConnectRecordPtr *opPtr, TcIndexData *indexData);
  void deleteFromIndexTable(Signal *signal,
                            TcFiredTriggerData *firedTriggerData,
                            ApiConnectRecordPtr const *transPtr,
                            TcConnectRecordPtr *opPtr, TcIndexData *indexData);

  void executeReorgTrigger(Signal *signal,
                           TcDefinedTriggerData *definedTriggerData,
                           TcFiredTriggerData *firedTriggerData,
                           ApiConnectRecordPtr const *transPtr,
                           TcConnectRecordPtr *opPtr);

  void executeFKParentTrigger(Signal *signal,
                              TcDefinedTriggerData *definedTriggerData,
                              TcFiredTriggerData *firedTriggerData,
                              ApiConnectRecordPtr const *transPtr,
                              TcConnectRecordPtr *opPtr);

  void executeFKChildTrigger(Signal *signal,
                             TcDefinedTriggerData *definedTriggerData,
                             TcFiredTriggerData *firedTriggerData,
                             ApiConnectRecordPtr const *transPtr,
                             TcConnectRecordPtr *opPtr);

  void fk_readFromParentTable(Signal *signal,
                              TcFiredTriggerData *firedTriggerData,
                              ApiConnectRecordPtr const *transPtr,
                              TcConnectRecordPtr *opPtr, TcFKData *fkData);
  void fk_readFromChildTable(Signal *signal,
                             TcFiredTriggerData *firedTriggerData,
                             ApiConnectRecordPtr const *transPtr,
                             TcConnectRecordPtr *opPtr, TcFKData *fkData,
                             Uint32 op, Uint32 attrValuesPtrI);

  Uint32 fk_buildKeyInfo(Uint32 &keyInfoPtrI, bool &hasNull,
                         LocalAttributeBuffer &values, TcFKData *fkData,
                         bool parent);

  void fk_execTCINDXREQ(Signal *, ApiConnectRecordPtr, TcConnectRecordPtr,
                        Uint32 operation);
  void fk_scanFromChildTable(Signal *signal,
                             TcFiredTriggerData *firedTriggerData,
                             ApiConnectRecordPtr const *transPtr, Uint32 opPtrI,
                             TcFKData *fkData, Uint32 op,
                             Uint32 attrValuesPtrI);
  void fk_scanFromChildTable_done(Signal *signal, TcConnectRecordPtr,
                                  ApiConnectRecordPtr);
  void fk_scanFromChildTable_abort(Signal *signal, TcConnectRecordPtr,
                                   ApiConnectRecordPtr);

  void execSCAN_TABREF(Signal*);
  void execSCAN_TABCONF(Signal*);
  void execKEYINFO20(Signal*);

  Uint32 fk_buildBounds(SegmentedSectionPtr & dst,
                        LocalAttributeBuffer & src,
                        TcFKData* fkData);
  Uint32 fk_constructAttrInfoSetNull(const TcFKData*);
  Uint32 fk_constructAttrInfoUpdateCascade(const TcFKData*,
                                           AttributeBuffer::Head&);

  bool executeFullyReplicatedTrigger(Signal* signal,
                                     TcDefinedTriggerData* definedTriggerData,
                                     TcFiredTriggerData* firedTriggerData,
                                     ApiConnectRecordPtr const* transPtr,
                                     TcConnectRecordPtr* opPtr);

  void releaseFiredTriggerData(Signal *signal,
                               Local_TcFiredTriggerData_fifo::Head* triggers,
                               Uint32 & loop_count,
                               bool detach);
  void abortTransFromTrigger(Signal* signal,
                             ApiConnectRecordPtr transPtr,
                             Uint32 error);
  // Generated statement blocks
  void warningHandlerLab(Signal *signal, int line);
  [[noreturn]] void systemErrorLab(Signal *signal, int line);
  void handleSignalStateProblem(Signal *signal,
                                ApiConnectRecordPtr apiConnectptr,
                                NodeId signalNodeId, Uint32 context);
  void scanTabRefLab(Signal *signal, Uint32 errCode,
                     ApiConnectRecord *regApiPtr);
  void diFcountReqLab(Signal *signal, ScanRecordPtr, ApiConnectRecordPtr);
  void abort080Lab(Signal *signal);
  bool abortScanLab(Signal *signal, ScanRecordPtr, Uint32 errCode,
                    bool not_started, ApiConnectRecordPtr apiConnectptr);
  void abort010Lab(Signal *signal, ApiConnectRecordPtr apiConnectptr);
  void abort015Lab(Signal *signal, ApiConnectRecordPtr apiConnectptr);
  void packLqhkeyreq(Signal *signal, BlockReference TBRef, CacheRecordPtr,
                     ApiConnectRecordPtr apiConnectptr);
  void packLqhkeyreq040Lab(Signal *signal, BlockReference TBRef, CacheRecordPtr,
                           ApiConnectRecordPtr apiConnectptr);
  void returnFromQueuedDeliveryLab(Signal *signal);
  void insert_take_over_failed_node(Signal *, Uint32 failedNodeId);
  void rebroadcast_take_overtcconf(Signal *signal);
  void startTakeOverLab(Signal *signal, Uint32 instanceId, Uint32 failedNodeId);
  void toCompleteHandlingLab(Signal *signal, ApiConnectRecordPtr apiConnectptr);
  void toCommitHandlingLab(Signal *signal, ApiConnectRecordPtr apiConnectptr);
  void toAbortHandlingLab(Signal *signal, ApiConnectRecordPtr apiConnectptr);
  void abortErrorLab(Signal *signal, ApiConnectRecordPtr apiConnectptr);
  void nodeTakeOverCompletedLab(Signal *signal, NodeId nodeId,
                                Uint32 maxInstanceId);
  void ndbsttorry010Lab(Signal *signal);
  void commit020Lab(Signal *signal, ApiConnectRecordPtr apiConnectptr);
  void complete010Lab(Signal *signal, ApiConnectRecordPtr apiConnectptr);
  void releaseAtErrorLab(Signal *signal, ApiConnectRecordPtr apiConnectptr);
  void appendToSectionErrorLab(Signal *signal,
                               ApiConnectRecordPtr apiConnectptr);
  void scanKeyinfoLab(Signal *signal, CacheRecord *, ApiConnectRecordPtr);
  void scanAttrinfoLab(Signal *signal, UintR Tlen,
                       ApiConnectRecordPtr apiConnectptr);
  void attrinfoDihReceivedLab(Signal *signal, CacheRecordPtr cachePtr,
                              ApiConnectRecordPtr apiConnectptr,
                              bool resumed = false);
  void aiErrorLab(Signal *signal, ApiConnectRecordPtr apiConnectptr);
  void scanReleaseResourcesLab(Signal *signal);
  void scanCompletedLab(Signal *signal);
  void scanError(Signal *signal, ScanRecordPtr, Uint32 errorCode);
  void diverify010Lab(Signal *signal, ApiConnectRecordPtr apiConnectptr);
  void intstartphase3x010Lab(Signal *signal);
  void sttorryLab(Signal *signal);
  void abortBeginErrorLab(Signal *signal, ApiConnectRecordPtr apiConnectptr);
  void tabStateErrorLab(Signal *signal, ApiConnectRecordPtr apiConnectptr);
  void wrongSchemaVersionErrorLab(Signal *signal,
                                  ApiConnectRecordPtr apiConnectptr);
  void noFreeConnectionErrorLab(Signal *signal,
                                ApiConnectRecordPtr apiConnectptr);
  void tckeyreq050Lab(Signal *signal, CacheRecordPtr cachePtr,
                      ApiConnectRecordPtr apiConnectptr);
  bool getNodesForOperation(Signal *signal, CacheRecordPtr cachePtr,
                            ApiConnectRecordPtr apiConnectptr, bool resume);
  /* Same-row serialization and the limit on operations in flight */
  Uint32 maxParallelOpsPerTrans() const;
  static bool isTrackedOperation(const TcConnectRecord *regTcPtr);
  static bool isRowOrderedOperation(const TcConnectRecord *regTcPtr);
  bool mustWaitToSend(ApiConnectRecordPtr apiConnectptr,
                      CacheRecord *regCachePtr, bool resume);
  void parkOperation(Signal *signal, CacheRecordPtr cachePtr,
                     ApiConnectRecordPtr apiConnectptr);
  void trackSentOperation(ApiConnectRecord *regApiPtr,
                          CacheRecord *regCachePtr, bool alone);
  void linkUnlinkedRowOp(ApiConnectRecord *regApiPtr);
  void releaseSentOperation(Signal *signal,
                            ApiConnectRecordPtr apiConnectptr,
                            TcConnectRecordPtr opPtr, bool resume);
  void releaseParkedCache(ApiConnectRecord *regApiPtr,
                          TcConnectRecord *regTcPtr);
  void scheduleResumeParkedOps(Signal *signal,
                               ApiConnectRecordPtr apiConnectptr);
  void resumeParkedOps(Signal *signal, Uint32 apiConnectPtrI,
                       Uint32 transId1, Uint32 transId2);
  static Uint32 rowKeyBucket(Uint32 apiConnectPtrI, Uint32 tableId,
                             Uint32 rowHash);
  void rowKeyInsert(TcConnectRecordPtr opPtr);
  void rowKeyRemove(TcConnectRecordPtr opPtr);
  static Uint8 rowPathFlags(const TcConnectRecord *regTcPtr,
                            const CacheRecord *regCachePtr);
  bool rowKeyHasHolderOnOtherPath(Uint32 apiConnectPtrI,
                                  const TcConnectRecord *regTcPtr,
                                  Uint8 pathFlags, Uint32 tableId,
                                  Uint32 fragId, Uint32 rowHash);
  void logAbortingOperation(Signal *signal, ApiConnectRecordPtr apiPtr,
                            TcConnectRecordPtr tcPtr, Uint32 error);
  void logTransactionTimeout(Signal *signal, Uint32 apiConn, Uint32 errCode,
                             bool force = false);
  void periodicLogOddTimeoutAndResetTimer(ApiConnectRecordPtr apiPtr);
  void logScanTimeout(Signal *signal, ScanFragRecPtr scanFragPtr,
                      ScanRecordPtr scanPtr);
  void timeOutFoundLab(Signal *signal, UintR anAdd, Uint32 errCode);
  void completeTransAtTakeOverLab(Signal *signal, UintR TtakeOverInd);
  void completeTransAtTakeOverDoLast(Signal *signal, UintR TtakeOverInd);
  void completeTransAtTakeOverDoOne(Signal *signal, UintR TtakeOverInd,
                                    ApiConnectRecordPtr apiConnectptr);
  void timeOutLoopStartLab(Signal *signal, Uint32 apiConnectPtr);
  void initialiseRecordsLab(Signal *signal, UintR Tdata0, Uint32, Uint32);
  void tckeyreq020Lab(Signal *signal, CacheRecordPtr cachePtr,
                      ApiConnectRecordPtr apiConnectptr);
  void intstartphase1x010Lab(Signal *signal, NodeId nodeId);
  void startphase1x010Lab(Signal *signal);

  void lqhKeyConf_checkTransactionState(Signal *signal,
                                        ApiConnectRecordPtr apiConnectptr);

  void checkDropTab(Signal *signal);

  void checkScanActiveInFailedLqh(Signal *signal, Uint32 scanPtrI,
                                  Uint32 failedNodeId);
  bool handleJoinAggNodeFailure(Signal *signal, ScanRecordPtr scanptr,
                                Uint32 failedNodeId);

  void nodeFailCheckTransactions(Signal *, Uint32 phase, Uint32 transPtrI,
                                 Uint32 failedNodeId, Uint32 wait_for_count);
  void ndbdFailBlockCleanupCallback(Signal *signal, Uint32 failedNodeId,
                                    Uint32 ignoredRc);
  void checkNodeFailComplete(Signal *signal, Uint32 failedNodeId, Uint32 bit);

  void apiFailBlockCleanupCallback(Signal *signal, Uint32 failedNodeId,
                                   Uint32 ignoredRc);

  // Initialisation
  void initData();
  void initRecords(const ndb_mgm_configuration_iterator *mgm_cfg);

  /**
   * Functions used at completion of activities tracked for timing.
   * Currently we track
   * 1) Transactions
   * 2) Key operations
   * 3) Scan operations
   * 4) Execution of SCAN_FRAGREQ's (local scans)
   */
  void time_track_init_histogram_limits(void);
  Uint32 time_track_calculate_histogram_position(NDB_TICKS &start_ticks);

  void time_track_complete_scan(ScanRecord *const scanPtr, Uint32 apiNodeId);
  void time_track_complete_scan_error(ScanRecord *const scanPtr,
                                      Uint32 apiNodeId);
  void time_track_complete_key_operation(TcConnectRecord *const tcConnectPtr,
                                         Uint32 apiNodeId, Uint32 dbNodeId);
  void time_track_complete_index_key_operation(
      TcConnectRecord *const tcConnectPtr, Uint32 apiNodeId, Uint32 dbNodeId);
  void time_track_complete_key_operation_error(
      TcConnectRecord *const tcConnectPtr, Uint32 apiNodeId, Uint32 dbNodeId);
  void time_track_complete_scan_frag(ScanFragRec *const scanFragPtr);
  void time_track_complete_scan_frag_error(ScanFragRec *const scanFragPtr);
  void time_track_complete_transaction(ApiConnectRecord *const regApiPtr);
  void time_track_complete_transaction_error(ApiConnectRecord *const regApiPtr);
  Uint32 check_own_location_domain(Uint16 *, Uint32);

 protected:
  bool getParam(const char *name, Uint32 *count) override;

 private:
  Uint32 c_time_track_histogram_boundary[TIME_TRACK_HISTOGRAM_RANGES];
  bool c_time_track_activated;

  Uint32 c_use_query_thread_for_locked_reads;
  // Transit signals

  alignas(64) ApiConnectRecord_pool c_apiConnectRecordPool;
  RSS_AP_SNAPSHOT(c_apiConnectRecordPool);

  alignas(64) TcConnectRecord_pool tcConnectRecord;
  TcConnectRecordPtr tcConnectptr;
  UintR ctcConnectFailCount;

  alignas(64) CacheRecord_pool c_cacheRecordPool;
  RSS_AP_SNAPSHOT(c_cacheRecordPool);

  HostRecord *hostRecord;
  HostRecordPtr hostptr;
  UintR chostFilesize;
  NdbNodeBitmask c_alive_nodes;

  Uint32 c_ongoing_take_over_cnt;
  alignas(64) GcpRecord_pool c_gcpRecordPool;
  RSS_AP_SNAPSHOT(c_gcpRecordPool);

  TableRecord *tableRecord;
  UintR ctabrecFilesize;

  UintR thashValue;
  UintR tdistrHashValue;

  UintR ttransid_ptr;
  UintR cfailure_nr;
  UintR coperationsize;
  UintR ctcTimer;
  UintR cDbHbInterval;

  Uint32 c_lqhkeyconf_direct_sent;

  Uint64 tcheckGcpId;

  // Montonically increasing counters
  struct MonotonicCounters {
    Uint64 cattrinfoCount;
    Uint64 ctransCount;
    Uint64 ccommitCount;
    Uint64 creadCount;
    Uint64 csimpleReadCount;
    Uint64 cwriteCount;
    Uint64 cabortCount;
    Uint64 c_scan_count;
    Uint64 c_range_scan_count;
    Uint64 clocalReadCount;
    Uint64 clocalWriteCount;

    // Resource usage counter(not monotonic)
    Uint32 cconcurrentOp;
    Uint32 cconcurrentScans;

    MonotonicCounters()
        : cattrinfoCount(0),
          ctransCount(0),
          ccommitCount(0),
          creadCount(0),
          csimpleReadCount(0),
          cwriteCount(0),
          cabortCount(0),
          c_scan_count(0),
          c_range_scan_count(0),
          clocalReadCount(0),
          clocalWriteCount(0),
          cconcurrentOp(0) {}

    Uint32 build_event_rep(Signal *signal) {
      /*
        Read saved value from CONTINUEB, subtract from
        counter and write to EVENT_REP
      */
      const Uint32 attrinfoCount = diff(signal, 1, cattrinfoCount);
      const Uint32 transCount = diff(signal, 3, ctransCount);
      const Uint32 commitCount = diff(signal, 5, ccommitCount);
      const Uint32 readCount = diff(signal, 7, creadCount);
      const Uint32 simpleReadCount = diff(signal, 9, csimpleReadCount);
      const Uint32 writeCount = diff(signal, 11, cwriteCount);
      const Uint32 abortCount = diff(signal, 13, cabortCount);
      const Uint32 scan_count = diff(signal, 15, c_scan_count);
      const Uint32 range_scan_count = diff(signal, 17, c_range_scan_count);
      const Uint32 localread_count = diff(signal, 19, clocalReadCount);
      const Uint32 localwrite_count = diff(signal, 21, clocalWriteCount);

      signal->theData[0] = NDB_LE_TransReportCounters;
      signal->theData[1] = transCount;
      signal->theData[2] = commitCount;
      signal->theData[3] = readCount;
      signal->theData[4] = simpleReadCount;
      signal->theData[5] = writeCount;
      signal->theData[6] = attrinfoCount;
      signal->theData[7] = cconcurrentOp;  // Exception that confirms the rule!
      signal->theData[8] = abortCount;
      signal->theData[9] = scan_count;
      signal->theData[10] = range_scan_count;
      signal->theData[11] = localread_count;
      signal->theData[12] = localwrite_count;
      return 13;
    }

    Uint32 build_continueB(Signal *signal) const {
      /* Save current value of counters to CONTINUEB */
      const Uint64 *vars[] = {
          &cattrinfoCount,  &ctransCount,      &ccommitCount,
          &creadCount,      &csimpleReadCount, &cwriteCount,
          &cabortCount,     &c_scan_count,     &c_range_scan_count,
          &clocalReadCount, &clocalWriteCount};
      const size_t num = sizeof(vars) / sizeof(vars[0]);

      for (size_t i = 0; i < num; i++) {
        signal->theData[1 + i * 2] = Uint32(*vars[i] >> 32);
        signal->theData[1 + i * 2 + 1] = Uint32(*vars[i]);
      }
      return 1 + num * 2;
    }

   private:
    Uint32 diff(Signal *signal, size_t pos, Uint64 curr) const {
      const Uint64 old =
          (signal->theData[pos + 1] | (Uint64(signal->theData[pos]) << 32));
      return (Uint32)(curr - old);
    }
  } c_counters;
  RSS_OP_SNAPSHOT(cconcurrentOp);

  Uint32 m_concurrent_overtakeable_operations;

  Uint16 cownNodeid;
  Uint16 terrorCode;

  LocalApiConnectRecord_api_fifo::Head capiConnectPREPARE_TO_COMMITList;

  LocalGcpRecord_list::Head c_gcpRecordList;
  UintR cConcScanCount;
  RSS_OP_SNAPSHOT(cConcScanCount);

  TableRecordPtr tabptr;
  LocalApiConnectRecord_api_list::Head c_apiConnectFailList;
  Uint32 capiConnectFailCount;

  BlockReference cdihblockref;
  BlockReference cownref; /* OWN BLOCK REFERENCE */

  ApiConnectRecordPtr timeOutptr;

  alignas(64) ScanRecord_pool scanRecordPool;
  UintR cscanrecFileSize;
  UintR cscanrecFileSize_original;

  alignas(64) ScanFragRec_pool c_scan_frag_pool;
  RSS_AP_SNAPSHOT(c_scan_frag_pool);
  ScanFragRecPtr scanFragptr;

  /* Phase L (C): per-aggregation completion records.  See
   * AggCompleteRecord declaration above for lifecycle. */
  AggCompleteRecord_pool c_aggCompleteRecordPool;
  RSS_AP_SNAPSHOT(c_aggCompleteRecordPool);

  /* Stable CTE request handles, owned by ScanRecord lifecycle. */
  CteScanFragHandle_pool c_cteScanFragHandlePool;
  CteScanFragHandle_hash c_cteScanFragHandleHash;
  RSS_AP_SNAPSHOT(c_cteScanFragHandlePool);

  BlockReference cndbcntrblockref;
  BlockInstance cspjInstanceRR;  // SPJ instance round-robin counter
  /* Per-instance 32-bit SETUP request sequence. The identity queryTag
   * uses its low 16 bits; SETUP replies echo the full request sequence
   * so a delayed reply cannot attach to a recently reused scan slot.
   * scanPtr.i recycles immediately and RELEASE is fire-and-forget, so
   * back-to-back scans in one transaction could alias a stale identity
   * entry; the sequence makes that impossible within any realistic
   * window.  A transaction is bound to one TC instance, so per-instance
   * uniqueness suffices. */
  Uint32 c_joinAggQueryTagCounter;

  Uint16 csignalKey;
  Uint16 csystemnodes;
  Uint16 cnodes[4];
  NodeId cmasterNodeId;
  UintR cnoParallelTakeOver;
  TimeOutCheckState ctimeOutCheckFragActive;

  Uint32 ctimeOutCheckFragCounter;
  Uint32 ctimeOutCheckCounter;
  Uint32 ctimeOutValue;
  Uint32 ctimeOutCheckDelay;
  Uint32 ctimeOutCheckDelayScan;
  Uint32 ctimeOutCheckHeartbeat;
  Uint32 ctimeOutCheckLastHeartbeat;
  Uint32 ctimeOutMissedHeartbeats;
  Uint32 ctimeOutCheckHeartbeatScan;
  Uint32 ctimeOutCheckLastHeartbeatScan;
  Uint32 ctimeOutMissedHeartbeatsScan;
  Uint32 c_appl_timeout_value;

  TimeOutCheckState ctimeOutCheckActive;

  Uint64 c_elapsed_time_millis;
  NDB_TICKS c_latestTIME_SIGNAL;

  BlockReference capiFailRef;
  UintR cpackedListIndex;
  Uint16 cpackedList[ABS_MAX_NODES];
  UintR capiConnectClosing[ABS_MAX_NODES];
  UintR con_lineNodes;

  UintR tabortInd;

  BlockReference tblockref;

  UintR tindex;
  UintR tmaxData;

  BlockReference tusersblkref;
  UintR tuserpointer;

  Uint32 ctransidFailHash[TRANSID_FAIL_HASH_SIZE];
  Uint32 *ctcConnectFailHash;

  /**
   * Commit Ack handling
   */
 public:
  struct CommitAckMarker {
    static constexpr Uint32 TYPE_ID = RT_DBTC_COMMIT_ACK_MARKER;

    CommitAckMarker()
        : m_magic(Magic::make(TYPE_ID)), apiConnectPtr(RNIL), apiNodeId(0) {}

    Uint32 m_magic;
    Uint32 transid1;
    Uint32 transid2;
    Uint32 nextHash;
    Uint32 prevHash;
    Uint32 apiConnectPtr;
    Uint16 apiNodeId;
    CommitAckMarkerBuffer::Head theDataBuffer;

    inline bool equal(const CommitAckMarker &p) const {
      return ((p.transid1 == transid1) && (p.transid2 == transid2));
    }

    inline Uint32 hashValue() const { return transid1; }
    bool insert_in_commit_ack_marker(Dbtc *tc, Uint32 instanceKey,
                                     NodeId nodeId);
    // insert all keys when exact keys not known
    bool insert_in_commit_ack_marker_all(Dbtc *tc, NodeId nodeId);
  };

 private:
  typedef Ptr<CommitAckMarker> CommitAckMarkerPtr;
  typedef TransientPool<CommitAckMarker> CommitAckMarker_pool;
  static constexpr Uint32 DBTC_COMMIT_ACK_MARKER_TRANSIENT_POOL_INDEX = 12;
  typedef DLHashTable<CommitAckMarker_pool> CommitAckMarker_hash;
  typedef CommitAckMarker_hash::Iterator CommitAckMarkerIterator;

  CommitAckMarker_pool m_commitAckMarkerPool;
  CommitAckMarker_hash m_commitAckMarkerHash;
  RSS_AP_SNAPSHOT(m_commitAckMarkerPool);
  
  static const Uint32 c_transient_pool_count = 17;
  TransientFastSlotPool* c_transient_pools[c_transient_pool_count];
  Bitmask<1> c_transient_pools_shrinking;

  void execTC_COMMIT_ACK(Signal *signal);
  void sendRemoveMarkers(Signal *, CommitAckMarker *, Uint32);
  void sendRemoveMarker(Signal *signal, NodeId nodeId, Uint32 instanceKey,
                        Uint32 transid1, Uint32 transid2,
                        Uint32 removed_by_fail_api);
  void removeMarkerForFailedAPI(Signal *signal, NodeId nodeId, Uint32 bucket);

#define DATABASE_READ_COST 1
#define DATABASE_WRITE_COST 5
  struct DatabaseRecord {
    DatabaseRecord()
    : globalDatabaseInstance(nullptr),
      theDatabaseConcurrentTransactionMutex(nullptr),
      m_is_memory_quota_exceeded(false),
      m_is_disk_quota_exceeded(false),
      m_is_user(false),
      m_current_in_memory_size8k(0),
      m_current_disk_space_size32k(0),
      m_current_used_rate_us(0),
      m_last_reported_rate_us(0),
      m_first_queued_req(nullptr),
      m_last_queued_req(nullptr),
      m_num_queued(0),
      m_outstanding_queries(0),
      m_queueing_time_us(0),
      m_current_parallel_transactions(0),
      m_current_parallel_complex_queries(0),
      m_is_queueing_start(false),
      m_is_queueing_all(false),
      m_is_queueing_abort(false),
      m_is_queueing_abort_read(false),
      m_is_delayed_signal_sent(false),
      m_is_memory_quota_exceeded_reported(false),
      m_is_disk_quota_exceeded_reported(false),
      m_continue_delay_reported(0),
      m_api_ref_count(0)
    {}
    DatabaseRecord(Dbtc &dbtc, Uint32);

    Uint32 m_magic;
    Uint32 m_database_id;
    Uint32 m_database_version;

    Uint64 prevHash;
    union {
      Uint64 nextPool;
      Uint64 nextHash;
    };

    DatabaseRecord *globalDatabaseInstance;
    NdbMutex *theDatabaseConcurrentTransactionMutex;

    bool m_is_memory_quota_exceeded;
    bool m_is_disk_quota_exceeded;
    bool m_is_user;

    NDB_TICKS m_last_rate_decrement;

    /**
     * Limits for memory sizes, rate limitations and
     * allowed parallel activities.
     *
     * They are maintained a bit differently.
     * The in_memory_size_limit is only maintained by DBTC instance 1.
     * Every 10 milliseconds in timer_handling this instance copies its
     * value to all other DBTC instances. Thus this value is completely
     * maintained by DBTC instance 1, thus no mutex protection is required.
     * Whether the other instance reads the absolutely correct value is
     * not important since the value is always off for the last 10 millis.
     *
     * The same goes for on_disk_size_limit.
     *
     * Rate usage comes both from the local DBTC instance as well as from
     * the LDM instances. This means that all DBTC instances need to acquire
     * a mutex to update the values of rate usage in DBTC instance 1. Thus
     * both all DBTC instances and all DBLQH instances need to update this
     * data every 10 milliseconds. However this update is only required if
     * something actually happened.
     *
     * Once every 100 ms DBTC instance 1 will decrease the rate usage by
     * 10% of the allowed rate usage per second. If the current usage is
     * smaller than the decreased rate usage it will set the value to 0,
     * otherwise it will simply decrease it by this amount.
     *
     * max_transaction_size is local to each DBTC instance and requires
     * no coordination between threads.
     *
     * max_parallel_transactions is maintained by data on instance 1 of
     * the DBTC instances (0 is the proxy instance, so instance 1 always
     * exists). It is always accessed through a mutex, thus this variable
     * is only used on the first DBTC instance.
     *
     * The same is the case for max_parallel_complex_queries and it also
     * uses the same mutex.
     *
     * The design is targeting a case where there are fairly many databases
     * that share the RonDB cluster. RonDB clusters that are not multi-
     * tenant will not use database rate limits and quotas, all databases
     * are owned by the customer. However one could imagine that some
     * customers might use the rate limits and quotas to ensure that differnt
     * departments are not overusing the cluster.
     */

    Uint64 m_in_memory_size_limit8k;
    Uint64 m_disk_space_size_limit32k;
    Uint32 m_rate_per_sec;
    Uint32 m_max_transaction_size;
    Uint32 m_max_parallel_transactions;
    Uint32 m_max_parallel_complex_queries;

    /**
     * Current use of quotas
     * ---------------------
     */

    /* Maintained by DBTC instance 1, but updated in all DBTC instances */
    Uint64 m_current_in_memory_size8k;

    /* Maintained by DBTC instance 1, but updated in all DBTC instances */
    Uint64 m_current_disk_space_size32k;

    /**
     * Maintained as described above with a complex cooperation of
     * all DBTC and DBLQH instances. The sum is what we use to check the
     * whether we are currently using too much of the rates.
     * The rate is measured in microseconds of CPU time per second.
     * So a rate of 10.000 means that we are using 1% of one CPU.
     */
    Uint64 m_current_used_rate_us;

    /**
     * m_last_time_used_rate_us is the rate recorded up until the last
     * time we checked the queueing environment through a timed signal
     * handling the background rate limit process.
     *
     * We use this to measure if the m_current_used_rate_us has stabilised
     * yet. If it hasn't we will either add more delay or decrease the delay.
     */
    Uint64 m_last_time_used_rate_us;

    /**
     * When a node has used all its rate we will tell all
     * the nodes to start delaying the operations to slow
     * things down, as rate goes we might increase the delay.
     * We record the rate used when we acted upon this.
     * When rate becomes ok again we send 
     *
     * Each DBTC has a limit on the size of the queue for operations
     * on a database. When this queue limit has been reached it will
     * start aborting requests instead of only delaying it.
     */
    Uint64 m_last_reported_rate_us;

    QueueRecord *m_first_queued_req;
    QueueRecord *m_last_queued_req;
    Uint32 m_num_queued;
    Uint32 m_outstanding_queries;

    /**
     * m_derivative_delay_us is a variable that tracks the change rate
     * and can increase the delay based on that we're increasing or
     * decreasing the rate compared to our allowed rate. We only focus
     * on increasing the delay, we can decrease the derivative, but
     * we cannot have a negative derivative. If the user has used up
     * too much rate, it is vital that this is returned quickly and
     * we also want to come to a stable state quicker through this derivative
     * delay.
     */
    Uint32 m_derivative_delay_us;

    /**
     * The current queueing time (0 when no queueing has started)
     * in microseconds.
     */
    Uint32 m_queueing_time_us;

    /* Used by DBTC instance 1 */
    Uint32 m_current_parallel_transactions;

    /* Used by DBTC instance 1 */
    Uint32 m_current_parallel_complex_queries;

    /* Is database committed for quota checks yet */
    bool m_is_quota_committed;

    /**
     * Is the database in queued state?
     * We have two states here, we first activate m_is_queueing_start.
     * When this is set we will queue all new transactions for this
     * database.
     * Next if the next rate limit is reached we will also set
     * m_is_queueing_all, this will queue a transaction even if it has
     * started. We want to avoid as much as possible to queue operations
     * after they got started since a transaction often holds locks
     * after it has started.
     *
     * m_is_queueing_abort is activated when the rate used is much higher
     * than the rate allowed. In this case we stop queueing and instead
     * simply abort.
     */
    bool m_is_queueing_start;
    bool m_is_queueing_all;
    bool m_is_queueing_abort;
    bool m_is_queueing_abort_read;

    /* Is there a delayed signal sent to handle queued requests */
    bool m_is_delayed_signal_sent;

    bool m_is_memory_quota_exceeded_reported;
    bool m_is_disk_quota_exceeded_reported;
    /**
     * Database is dropping, queueing is disabled, but queued queries
     * have to be restarted before the database can be dropped.
     */
    bool m_is_db_dropping;

    Uint32 m_continue_delay_reported;
    Uint32 m_sender_data;
    Uint32 m_sender_ref;
    Uint32 m_api_ref_count;
    /**
     * Total current use in all DBTC instances.
     * Every 10ms in timer_handling each DBTC instance goes
     * through all current values 
     */
    bool isReadAllowed()
    {
      return true;
    }
    Uint32 startNewOperation(ApiConnectRecord *regApiPtr,
                             bool is_disk_based,
                             Uint32 op_type,
                             Uint32 instance);

    void closeAllowedTransaction() {
      NdbMutex_Lock(theDatabaseConcurrentTransactionMutex);
      bool ok = m_current_parallel_transactions > 0;
      m_current_parallel_transactions--;
      NdbMutex_Unlock(theDatabaseConcurrentTransactionMutex);
      require(ok);
    }

    bool startNewTransactionAllowed(Uint32 &transactions, bool &count)
    {
      /* Runs on global database instance */
      if (m_max_parallel_transactions == 0)
      {
        return true; // 0 == No limit
      }
      NdbMutex_Lock(theDatabaseConcurrentTransactionMutex);
      transactions = m_current_parallel_transactions;
      if (m_current_parallel_transactions < m_max_parallel_transactions)
      {
        m_current_parallel_transactions++;
        NdbMutex_Unlock(theDatabaseConcurrentTransactionMutex);
        count = true;
        return true;
      }
      NdbMutex_Unlock(theDatabaseConcurrentTransactionMutex);
      return false;
    }

    bool startNewComplexQueryAllowed()
    {
      require(false); // Not supported yet
      NdbMutex_Lock(theDatabaseConcurrentTransactionMutex);
      if (m_current_parallel_complex_queries <
          m_max_parallel_complex_queries)
      {
        incParallelComplexQueries();
        NdbMutex_Unlock(theDatabaseConcurrentTransactionMutex);
        return true;
      }
      NdbMutex_Unlock(theDatabaseConcurrentTransactionMutex);
      return false;
    }
    void incParallelComplexQueries()
    {
      m_current_parallel_complex_queries++;
    }
    void decParallelComplexQueries()
    {
      NdbMutex_Lock(theDatabaseConcurrentTransactionMutex);
      require(m_current_parallel_complex_queries > 0);
      m_current_parallel_complex_queries--;
      NdbMutex_Unlock(theDatabaseConcurrentTransactionMutex);
    }
    inline bool equal(const DatabaseRecord & p) const
    {
      return (p.m_database_id == m_database_id);
    }
    Uint32 hashValue() const;
  };
  typedef Ptr64<DatabaseRecord> DatabaseRecordPtr;
  typedef RecordPool64<RWPool64<DatabaseRecord> > DatabaseRecord_pool;
  typedef DL64HashTable<DatabaseRecord_pool, DatabaseRecord> DatabaseRecord_hash;
  typedef DatabaseRecord_hash::Iterator DatabaseRecordIterator;
  DatabaseRecord_pool m_databaseRecordPool;
  DatabaseRecord_hash m_databaseRecordHash;
  RSS_AP_SNAPSHOT(m_databaseRecordPool);
  NDB_TICKS m_last_database_check_time;
  Uint32 m_max_database_id;
  bool m_rate_limit_supported;
  void set_rate_limit_supported();
  void send_queued_query(Signal*, QueueRecord*);
  void handleBackgroundRateQueues(Signal*, Uint32 databaseId);
  void handleBackgroundRateLimits(Signal*, Uint32 nextDatabaseId);
  void sendDATABASE_RATE_ORD(Signal *signal,
                             Uint32 databaseId,
                             Uint32 delay_ms);
  void sendRATE_OVERLOAD_REP(Signal *signal,
                             DatabaseRecord*);
  bool check_quota_exceeded(Signal*, DatabaseRecord*);
  void set_queueing_environment(Signal*, DatabaseRecord*, bool&);
  void sendQUOTA_OVERLOAD_REP(Signal*, DatabaseRecord*, bool);
  void set_api_reply_owed(ApiConnectRecordPtr);
  void check_dropped_queue_record(ApiConnectRecordPtr, const QueueRecord *);
  void db_abort_handling(Signal*,
                         ApiConnectRecordPtr,
                         Uint32,
                         Uint32,
                         int);
  void release_count_parallel_transactions(ApiConnectRecord*);
  bool getAllowStartTransaction(NodeId nodeId,
                                Uint32 table_single_user_mode,
                                bool is_committed_read,
                                ApiConnectRecord*,
                                DatabaseRecordPtr) const;
  void release_api_ref(Signal*, ApiConnectRecordPtr, Uint32);
  void release_api_ref(Signal*, ApiConnectRecordPtr, DatabaseRecordPtr, Uint32);
  void release_api_ref_if_unqueued(Signal*, ApiConnectRecordPtr, Uint32);
  void report_queue_flag_not_internal(Signal*, SectionHandle&);
  void check_drop_db_conf(Signal*, DatabaseRecordPtr);
  void release_database_record(Signal*, DatabaseRecordPtr);
  void send_drop_db_conf(Signal*, DatabaseRecordPtr, Uint32);

#if defined(VM_TRACE) || defined(ERROR_INSERT)
  Uint64 m_tot_queued_tckeyreq;
  Uint64 m_tot_send_queued_tckeyreq;
  Uint64 m_tot_queued_scan_tabreq;
  Uint64 m_tot_send_queued_scan_tabreq;
  Uint64 m_tot_queued_scan_nextreq;
  Uint64 m_tot_send_queued_scan_nextreq;
#endif
  void checkAbortAllTimeout(Signal* signal, Uint32 sleepTime);
  struct AbortAllRecord {
    AbortAllRecord()
        : clientRef(0), oldTimeOutValue(0), refuseCommits(false) {}
    Uint32 clientData;
    BlockReference clientRef;

    Uint32 oldTimeOutValue;

    /**
     * The whole cluster is stopping and is about to save its last global
     * checkpoint. A transaction that commits after it would be lost, so no
     * commit may start any more. Never reset, such a stop is not given up.
     */
    bool refuseCommits;
  };
  AbortAllRecord c_abortRec;

  bool validate_filter(Signal *);
  bool match_and_print(Signal *, ApiConnectRecordPtr);
  bool ndbinfo_write_trans(Ndbinfo::Row &, ApiConnectRecordPtr, bool);

#ifdef ERROR_INSERT
  bool testFragmentDrop(Signal *signal);
#endif

  /************************** API CONNECT RECORD ***********************/
  /* *******************************************************************/
  /* THE API CONNECT RECORD CONTAINS THE CONNECTION RECORD TO WHICH THE*/
  /* APPLICATION CONNECTS. THE APPLICATION CAN SEND ONE OPERATION AT A */
  /* TIME. IT CAN SEND A NEW OPERATION IMMEDIATELY AFTER SENDING THE   */
  /* PREVIOUS OPERATION. THEREBY SEVERAL OPERATIONS CAN BE ACTIVE IN   */
  /* ONE TRANSACTION WITHIN TC. THIS IS ACHIEVED BY USING THE API      */
  /* CONNECT RECORD. EACH ACTIVE OPERATION IS HANDLED BY THE TC        */
  /* CONNECT RECORD. AS SOON AS THE TC CONNECT RECORD HAS SENT THE     */
  /* REQUEST TO THE LQH IT IS READY TO RECEIVE NEW OPERATIONS. THE     */
  /* LQH CONNECT RECORD TAKES CARE OF WAITING FOR AN OPERATION TO      */
  /* COMPLETE. WHEN AN OPERATION HAS COMPLETED ON THE LQH CONNECT      */
  /* RECORD A NEW OPERATION CAN BE STARTED ON THIS LQH CONNECT RECORD. */
  /*******************************************************************>*/
  /*                                                                   */
  /*       API CONNECT RECORD ALIGNED TO BE 256 BYTES                  */
  /*******************************************************************>*/
  /************************** TC CONNECT RECORD ************************/
  /* *******************************************************************/
  /* TC CONNECT RECORD KEEPS ALL INFORMATION TO CARRY OUT A TRANSACTION*/
  /* THE TRANSACTION CONTROLLER ESTABLISHES CONNECTIONS TO DIFFERENT   */
  /* BLOCKS TO CARRY OUT THE TRANSACTION. THERE CAN BE SEVERAL RECORDS */
  /* PER ACTIVE TRANSACTION. THE TC CONNECT RECORD COOPERATES WITH THE */
  /* API CONNECT RECORD FOR COMMUNICATION WITH THE API AND WITH THE    */
  /* LQH CONNECT RECORD FOR COMMUNICATION WITH THE LQH'S INVOLVED IN   */
  /* THE TRANSACTION. TC CONNECT RECORD IS PERMANENTLY CONNECTED TO A  */
  /* RECORD IN DICT AND ONE IN DIH. IT CONTAINS A LIST OF ACTIVE LQH   */
  /* CONNECT RECORDS AND A LIST OF STARTED BUT NOT ACTIVE LQH CONNECT  */
  /* RECORDS. IT DOES ALSO CONTAIN A LIST OF ALL OPERATIONS THAT ARE   */
  /* EXECUTED WITH THE TC CONNECT RECORD.                              */
  /*******************************************************************>*/
  /*       TC_CONNECT RECORD ALIGNED TO BE 128 BYTES                   */
  /*******************************************************************>*/
  LocalTcConnectRecord_fifo::Head cfreeTcConnectFail;

  /* POINTER FOR THE LQH RECORD*/
  /* ************************ HOST RECORD ********************************* */
  /********************************************************/
  /* THIS RECORD CONTAINS ALIVE-STATUS ON ALL NODES IN THE*/
  /* SYSTEM                                               */
  /********************************************************/
  /*       THIS RECORD IS ALIGNED TO BE 8 BYTES.         */
  /********************************************************/
  /* ************************ TABLE RECORD ******************************** */
  /********************************************************/
  /* THIS RECORD CONTAINS THE CURRENT SCHEMA VERSION OF   */
  /* ALL TABLES IN THE SYSTEM.                            */
  /********************************************************/
  /*-------------------------------------------------------------------------*/
  /*       THE TC CONNECTION USED BY THIS SCAN.                              */
  /*-------------------------------------------------------------------------*/
  /*-------------------------------------------------------------------------*/
  /*	LENGTH READ FOR A PARTICULAR SCANNED OPERATION.			     */
  /*-------------------------------------------------------------------------*/
  /*-------------------------------------------------------------------------*/
  /*       REFERENCE TO THE SCAN RECORD FOR THIS SCAN PROCESS.               */
  /*-------------------------------------------------------------------------*/
  /* *********************************************************************** */
  /* ******$                           DATA BUFFER                   ******$ */
  /*                                                                         */
  /*       THIS BUFFER IS USED AS A GENERAL DATA STORAGE.                    */
  /* *********************************************************************** */
  /* *********************************************************************** */
  /* ******$                 ATTRIBUTE INFORMATION RECORD            ******$ */
  /*
    CAN CONTAIN ONE (1) ATTRINFO SIGNAL. ONE SIGNAL CONTAINS 24 ATTR.
    INFO WORDS. BUT 32 ELEMENTS ARE USED TO MAKE PLEX HAPPY.
    SOME OF THE ELEMENTS ARE USED TO THE FOLLOWING THINGS:
    DATA LENGTH IN THIS RECORD IS STORED IN THE ELEMENT INDEXED BY
    ZINBUF_DATA_LEN.
    NEXT FREE ATTRBUF IS POINTED OUT BY THE ELEMENT INDEXED BY
    PREVIOUS ATTRBUF IS POINTED OUT BY THE ELEMENT INDEXED BY ZINBUF_PREV
    (NOT USED YET).
    NEXT ATTRBUF IS POINTED OUT BY THE ELEMENT INDEXED BY ZINBUF_NEXT.
  */
  /* ********************************************************************** */
  /**************************************************************************/
  /*           GLOBAL CHECKPOINT INFORMATION RECORD                         */
  /*                                                                        */
  /*       THIS RECORD IS USED TO STORE THE GCP NUMBER AND A COUNTER        */
  /*                DURING THE COMPLETION PHASE OF THE TRANSACTION          */
  /**************************************************************************/
  /*                                                                        */
  /*       GCP RECORD ALIGNED TO BE 32 BYTES                                */
  /**************************************************************************/
  /**************************************************************************/
  /*                          TC_FAIL_RECORD                                */
  /*  THIS RECORD IS USED WHEN HANDLING TAKE OVER OF ANOTHER FAILED TC NODE.*/
  /**************************************************************************/
  TcFailRecord *tcFailRecord;
  TcFailRecordPtr tcNodeFailptr;
  /**************************************************************************/
  // Temporary variables that are not allowed to use for storage between
  // signals. They
  // can only be used in a signal to transfer values between subroutines.
  // In the long run
  // those variables should be removed and exchanged for stack
  // variable communication.
  /**************************************************************************/

  Uint32 c_gcp_ref;
  Uint32 c_gcp_data;

  Uint32 c_sttor_ref;

  Uint32 m_load_balancer_location;

  Uint32 m_low_latency_trans;

  Uint64 m_gcp_finished;
  Uint64 m_gcp_finished_prev;

  enum TransErrorLogLevel
  {
    /* No logging */
    TELL_NONE = 0x0000,

    /* When to log */

    /*   Always */
    TELL_ALL = 0x0001,

    /*   Only when there are deferred triggers in the transaction */
    TELL_DEFERRED = 0x0002,

    /* Space left for more 'filters' */
    TELL_CONTROL_MASK = 0x00FF,

    /* What to log */
    /*   Log details when one operation causes a transaction to abort */
    TELL_TC_ABORTS = 0x0100,

    /*   Log details when a transaction times out at TC */
    /*     Log timed out transaction details at TC incl ops */
    TELL_TC_TIMEOUTS_TRANS_OPS = 0x0200,
    /*     Also log timed out transaction operation details @ LDM */
    TELL_TC_TIMEOUTS_TRANS_OPS_LDM = 0x0400,

    /* All timeout logging options */
    TELL_TC_TIMEOUTS_MASK = 0x0600,

    /* 'Full logging' value */
    TELL_FULL = 0x0701
  };

#ifdef ERROR_INSERT
  // Used with ERROR_INSERT 8078 + 8079 to check API_FAILREQ handling
  Uint32 c_lastFailedApi;

  /**
   * ERROR_INSERT 8323 (testJoinAggNdbApi --only 27): an API scan close
   * that crosses the end of a join aggregation.
   *
   * c_crossedCloseScanPtrI is the join aggregation scan whose end
   * execJOIN_AGG_COMPLETE_CONF holds until the API's close of it
   * arrives, RNIL if none.  c_heldCloseConf is DBTC's answer to that
   * close, a pure EndOfData, held until the API's next request on the
   * same ApiConnectRecord; its apiConnectPtrI is RNIL if none is held.
   */
  Uint32 c_crossedCloseScanPtrI;
  struct HeldCloseConf {
    Uint32 apiConnectPtrI;
    BlockReference apiRef;
    Uint32 ndbapiConnect;
    Uint32 transid[2];
  };
  HeldCloseConf c_heldCloseConf;
#endif
  Uint32 m_deferred_enabled;
  Uint32 m_max_writes_per_trans;
  Uint32 c_trans_error_loglevel;
  Uint32 m_take_over_operations;
  // RONDB-1062: when false, ignore DBACC wait-for edges (no proactive deadlock
  // detection); only the timeout backstop resolves deadlocks.  Config:
  // EnableProactiveDeadlockDetection (default false; MTR enables it).
  bool c_proactive_deadlock_detect = false;
  bool m_disallow_dirty_writes = false;

  /**
   * Same-row serialization, see mustWaitToSend().
   *
   * c_row_key_hash: buckets of the writes and locked reads in flight of
   * all transactions of this DBTC instance, linked through
   * TcConnectRecord::m_row_key_next and m_row_key_prev. The key includes
   * the transaction, so other transactions only make a bucket longer.
   *
   * c_max_parallel_ops_per_trans: MaxParallelOperationsPerTransaction,
   * the operations of one transaction in flight at a time.
   *
   * The counters are in ndbinfo.counters: writes and locked reads that
   * waited for an earlier operation of the same row (a read and a write
   * only when the read has the higher savepoint), and operations that
   * waited for the limit.
   */
  static constexpr Uint32 ROW_KEY_HASH_SIZE = 16384;  // power of 2
  Uint32 c_row_key_hash[ROW_KEY_HASH_SIZE];
  Uint32 c_max_parallel_ops_per_trans = 1024;
  Uint64 c_same_row_wait_count = 0;
  Uint64 c_parallel_limit_wait_count = 0;

  bool m_dbinfo_full_apiconnectrecord;

  void dump_trans(ApiConnectRecordPtr transPtr);
  void dump_scan_state(ApiConnectRecordPtr scanTransPtr);
  bool hasOp(ApiConnectRecordPtr transPtr, Uint32 op);
  bool is_transaction_to_start(ApiConnectRecord*, Uint32);
  bool set_trans_user(ApiConnectRecord *regApiPtr,
                      bool to_start,
                      Uint32 user_id,
                      Uint32 user_id_version);
  bool abort_if_dirty_write(Signal *, ApiConnectRecordPtr, SectionHandle &,
                            Uint32 requestInfo);
  bool check_tckey_queueing(Signal *signal,
                            DatabaseRecordPtr &databaserRecordPtr,
                            SectionHandle &handle,
                            Uint32 Treqinfo,
                            ApiConnectRecordPtr apiConnecptr);
  void handle_queue_tckeyreq(Signal *signal,
                             SectionHandle &handle,
                             ApiConnectRecordPtr apiConnectptr,
                             DatabaseRecordPtr databaseRecordPtr,
                             Uint32 Treqinfo);
  void debug_db_no_queue(DatabaseRecordPtr databaseRecordPtr,
                         ApiConnectRecord *regApiPtr,
                         Uint32 Treqinfo,
                         Uint32 tableId,
                         TcConnectRecordPtr);
  bool queue_tckeyreq(Signal*,
                      SectionHandle*,
                      DatabaseRecordPtr,
                      ApiConnectRecordPtr);
  bool queue_scan_tabreq(Signal*,
                         SectionHandle*,
                         DatabaseRecordPtr,
                         ApiConnectRecordPtr);
  bool queue_scan_nextreq(Signal*,
                         SectionHandle*,
                         DatabaseRecordPtr,
                         ApiConnectRecordPtr);
  void insert_queue_record_tc(ApiConnectRecord*, QueueRecord*);
  void insert_queue_record_db(DatabaseRecord*, QueueRecord*);
  void release_queue_record_tc(Signal *signal,
                               ApiConnectRecordPtr,
                               Uint32 & loop_count);
  bool get_next_queue_record(DatabaseRecordPtr,
                             QueueRecord**,
                             NDB_TICKS);
  void remove_first_queue_record_from_tc(ApiConnectRecord*,
                                         QueueRecord*);
  void remove_queue_record_from_db(DatabaseRecord*, QueueRecord*);
  void release_queue_record(QueueRecord*);

//#define DEBUG_QUERY_THREAD_USAGE
#ifdef DEBUG_QUERY_THREAD_USAGE
  Uint64 c_qt_used_dirty_flag;
  Uint64 c_qt_used_locked_read;
  Uint64 c_qt_used_locked_read_take_over;

  Uint64 c_no_qt_no_read_flag;
  Uint64 c_no_qt_disk_flag;
  Uint64 c_no_qt_util_flag;
  Uint64 c_no_qt_no_exec_flag;
  Uint64 c_no_qt_exec_count;
  Uint64 c_no_qt_wrong_version;

  Uint64 c_last_qt_used_dirty_flag;
  Uint64 c_last_qt_used_locked_read;
  Uint64 c_last_qt_used_locked_read_take_over;

  Uint64 c_last_no_qt_no_read_flag;
  Uint64 c_last_no_qt_disk_flag;
  Uint64 c_last_no_qt_util_flag;
  Uint64 c_last_no_qt_no_exec_flag;
  Uint64 c_last_no_qt_exec_count;
  Uint64 c_last_no_qt_wrong_version;
  void query_thread_usage(Signal*);
#endif
  void send_commit_loop(Signal *signal,
                        ApiConnectRecordPtr const apiConnectptr,
                        Uint32 tcConnectPtrI,
                        Uint32 line);
  void send_complete_loop(Signal *signal,
                          ApiConnectRecordPtr const apiConnectptr,
                          Uint32 tcConnectPtrI,
                          Uint32 line);
  void send_to_abort_handling(Signal *signal,
                              ApiConnectRecordPtr const apiConnectptr,
                              Uint32 tcConnectPtrI,
                              Uint32 line);
  void check_to_abort_handling(Signal *signal,
                               ApiConnectRecordPtr const apiConnectptr,
                               Uint32 tcConnectPtrI,
                               Uint32 line);
  void send_to_commit_handling(Signal *signal,
                               ApiConnectRecordPtr const apiConnectptr,
                               Uint32 tcConnectPtrI,
                               Uint32 line);
  void check_to_commit_handling(Signal *signal,
                                ApiConnectRecordPtr const apiConnectptr,
                                Uint32 tcConnectPtrI,
                                Uint32 line);
  void send_to_complete_handling(Signal *signal,
                                 ApiConnectRecordPtr const apiConnectptr,
                                 Uint32 tcConnectPtrI,
                                 Uint32 line);
  void check_to_complete_handling(Signal *signal,
                                  ApiConnectRecordPtr const apiConnectptr,
                                  Uint32 tcConnectPtrI,
                                  Uint32 line);
  void send_abort_break(Signal *signal,
                        ApiConnectRecordPtr const apiConnectptr,
                        Uint32 tcConnectPtrI,
                        Uint32 line);

  void check_finished_abort_handling(Signal *signal,
                                     ApiConnectRecordPtr apiConnectptr);
  void check_finished_commit_handling(Signal *signal,
                                      ApiConnectRecordPtr apiConnectptr);
  void check_finished_complete_handling(Signal *signal,
                                        ApiConnectRecordPtr apiConnectptr);
  void init_finish_processing(ApiConnectRecord *apiConnectPtrP);
  void sendLQH_TRANSREQ(Signal*, Uint32 failedNodeId);
  void send_setupFailData(Signal *signal,
                          Uint32 apiConnectPtrI,
                          Uint32 tcConnectPtrI,
                          Uint32 type);
  void init_setupFailData(Signal *signal,
                          ApiConnectRecordPtr const apiConnectptr,
                          Uint32 type);
  void checkFailData_abort(Signal *signal,
                           ApiConnectRecordPtr apiConnectptr);
  void checkFailData_commit(Signal *signal,
                            ApiConnectRecordPtr apiConnectptr);
  void checkFailData_complete(Signal *signal,
                              ApiConnectRecordPtr apiConnectptr);

  void printCrashApiConnectrec(ApiConnectRecordPtr apiConnectptr);

  bool is_ttl_table(TableRecord* tabptr) {
    ndbrequire(tabptr != nullptr);
    return (tabptr->m_ttl_sec != RNIL &&
            tabptr->m_ttl_col_no != RNIL);
  }
  bool is_ttl_table(Uint32 table_id) {
    ndbrequire(table_id != RNIL);
    TableRecordPtr tmp_tabPtr;
    tmp_tabPtr.i = table_id;
    ptrCheckGuard(tmp_tabPtr, ctabrecFilesize, tableRecord);
    return is_ttl_table(tmp_tabPtr.p);
  }

public:
  DistributionHandler m_distribution_handle;

  /**
   * RONDB-1124: the fragment scans a pushed query may run at once, counted
   * over all its DBSPJ requests. 'hint' is the number the API named, or 0
   * for the data nodes' own number. Also called by the DBSPJ instance of
   * this thread, for a query that starts with a key lookup and so never
   * passes a scan in DBTC.
   */
  Uint32 parallelScansBudget(Uint32 hint) const;

private:
  /* NumCPUs of this data node's configuration, 0 when not set. */
  Uint32 c_numCpus;
  /* This node's parallel scans number as THRMAN last sent it
   * (UPD_QUERY_DIST_ORD), 0 before the first. */
  Uint32 c_nodeParallelScans;
  /* Whether every data node that is up can take a share of parallel scans
   * with its SCAN_FRAGREQ (ndbd_support_parallel_scans). */
  bool allNodesSupportParallelScans() const;
  /* Take the budget of a scan that asked for parallel scans, and decide
   * whether its root fragments go into fewer DBSPJ requests. */
  void startParallelScans(ScanRecordPtr scanptr, Uint32 fragCount);

public:

  static size_t getTableRecordSize()
  {
    return sizeof(struct TableRecord) + sizeof(struct TcIndexData);
  }
  static size_t getTriggerRecordSize()
  {
    return sizeof(struct TcDefinedTriggerData);
  }
  static Uint64 getTransactionMemoryNeed(
      const Uint32 dbtc_instance_count,
      const ndb_mgm_configuration_iterator * mgm_cfg);
};

inline void Dbtc::checkPoolShrinkNeed(const Uint32 pool_index,
                                      const TransientFastSlotPool &pool) {
#if defined(VM_TRACE) || defined(ERROR_INSERT)
  ndbrequire(pool_index < c_transient_pool_count);
  ndbrequire(c_transient_pools[pool_index] == &pool);
#endif
  if (pool.may_shrink()) {
    sendPoolShrink(pool_index);
  }
}

inline
void
Dbtc::send_commit_loop(Signal *signal,
                       ApiConnectRecordPtr const apiConnectptr,
                       Uint32 tcConnectPtrI,
                       Uint32 line)
{
  /**
   * Make sure that we don't complete the transaction while we have
   * an outstanding signal.
   * Reset timer to avoid time-out in real-time break.
   */
  apiConnectptr.p->counter++;
  setApiConTimer(apiConnectptr, ctcTimer, line);
  signal->theData[0] = TcContinueB::ZSEND_COMMIT_LOOP;
  signal->theData[1] = apiConnectptr.i;
  signal->theData[2] = tcConnectPtrI;
  sendSignal(cownref, GSN_CONTINUEB, signal, 3, JBB);
  return;
}

inline
void
Dbtc::send_complete_loop(Signal *signal,
                         ApiConnectRecordPtr const apiConnectptr,
                         Uint32 tcConnectPtrI,
                         Uint32 line)
{
  /**
   * Make sure that we don't complete the transaction while we have
   * an outstanding signal.
   * Reset timer to avoid time-out in real-time break.
   */
  apiConnectptr.p->counter++;
  setApiConTimer(apiConnectptr, ctcTimer, line);
  signal->theData[0] = TcContinueB::ZSEND_COMPLETE_LOOP;
  signal->theData[1] = apiConnectptr.i;
  signal->theData[2] = tcConnectPtrI;
  sendSignal(cownref, GSN_CONTINUEB, signal, 3, JBB);
  return;
}

inline
void
Dbtc::send_to_abort_handling(Signal *signal,
                             ApiConnectRecordPtr const apiConnectptr,
                             Uint32 tcConnectPtrI,
                             Uint32 line)
{
  /**
   * Make sure that we don't complete the transaction while we have
   * an outstanding signal.
   */
  apiConnectptr.p->finish_trans_counter++;
  setApiConTimer(apiConnectptr, ctcTimer, line);
  signal->theData[0] = TcContinueB::ZSEND_TO_ABORT_HANDLING;
  signal->theData[1] = apiConnectptr.i;
  signal->theData[2] = tcConnectPtrI;
  sendSignal(cownref, GSN_CONTINUEB, signal, 3, JBB);
  return;
}

inline
void
Dbtc::check_to_abort_handling(Signal *signal,
                              ApiConnectRecordPtr const apiConnectptr,
                              Uint32 tcConnectPtrI,
                              Uint32 line)
{
  /**
   * Make sure that we don't complete the transaction while we have
   * an outstanding signal.
   */
  apiConnectptr.p->finish_trans_counter++;
  setApiConTimer(apiConnectptr, ctcTimer, line);
  signal->theData[0] = TcContinueB::ZCHECK_TO_ABORT_HANDLING;
  signal->theData[1] = apiConnectptr.i;
  signal->theData[2] = tcConnectPtrI;
  sendSignal(cownref, GSN_CONTINUEB, signal, 3, JBB);
  return;
}

inline
void
Dbtc::send_to_commit_handling(Signal *signal,
                              ApiConnectRecordPtr const apiConnectptr,
                              Uint32 tcConnectPtrI,
                              Uint32 line)
{
  /**
   * Make sure that we don't complete the transaction while we have
   * an outstanding signal.
   */
  apiConnectptr.p->finish_trans_counter++;
  setApiConTimer(apiConnectptr, ctcTimer, line);
  signal->theData[0] = TcContinueB::ZSEND_TO_COMMIT_HANDLING;
  signal->theData[1] = apiConnectptr.i;
  signal->theData[2] = tcConnectPtrI;
  sendSignal(cownref, GSN_CONTINUEB, signal, 3, JBB);
  return;
}

inline
void
Dbtc::check_to_commit_handling(Signal *signal,
                               ApiConnectRecordPtr const apiConnectptr,
                               Uint32 tcConnectPtrI,
                               Uint32 line)
{
  /**
   * Make sure that we don't complete the transaction while we have
   * an outstanding signal.
   */
  apiConnectptr.p->finish_trans_counter++;
  setApiConTimer(apiConnectptr, ctcTimer, line);
  signal->theData[0] = TcContinueB::ZCHECK_TO_COMMIT_HANDLING;
  signal->theData[1] = apiConnectptr.i;
  signal->theData[2] = tcConnectPtrI;
  sendSignal(cownref, GSN_CONTINUEB, signal, 3, JBB);
  return;
}

inline
void
Dbtc::send_to_complete_handling(Signal *signal,
                                ApiConnectRecordPtr const apiConnectptr,
                                Uint32 tcConnectPtrI,
                                Uint32 line)
{
  /**
   * Make sure that we don't complete the transaction while we have
   * an outstanding signal.
   * Reset timer to avoid time-out in real-time break.
   */
  apiConnectptr.p->finish_trans_counter++;
  setApiConTimer(apiConnectptr, ctcTimer, line);
  signal->theData[0] = TcContinueB::ZSEND_TO_COMPLETE_HANDLING;
  signal->theData[1] = apiConnectptr.i;
  signal->theData[2] = tcConnectPtrI;
  sendSignal(cownref, GSN_CONTINUEB, signal, 3, JBB);
  return;
}

inline
void
Dbtc::check_to_complete_handling(Signal *signal,
                                 ApiConnectRecordPtr const apiConnectptr,
                                 Uint32 tcConnectPtrI,
                                 Uint32 line)
{
  /**
   * Make sure that we don't complete the transaction while we have
   * an outstanding signal.
   */
  apiConnectptr.p->finish_trans_counter++;
  setApiConTimer(apiConnectptr, ctcTimer, line);
  signal->theData[0] = TcContinueB::ZCHECK_TO_COMPLETE_HANDLING;
  signal->theData[1] = apiConnectptr.i;
  signal->theData[2] = tcConnectPtrI;
  sendSignal(cownref, GSN_CONTINUEB, signal, 3, JBB);
  return;
}

inline
void
Dbtc::send_abort_break(Signal* signal,
                       ApiConnectRecordPtr const apiConnectptr,
                       Uint32 tcConnectPtrI,
                       Uint32 line)
{
  /*---------------------------------------------------------------------
   * Reset timer to avoid time-out in real-time break.
   * Increase counter to ensure that we don't think that all ABORTED have
   * been received before all have been sent.
   *---------------------------------------------------------------------*/
  apiConnectptr.p->counter++;
  setApiConTimer(apiConnectptr, ctcTimer, line);
  signal->theData[0] = TcContinueB::ZABORT_BREAK;
  signal->theData[1] = apiConnectptr.i;
  signal->theData[2] = tcConnectPtrI;
  sendSignal(cownref, GSN_CONTINUEB, signal, 3, JBB);
  return;
}

#ifdef DBTC_MAIN
void Dbtc::setApiConTimer(ApiConnectRecordPtr apiConPtr, Uint32 value, Uint32 line)
  {
    const Uint32 apiConTimer = apiConPtr.p->m_apiConTimer;
    ApiConTimersPtr apiConTimers;
    ndbrequire(apiConTimer != RNIL);
    apiConTimers.i = apiConTimer >> ApiConTimers::INDEX_BITS;
    c_apiConTimersPool.getPtr(apiConTimers);
    const Uint32 timer_index = apiConTimer & ApiConTimers::INDEX_MASK;
    ndbassert(timer_index < apiConTimers.p->m_top);
    ndbassert(apiConTimers.p->m_count > 0);
    ndbassert(apiConTimers.p->m_entries[timer_index].m_apiConnectRecord ==
                apiConPtr.i);

    apiConTimers.p->m_entries[timer_index].m_timer = value;
    apiConPtr.p->m_apiConTimer_line = line;
  }


#endif

#undef JAM_FILE_ID

#endif
