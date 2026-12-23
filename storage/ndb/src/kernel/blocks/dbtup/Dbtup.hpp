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

#ifndef DBTUP_H
#define DBTUP_H

#include <ndb_limits.h>
#include <NdbTick.h>
#include <portlib/ndb_prefetch.h>
#include <trigger_definitions.h>
#include <AttributeDescriptor.hpp>
#include <AttributeHeader.hpp>
#include <Bitmask.hpp>
#include <DynArr256.hpp>
#include <EventLogger.hpp>
#include <SimulatedBlock.hpp>
#include <cstring>
#include <pc.hpp>
#include <signaldata/AlterTab.hpp>
#include <signaldata/BuildIndxImpl.hpp>
#include <signaldata/CreateTrig.hpp>
#include <signaldata/CreateTrigImpl.hpp>
#include <signaldata/DropTrig.hpp>
#include <signaldata/DropTrigImpl.hpp>
#include <signaldata/TrigAttrInfo.hpp>
#include <signaldata/TupCommit.hpp>
#include <signaldata/TupKey.hpp>
#include "../backup/BackupFormat.hpp"
#include "../dbacc/Dbacc.hpp"
#include "../pgman.hpp"
#include "../tsman.hpp"
#include "../suma/Suma.hpp"
#include "AttributeOffset.hpp"
#include "TransientPool.hpp"
#include "TransientSlotPool.hpp"
#include "Undo_buffer.hpp"
#include "my_config.h"
#include "tuppage.hpp"
#include "util/ndb_math.h"
#include "util/require.h"

#define JAM_FILE_ID 414

typedef Bitmask<MAXNROFATTRIBUTESINWORDS> AttributeMask;

#ifdef VM_TRACE
inline const char *dbgmask(const Bitmask<MAXNROFATTRIBUTESINWORDS> &bm) {
  static int i = 0;
  static char buf[5][200];
  bm.getText(buf[i % 5]);
  return buf[i++ % 5];
}
inline const char *dbgmask(const Uint32 bm[2]) {
  static int i = 0;
  static char buf[5][200];
  sprintf(buf[i % 5], "%08x%08x", bm[1], bm[0]);
  return buf[i++ % 5];
}
#endif

/**
 * Hugo row check, see Dbtup::hugo_row_check(). Compiled only into debug
 * and error insert builds, and off until DUMP 2384 <tableId>
 * (TupHugoRowCheck) names the table to check.
 */
#if defined(VM_TRACE) || defined(ERROR_INSERT)
#define DBTUP_HUGO_ROW_CHECK
#include <atomic>
/* Table id to check, RNIL when off. One value per data node process. */
extern std::atomic<Uint32> g_dbtup_hugo_row_check_table;
#endif

#define ZWORDS_ON_PAGE 8192 /* NUMBER OF WORDS ON A PAGE.      */
#define ZMIN_PAGE_LIMIT_TUPKEYREQ 5
#define ZTUP_VERSION_BITS 15
#define ZTUP_VERSION_MASK ((1 << ZTUP_VERSION_BITS) - 1)
#define MAX_FREE_LIST 5

inline Uint32 *ALIGN_WORD(void *ptr) {
  return (Uint32 *)(((UintPtr(ptr) + 3) >> 2) << 2);
}

inline const Uint32 *ALIGN_WORD(const void *ptr) {
  return (Uint32 *)(((UintPtr(ptr) + 3) >> 2) << 2);
}

// Visible to all TUs that include Dbtup.hpp because it is referenced by
// the inline readSingleAttribute fast path below.
#define ZATTRIBUTE_ID_ERROR 879

#ifdef DBTUP_C

/*
2.2 LOCAL SYMBOLS
-----------------
*/
/* ---------------------------------------------------------------- */
/*       S I Z E              O F               R E C O R D S       */
/* ---------------------------------------------------------------- */
#define ZNO_OF_CONCURRENT_OPEN_OP 40  /* NUMBER OF CONCURRENT OPENS      */
#define ZNO_OF_CONCURRENT_WRITE_OP 80 /* NUMBER OF CONCURRENT DISK WRITES*/
#define ZNO_OF_FRAGOPREC 20           /* NUMBER OF CONCURRENT ADD FRAG.  */
#define TOT_PAGE_RECORD_SPACE 262144  /* SIZE OF PAGE RECORD FILE.       */
#define ZNO_OF_PAGE TOT_PAGE_RECORD_SPACE / ZWORDS_ON_PAGE
#define ZNO_OF_PAGE_RANGE_REC 128 /* SIZE OF PAGE RANGE FILE         */
// Trigger constants
#define ZDEFAULT_MAX_NO_TRIGGERS_PER_TABLE 16

/* ---------------------------------------------------------------- */
/* A ATTRIBUTE MAY BE NULL, DYNAMIC OR NORMAL. A NORMAL ATTRIBUTE   */
/* IS A ATTRIBUTE THAT IS NOT NULL OR DYNAMIC. A NULL ATTRIBUTE     */
/* MAY HAVE NO VALUE. A DYNAMIC ATTRIBUTE IS A NULL ATTRIBUTE THAT  */
/* DOES NOT HAVE TO BE A MEMBER OF EVERY TUPLE I A CERTAIN TABLE.   */
/* ---------------------------------------------------------------- */
/**
 * #defines moved into include/kernel/Interpreter.hpp
 */
#define ZINSERT_DELETE 0
#define ZUPDATE_ALL 8
/* ---------------------------------------------------------------- */
/* THE MINIMUM SIZE OF AN 'EMPTY' TUPLE HEADER IN R-WORDS           */
/* ---------------------------------------------------------------- */
/* THE TUPLE HEADER FIELD 'SIZE OF NULL ATTR. FIELD' SPECIFYES    */
/* THE SIZE OF THE TUPLE HEADER FIELD 'NULL ATTR. FIELD'.         */
/* THE TUPLE HEADER FIELD 'TYPE' SPECIFYES THE TYPE OF THE TUPLE  */
/* HEADER.                                                        */
/* TUPLE ATTRIBUTE INDEX CLUSTERS, ATTRIBUTE */
/* CLUSTERS AND A DYNAMIC ATTRIBUTE HEADER.  */
/* IT MAY ALSO CONTAIN SHORT ATTRIBUTES AND  */
/* POINTERS TO LONG ATTRIBUTE HEADERS.       */
/* TUPLE ATTRIBUTE INDEX CLUSTERS, ATTRIBUTE */
/* CLUSTERS AND A DYNAMIC ATTRIBUTE HEADER.  */

/* DATA STRUCTURE TYPES */
/* WHEN ATTRIBUTE INFO IS SENT WITH A ATTRINFO-SIGNAL THE         */
/* VARIABLE TYPE IS SPECIFIED. THIS MUST BE DONE TO BE ABLE TO    */
/* NOW HOW MUCH DATA OF A ATTRIBUTE TO READ FROM ATTRINFO.        */

/* WHEN A REQUEST CAN NOT BE EXECUTED BECAUSE OF A ERROR THE      */
/* ERROR MUST BE IDENTIFYED BY MEANS OF A ERROR CODE AND SENT TO  */
/* THE REQUESTER.                                                 */
#define ZGET_OPREC_ERROR 804  // TUP_SEIZEREF

#define ZEXIST_FRAG_ERROR 816          // Add fragment
#define ZFULL_FRAGRECORD_ERROR 817     // Add fragment
#define ZNO_FREE_PAGE_RANGE_ERROR 818  // Add fragment
#define ZNOFREE_FRAGOP_ERROR 830       // Add fragment
#define ZTOO_LARGE_TUPLE_ERROR 851     // Add fragment
#define ZNO_FREE_TAB_ENTRY_ERROR 852   // Add fragment
#define ZINVALID_LONG_LONG_STRING 853
#define ZCALC_OVERFLOW_ERROR 854
#define ZCONVERT_LONG_LONG_TO_STRING_ERROR 855
#define ZNO_PAGES_ALLOCATED_ERROR 881  // Add fragment

#define ZGET_REALPID_ERROR 809
#define ZNOT_IMPLEMENTED_ERROR 812
#define ZSEIZE_ATTRINBUFREC_ERROR 805
#define ZTOO_MUCH_ATTRINFO_ERROR 823
#define ZMEM_NOTABDESCR_ERROR 826
#define ZMEM_NOMEM_ERROR 827
#define ZAI_INCONSISTENCY_ERROR 829
#define ZNO_ILLEGAL_NULL_ATTR 839
#define ZNOT_NULL_ATTR 840
#define ZAPPEND_ON_FIXED_SIZE_COLUMN_ERROR 841
#define ZWRITE_SIZE_TOO_BIG_ERROR 842
#define ZAPPEND_NULL_ERROR 843
#define ZLOAD_MEM_TOO_BIG_ERROR 844
#define ZVALUE_OVERFLOW_OUTPUT_REGISTER 845
#define ZINPUT_OUTPUT_INDEX_ERROR 846
#define ZANY_VALUE_OPERATION_ERROR 847
#define ZLOG_BUFFER_OVERFLOW_ERROR 848
#define ZLONG_LONG_STRING_TOO_LONG 849
#define ZBAD_DEFAULT_VALUE_LEN 850
#define ZNO_INSTRUCTION_ERROR 871
#define ZREAD_LENGTH_ERROR 872
#define ZPARTIAL_READ_ERROR 875
#define ZOUTSIDE_OF_PROGRAM_ERROR 876
#define ZMEMORY_OFFSET_ERROR 877
#define ZREGISTER_INIT_ERROR 878
#define ZTRY_TO_READ_TOO_MUCH_ERROR 880
#define ZTOTAL_LEN_ERROR 882
#define ZAPPEND_COLUMN_ERROR 883
#define ZSTACK_OVERFLOW_ERROR 884
#define ZSTACK_UNDERFLOW_ERROR 885
#define ZTOO_MANY_INSTRUCTIONS_ERROR 886
#define ZDIV_BY_ZERO_ERROR 887
#define ZTRY_TO_UPDATE_ERROR 888
#define ZCALL_ERROR 890
#define ZSHIFT_OPERAND_ERROR 891
#define ZUNSUPPORTED_BRANCH 892
#define ZBACKWARD_JUMP_NOT_ALLOWED 893

#define ZSTORED_TOO_MUCH_ATTRINFO_ERROR 874

#define ZDYNAMIC_STORED_DISK_ERROR 801
#define ZREAD_ONLY_CONSTRAINT_VIOLATION 893
#define ZVAR_SIZED_NOT_SUPPORTED 894
#define ZINCONSISTENT_NULL_ATTRIBUTE_COUNT 895
#define ZTUPLE_CORRUPTED_ERROR 896
#define ZTRY_UPDATE_PRIMARY_KEY 897
#define ZMUST_BE_ABORTED_ERROR 898
#define ZTUPLE_DELETED_ERROR 626
#define ZTUPLE_NOT_YET_COMMITTED_ERROR 627
#define ZINSERT_ERROR 630
#define ZOP_AFTER_REFRESH_ERROR 920
#define ZNO_COPY_TUPLE_MEMORY_ERROR 921
#define ZNO_UNDO_BUFFER_MEMORY_ERROR 923
#define ZOUT_OF_STORED_PROC_MEMORY_ERROR 924
#define ZOP_DISK_WITH_FLAG_NOT_SET 927
#define ZTOO_MANY_ROW_VERSIONS_ERROR 947

#define ZINVALID_CHAR_FORMAT 744
#define ZROWID_ALLOCATED 899
#define ZINVALID_ALTER_TAB 741

#define ZTOO_MANY_BITS_ERROR 791

#define ZDISK_QUOTA_OVERFLOW_ERROR 929
#define ZNO_SUCH_BINARY_SEARCH_METHOD 933
#define ZWRONG_INPUT_TO_BINARY_SEARCH 934
#define ZNO_SUCH_NUMBER_SIZE_SUPPORTED 935
#define ZNO_SUCH_SEARCH_INTERVAL_METHOD 936
#define ZINCONSISTENCY_INPUT_PARAM 937
#define ZTOO_MUCH_INPUT_PARAM 938
#define ZWRONG_INPUT_PARAM_COLUMN 939

/*
 * Ring Buffer related
 */
#define ZRING_BUFFER_DIRECT_WRITE_ERROR 940

#define ZTOO_LARGE_VAR_SIZE_PART 941
#define ZTOO_LARGE_DISK_VAR_SIZE_PART 943
#define ZTOO_LARGE_FIXED_SIZE_PART 944
#define ZINTERPRETER_INPUT_NOT_DEFINED 945
#define ZINTERPRETER_OUTPUT_NOT_DEFINED 946
#define MAX_INPUT_PARAMS 16

/*
 * PA related
 * Aggregation interpreter errors start from 1860
 */
#define ZAGG_MATH_OVERFLOW 1860
#define ZAGG_COL_TYPE_UNSUPPORTED 1861
#define ZAGG_DECIMAL_PARSE_OVERFLOW 1862
#define ZAGG_DECIMAL_PARSE_ERROR 1863
#define ZAGG_DECIMAL_CONV_OVERFLOW 1864
#define ZAGG_DECIMAL_CONV_ERROR 1865
#define ZAGG_LOAD_COL_WRONG_TYPE 1866
#define ZAGG_LOAD_CONST_WRONG_TYPE 1867
#define ZAGG_WRONG_OPERATION 1868
#define ZAGG_OTHER_ERROR 1869
#define ZAGG_ALLOC_MEM_FAILED 1870
#define ZAGG_VS_TOO_BIG_RESULT 1871
#define ZAGG_EMBEDDED_INTERP_ERROR 1872
/* A group whose resident part (its GROUP BY key and aggregate slots)
 * does not fit one query memory chunk (AggInterpreterBase::
 * allocGroupData): permanent, unlike ZAGG_ALLOC_MEM_FAILED. */
#define ZAGG_GROUP_TOO_LARGE 1873

/* SOME WORD POSITIONS OF FIELDS IN SOME HEADERS */

#define ZTH_MM_FREE 3                     /* PAGE STATE, TUPLE HEADER PAGE WITH FREE AREA      */
#define ZTH_MM_FULL 4                     /* PAGE STATE, TUPLE HEADER PAGE WHICH IS FULL       */
#endif

#define ZAD_SIZE 2                        /* TOTAL SIZE OF ATTR DESCRIPTOR     */

          /* ATTRIBUTE OPERATION CONSTANTS */
#define ZLEAF 1
#define ZNON_LEAF 2

#ifdef DBTUP_C
          /* RETURN POINTS. */
          /* RESTART PHASES */
#define ZSTARTPHASE1 1
#define ZSTARTPHASE2 2
#define ZSTARTPHASE3 3
#define ZSTARTPHASE4 4
#define ZSTARTPHASE6 6

#define ZADDFRAG 0

//------------------------------------------------------------
// TUP_CONTINUEB codes
//------------------------------------------------------------
#define ZINITIALISE_RECORDS 6
#define ZREL_FRAG 7
#define ZREPORT_MEMORY_USAGE 8
#define ZBUILD_INDEX 9
#define ZTUP_SCAN 10
#define ZFREE_EXTENT 11
#define ZUNMAP_PAGES 12
#define ZFREE_VAR_PAGES 13
#define ZFREE_PAGES 14
#define ZREBUILD_FREE_PAGE_LIST 15
#define ZDISK_RESTART_UNDO 16
#define ZTUP_SHRINK_TRANSIENT_POOLS 17
#define ZTUP_TRANSIENT_POOL_STAT 18
#define ZTUP_REPORT_COMMIT_PERFORMED 19

#define ZSCAN_PROCEDURE 0
#define ZCOPY_PROCEDURE 2
#define ZSTORED_PROCEDURE_DELETE 3
#define ZSTORED_PROCEDURE_FREE 0xffff
#define ZMIN_PAGE_LIMIT_TUP_COMMITREQ 2

#define ZSKIP_TUX_TRIGGERS 0x1  // flag for TUP_ABORTREQ
#define ZABORT_DEALLOC 0x2      // flag for TUP_ABORTREQ

#endif

class Dbtux;
class AggInterpreterBase;
class AggInterpreter;
class JoinAggInterpreter;
struct Register;

class Dbtup : public SimulatedBlock {
  friend class DbtupProxy;
  friend class Suma;
  friend class AggInterpreterBase;
  friend class AggInterpreter;
  friend class JoinAggInterpreter;
  friend class VecSearchInterpreter;

 public:
  struct KeyReqStruct;
  friend struct KeyReqStruct;  // CC
  typedef bool (*ReadFunction)(Uint8 *, KeyReqStruct *, AttributeHeader *,
                               Uint64);
  typedef bool (*UpdateFunction)(Uint32 *, KeyReqStruct *, Uint64);
  void prepare_scan_ctx(Uint32 scanPtrI) override;

 private:
  typedef Tup_fixsize_page Fix_page;
  typedef Tup_varsize_page Var_page;

 public:
  // Forward declarations so the hot-pointer group below can live at a low
  // offset within Dbtup and be reached with a single immediate-offset ldr
  // (offsets must be < 0x8000 for scaled 8-byte loads); the full definitions
  // follow later in this header. Access must match the definitions (public).
  struct Fragrecord;
  struct Tablerec;

  typedef Ptr64<Fragrecord> FragrecordPtr;
  typedef Ptr<Tablerec> TablerecPtr;

 private:
  Uint32 m_acc_block;
  Uint32 m_tup_block;
  Uint32 m_lqh_block;
  Uint32 m_tux_block;
  Uint32 m_backup_block;

  /*
   * Hot-pointer group consumed together on every TUP operation entry
   * (readTablePk path: c_page_map_pool_ptr used by getRealpid;
   * prepare_fragptr/prepare_tabptr passed to tuxReadPk). alignas(64) aligns
   * the group to a cache-line boundary; all three pointers fit within the
   * first 40 bytes of the 64-byte line (one fetch covers everything). Placed
   * near the top of Dbtup so the offset stays within the scaled-immediate
   * range for ldr, avoiding a precomputed base-add at every call site.
   */
 public:
  alignas(64) DynArr256Pool *c_page_map_pool_ptr;

 private:
  FragrecordPtr prepare_fragptr;
  TablerecPtr prepare_tabptr;

 public:
  bool m_is_query_block;
  bool m_is_in_query_thread;
  /**
   * m_ldm_instance_used is set when executing as a query thread.
   * It points to the owning LDM thread to enable quick retrieval
   * of operation records from the owning LDM thread.
   */
  Dbtup *m_ldm_instance_used;

  class Dblqh *c_lqh;
  class Backup *c_backup;
  Tsman* c_tsman;
  Lgman* c_lgman;
  Pgman* c_pgman;
  /* RONDB-1062 deadlock discovery: full-table ScanOp index -> LQH scan record
   * index (ScanOp::m_userPtr).  Called cross-instance from DBACC. */
  bool get_scan_lqh_ptr(Uint32 scanPtrI, Uint32& lqhScanPtr);
  Dbacc* c_acc;
  Dbtux* c_tux;
  Suma* c_suma;

  enum CallbackIndex {
    // lgman
    DROP_TABLE_LOG_BUFFER_CALLBACK = 1,
    NR_DELETE_LOG_BUFFER_CALLBACK = 2,
    DISK_PAGE_LOG_BUFFER_CALLBACK = 3,
    COUNT_CALLBACKS = 4
  };
  CallbackEntry m_callbackEntry[COUNT_CALLBACKS];
  CallbackTable m_callbackTable;

  enum TransState {
    TRANS_IDLE = 0,
    TRANS_STARTED = 1,
    TRANS_NOT_USED_STATE = 2,  // No longer used.
    TRANS_ERROR_WAIT_STORED_PROCREQ = 3,
    TRANS_ERROR_WAIT_TUPKEYREQ = 4,
    TRANS_TOO_MUCH_AI = 5,
    TRANS_DISCONNECTED = 6
  };

  enum TupleState {
    TUPLE_PREPARED = 1,
    TUPLE_ALREADY_ABORTED = 2,
    TUPLE_TO_BE_COMMITTED = 3
  };

  enum State {
    NOT_INITIALIZED = 0,
    IDLE = 17,
    ACTIVE = 18,
    SYSTEM_RESTART = 19,
    DEFINED = 34,
    NOT_DEFINED = 37,
    NORMAL_PAGE = 40,
    DEFINING = 65,
    DROPPING = 68
  };

struct Fragoperrec {
  Uint64 minRows;
  Uint64 maxRows;
  Uint64 fragPointer;
  Uint32 nextFragoprec;
  Uint32 lqhPtrFrag;
  Uint32 fragidFrag;
  Uint32 tableidFrag;
  Uint32 attributeCount;
  Uint32 charsetIndex;
  Uint32 m_null_bits[2];
  Uint32 m_extra_row_gci_bits;
  Uint32 m_extra_row_author_bits;
  union {
    BlockReference lqhBlockrefFrag;
    Uint32 m_senderRef;
  };
  Uint32 m_senderData;
  Uint32 m_restoredLcpId;
  Uint32 m_restoredLocalLcpId;
  Uint32 m_maxGciCompleted;
  bool inUse;
  bool definingFragment;
};
  typedef Ptr<Fragoperrec> FragoperrecPtr;

  /* Operation record used during alter table. */
  struct AlterTabOperation {
    AlterTabOperation() { std::memset(this, 0, sizeof(AlterTabOperation)); }
    Uint32 nextAlterTabOp;
    Uint32 newNoOfAttrs;
    Uint32 newNoOfCharsets;
    Uint32 newNoOfKeyAttrs;
    Uint32 noOfDynNullBits[2];
    Uint32 noOfDynVar[2];
    Uint32 noOfDynFix[2];
    Uint32 noOfDynamic[2];
    Uint32 tabDesOffset[7];
    Uint32 *tableDescriptor;
    Uint32 dynTabDesOffset[2][3];
    Uint32 *dynTableDescriptor[2];
    Uint32 ttlSec;
    Uint32 ttlColumnNo;
    Uint32 ttlUnitsPerSec;
    Uint32 ringBufferSize;
    Uint32 ringIdxColNo;
    Uint32 ringMetaColNo;
  };
  typedef Ptr<AlterTabOperation> AlterTabOperationPtr;

  typedef Tup_page Page;
  typedef Ptr<Page> PagePtr;
  typedef ArrayPool<Page> Page_pool;
  typedef DLList<Page_pool> Page_list;
  typedef LocalDLList<Page_pool> Local_Page_list;
  typedef DLFifoList<Page_pool> Page_fifo;
  typedef LocalDLFifoList<Page_pool> Local_Page_fifo;

  // Scan position
  struct ScanPos {
    enum Get {
      Get_undef = 0,
      Get_next_page,
      Get_page,
      Get_next_page_mm,
      Get_page_mm,
      Get_next_page_dd,
      Get_page_dd,
      Get_next_tuple,
      Get_tuple
    };
    Get m_get;            // entry point in scanNext
    Local_key m_key;      // scan position pointer MM or DD
    Page *m_page;         // scanned MM or DD (cache) page
    Local_key m_key_mm;   // MM local key returned
    Uint32 m_realpid_mm;  // MM real page id
    Uint32 m_extent_info_ptr_i;
    Uint32 m_next_small_area_check_idx;
    Uint32 m_next_large_area_check_idx;
    bool m_all_rows;
    bool m_lcp_scan_changed_rows_page;
    bool m_is_last_lcp_state_D;
    ScanPos() {
      /*
       * Position is Null until scanFirst().  In particular in LCP scan
       * it is Null between LCP_FRAG_ORD and ACC_SCANREQ.
       */
      m_key.setNull();
    }
  };

  // Scan Lock
  struct ScanLock {
    static constexpr Uint32 TYPE_ID = RT_DBTUP_SCAN_LOCK;
    Uint32 m_magic;

    ScanLock() :
      m_magic(Magic::make(TYPE_ID))
    {
      m_reserved = 0;
    }

    ~ScanLock() {}

    Uint32 m_accLockOp;
    Uint32 m_reserved;
    union {
      Uint32 nextPool;
      Uint32 nextList;
    };
    Uint32 prevList;
  };
  static constexpr Uint32 DBTUP_SCAN_LOCK_TRANSIENT_POOL_INDEX = 2;
  typedef Ptr<ScanLock> ScanLockPtr;
  typedef TransientPool<ScanLock> ScanLock_pool;
  typedef DLFifoList<ScanLock_pool> ScanLock_fifo;
  typedef DLList<ScanLock_pool> ScanLock_list;
  typedef LocalDLFifoList<ScanLock_pool> Local_ScanLock_fifo;
  ScanLock_pool c_scanLockPool;
  ScanLock_list m_reserved_copy_frag_lock;

  /**
   * To ensure that we have a lock resource before we scan a row
   * in lock mode, we grab it before the scan and store the
   * ScanLock i-value in this variable. It can only store a single
   * object, no list of objects.
   */
  Uint32 c_freeScanLock;

  // Tup scan, similar to Tux scan.  Later some of this could
  // be moved to common superclass.
  struct ScanOp {
    static constexpr Uint32 TYPE_ID = RT_DBTUP_SCAN_OPERATION;
    Uint32 m_magic;
    ScanOp() :
      m_magic(Magic::make(TYPE_ID)),
      m_state(Undef),
      m_bits(0),
      m_fragPtrI(RNIL64),
      m_last_seen(0),
      m_userPtr(RNIL),
      m_userRef(RNIL),
      m_tableId(RNIL),
      m_fragId(~(Uint32)0),
      m_transId1(0),
      m_transId2(0),
      m_savePointId(0),
      m_accLockOp(RNIL),
      m_has_pushdown(0)
    {}

    enum State {
      Undef = 0,
      First = 1,     // before first entry
      Current = 2,   // at current before locking
      Blocked = 3,   // at current waiting for ACC lock
      Locked = 4,    // at current and locked or no lock needed
      Next = 5,      // looking for next entry
      Last = 6,      // after last entry
      Aborting = 7,  // lock wait at scan close
      Invalid = 9    // cannot return REF to LQH currently
    };

    Uint16 m_state;

    enum Bits {
      SCAN_DD = 0x01,         // scan disk pages
      SCAN_VS = 0x02,         // page format is var size
      SCAN_LCP = 0x04,        // LCP mem page scan
      SCAN_LOCK_SH = 0x10,    // lock mode shared
      SCAN_LOCK_EX = 0x20,    // lock mode exclusive
      SCAN_LOCK_WAIT = 0x40,  // lock wait
      // any lock mode
      SCAN_LOCK = SCAN_LOCK_SH | SCAN_LOCK_EX,
      SCAN_NR = 0x80,         // Node recovery scan
      SCAN_COPY_FRAG = 0x100  // Copy fragment scan
    };
    Uint16 m_bits;

    Uint64 m_fragPtrI;
    Uint16 m_last_seen;

    Uint32 m_userPtr;  // scanptr.i in LQH
    Uint32 m_userRef;
    Uint32 m_tableId;
    Uint32 m_fragId;
    Uint32 m_transId1;
    Uint32 m_transId2;
    union {
      Uint32 m_savePointId;
      Uint32 m_scanGCI;
    };
    Uint32 m_endPage;
    // lock waited for or obtained and not yet passed to LQH
    Uint32 m_accLockOp;

    ScanPos m_scanPos;

    ScanLock_fifo::Head m_accLockOps;

    union {
      Uint32 nextPool;
      Uint32 nextList;
    };
    Uint32 prevList;

    // Pushdown (aggregation or vector search)
    Uint32 m_has_pushdown;
  };
  static constexpr Uint32 DBTUP_SCAN_OPERATION_TRANSIENT_POOL_INDEX = 3;
  typedef Ptr<ScanOp> ScanOpPtr;
  typedef TransientPool<ScanOp> ScanOp_pool;
  typedef DLList<ScanOp_pool> ScanOp_list;
  typedef LocalDLList<ScanOp_pool> Local_ScanOp_list;
  ScanOp_pool c_scanOpPool;
  ScanOp_list m_reserved_copy_frag;

  void scanReply(Signal *, ScanOpPtr scanPtr);
  void scanFirst(Signal *, ScanOpPtr scanPtr);
  bool scanNext(Signal *, ScanOpPtr scanPtr);
  void scanCont(Signal *, ScanOpPtr scanPtr);
  void disk_page_tup_scan_callback(Signal *, Uint32 scanPtrI, Uint32 page_i);
  void scanClose(Signal *, ScanOpPtr scanPtr);
  void addAccLockOp(ScanOp &scan, Uint32 accLockOp);
  void removeAccLockOp(ScanOp &scan, Uint32 accLockOp);
  void releaseScanOp(ScanOpPtr &scanPtr);

  struct Tuple_header;
  // Fragrecord forward-declared near the top of this class.

  Uint32 prepare_lcp_scan_page(ScanOp &scan, Local_key &key, Uint32 *next_ptr,
                               Uint32 *prev_ptr);
  Uint32 handle_lcp_skip_page(ScanOp &scan, Local_key key, Page *page);
  Uint32 handle_scan_change_page_rows(ScanOp &scan, Fix_page *fix_page,
                                      Tuple_header *tuple_header_ptr,
                                      Uint32 &foundGCI, Fragrecord *fragPtrP);
  Uint32 setup_change_page_for_scan(ScanOp &scan, Fix_page *fix_page,
                                    Local_key &key, Uint32 size);
  Uint32 move_to_next_change_page_row(ScanOp &scan, Fix_page *fix_page,
                                      Tuple_header **tuple_header_ptr,
                                      Uint32 &loop_count, Uint32 size);

  Uint32 get_lastSeen(Uint32 scanPtrI);
  // for md5 of key (could maybe reuse existing temp buffer)
  Uint64 c_dataBuffer[ZWORDS_ON_PAGE / 2 + 1];

  // Crash the node when a tuple got corrupted
  bool c_crashOnCorruptedTuple;

  // Crash the node when a leaked LCP_SCANNED_BIT is found in the page map
  bool c_crashOnLeakedLcpScannedBit;

  struct Page_request {
    Page_request() {}
    Uint64 m_frag_ptr_i;
    Local_key m_key;
    Uint32 m_extent_info_ptr;
    Uint16 m_original_estimated_free_space;  // in bytes/records
    Uint16 m_list_index;  // in Disk_alloc_info.m_page_requests
    Uint16 m_ref_count;   // Waiters for page
    Uint16 m_uncommitted_used_space;
    Uint32 nextList;
    Uint32 prevList;
    Uint32 m_magic;
  }; // 32 bytes
  
  typedef RecordPool<RWPool<Page_request> > Page_request_pool;
  typedef DLFifoList<Page_request_pool> Page_request_list;
  typedef LocalDLFifoList<Page_request_pool> Local_page_request_list;

  static constexpr Uint32 EXTENT_SEARCH_MATRIX_COLS = 4;  // Guarantee size
  static constexpr Uint32 EXTENT_SEARCH_MATRIX_ROWS = 5;  // Total size
  static constexpr Uint32 EXTENT_SEARCH_MATRIX_SIZE = 20;

  struct Extent_info {
    Uint32 m_magic;
    Uint32 m_first_page_no;
    Uint32 m_empty_page_no;
    Uint32 m_extent_no;
    Uint32 m_num_pages;
    Local_key m_key;
    Uint32 m_free_space;
    Uint32 m_free_matrix_pos;
    Uint16 m_free_page_count[EXTENT_SEARCH_MATRIX_COLS];
    union {
      Uint32 nextList;
      Uint32 nextPool;
    };
    Uint32 prevList;
    Uint32 nextHash, prevHash;
    Uint32 nextFragment;

    Uint32 hashValue() const {
      return (m_key.m_file_no << 16) ^ m_extent_no;
    }

    Extent_info() {}
    bool equal(const Extent_info &rec) const {
      return m_key.m_file_no == rec.m_key.m_file_no &&
        m_extent_no == rec.m_extent_no;
    }
  };  // 40 bytes

  typedef RecordPool<RWPool<Extent_info>> Extent_info_pool;
  typedef DLList<Extent_info_pool> Extent_info_list;
  typedef LocalDLList<Extent_info_pool> Local_extent_info_list;
  typedef DLHashTable<Extent_info_pool> Extent_info_hash;
  typedef SLCList<Extent_info_pool, IA_Fragment> Fragment_extent_list;
  typedef LocalSLCList<Extent_info_pool, IA_Fragment> Local_fragment_extent_list;
  // Tablerec forward-declared near the top of this class.
  struct Disk_alloc_info {
    Disk_alloc_info() {}
    Disk_alloc_info(const Tablerec* tabPtrP, 
		    Uint32 extent_size_in_pages);

    /**
     * To avoid looping over potentially millions of extents
     * we track the total free space in the fragment to enable
     * quick replies to ndbinfo requests. Otherwise we can
     * easily destroy performance by constant million-times
     * loops over the extents.
     */
    Uint64 m_tot_free_space;

    Uint32 m_extent_size;
    /**
     * Current extent
     */
    Uint32 m_curr_extent_info_ptr_i;
    
    /**
     * Disk allocation
     *
     * 1) Allocate space on pages that already are dirty
     *    (4 free lists for different requests)
     * 2) Allocate space on pages waiting to be mapped that will be dirty
     *    (4 free lists for different requests)
     * 3) Check if "current" extent can accommodate request
     *    If so, allocate page from there
     *    Else put "current" into free matrix
     * 4) Search free matrix for extent with greatest amount of free space
     *    while still accommodating current request
     *    (20 free lists for different requests)
     */

    /**
     * Free list of pages in different size
     *   that are dirty
     */
    Page_list::Head
        m_dirty_pages[EXTENT_SEARCH_MATRIX_COLS];  // In real page id's

    /**
     * Requests (for update) that have sufficient space left after request
     *   these are currently being "mapped"
     */
    Page_request_list::Head m_page_requests[EXTENT_SEARCH_MATRIX_COLS];

    Page_list::Head m_unmap_pages;

    /**
     * 
     */
    static constexpr Uint32 SZ = EXTENT_SEARCH_MATRIX_SIZE;
    Extent_info_list::Head m_free_extents[SZ];
    Uint32 m_total_extent_free_space_thresholds[EXTENT_SEARCH_MATRIX_ROWS];
    Uint32 m_page_free_bits_map[EXTENT_SEARCH_MATRIX_COLS];

    Uint32 find_extent(Uint32 sz) const;
    Uint32 calc_extent_pos(const Extent_info *) const;

    /**
     * Compute minimum free space on page given bits
     */
    Uint32 calc_page_free_space(Uint32 bits) const {
      return m_page_free_bits_map[bits];
    }

    /**
     * Compute page free bits, given free space
     */
    Uint32 calc_page_free_bits(Uint32 free) const
    {
      /**
       * EXTENT_SEARCH_MATRIX_COLS - 1 is always 0, thus no need of
       * checking this. The result is given.
       */
      for (Uint32 i = 0; i < EXTENT_SEARCH_MATRIX_COLS - 1; i++)
      {
        if (free >= m_page_free_bits_map[i])
          return i;
      }
      return EXTENT_SEARCH_MATRIX_COLS - 1;
    }

    Fragment_extent_list::Head m_extent_list;
  };

  void dump_disk_alloc(Disk_alloc_info &);
  void printPtr(EventLogger *logger, int idx, const Ptr<Dbtup::Page> &ptr);
  void printPtr(EventLogger *logger, int idx,
                const Ptr<Dbtup::Page_request> &ptr);
  void printPtr(EventLogger *logger, const char *msg, int idx,
                const Ptr<Dbtup::Extent_info> &ptr);

  static constexpr Uint32 FREE_PAGE_BIT = 0x80000000;
  static constexpr Uint32 LCP_SCANNED_BIT = 0x40000000;
  static constexpr Uint32 LAST_LCP_FREE_BIT = 0x40000000;
  static constexpr Uint32 FREE_PAGE_RNIL = 0x3fffffff;
  static constexpr Uint32 PAGE_BIT_MASK = 0x3fffffff;
  static constexpr Uint32 MAX_PAGES_IN_DYN_ARRAY = (RNIL & PAGE_BIT_MASK);

#define NUM_TUP_FRAGMENT_MUTEXES 4
struct Fragrecord {
  Fragrecord() {}
  NdbMutex tup_frag_mutex[NUM_TUP_FRAGMENT_MUTEXES];
  NdbMutex tup_frag_page_map_mutex;

  Uint32 m_magic;
  Uint32 nextPool;
  // Number of allocated pages for fixed-sized data.
  Uint32 noOfPages;
  // Number of allocated pages for var-sized data.
  Uint32 noOfVarPages;
  // No of allocated but unused words for var-sized fields.
  Uint64 m_varWordsFree;

    /**
     * m_max_page_cnt contains the next page number to use when allocating
     * a new page and all pages with lower page numbers are filled with
     * rows. At fragment creation it is 0 since no pages are yet allocated.
     * With 1 page allocated it is set to 1. The actual max page number with
     * 1 page is however 0 since we start with page numbers from 0.
     */
    Uint32 m_max_page_cnt;
    Uint32 m_free_page_id_list;
    DynArr256::Head m_page_map;
    Page_fifo::Head thFreeFirst;  // pages with at least 1 free record

    Uint32 m_lcp_scan_op;
    Uint32 *m_lcp_keep_list_head;
    Uint32 *m_lcp_keep_list_tail;

    enum FragState {
      FS_FREE,
      FS_ONLINE  // Ordinary fragment
      ,
      FS_REORG_NEW  // A new (not yet "online" fragment)
      ,
      FS_REORG_COMMIT  // An ordinary fragment which has been split
      ,
      FS_REORG_COMMIT_NEW  // An new fragment which is online
      ,
      FS_REORG_COMPLETE  // An ordinary fragment which has been split
      ,
      FS_REORG_COMPLETE_NEW  // An new fragment which is online
    } fragStatus;
    Uint32 fragTableId;
    Uint32 fragmentId;
    Uint32 partitionId;
    // +1 is as "full" pages are stored last
    Page_list::Head free_var_page_array[MAX_FREE_LIST + 1];

    enum {
      UC_LCP = 1,
      UC_CREATE = 2,
      UC_SET_LCP = 3,
      UC_NO_LCP = 4,
      UC_DROP = 5
    };
    /* Calculated average row size of the rows in the fragment */
    Uint32 m_average_row_size;
    Uint32 m_restore_lcp_id;
    Uint32 m_restore_local_lcp_id;
    Uint32 m_undo_complete;
    Uint32 m_tablespace_id;
    Uint32 m_logfile_group_id;
    Disk_alloc_info m_disk_alloc_info;
    // GCI at time of start LCP (used to deduce if one should count row changes)
    Uint32 m_lcp_start_gci;
    // Number of changed rows since last LCP (approximative)
    Uint64 m_lcp_changed_rows;
    // Number of fixed-seize tuple parts (which equals the tuple count).
    Uint64 m_fixedElemCount;
    Uint64 m_row_count;
    Uint64 m_prev_row_count;
    Uint64 m_committed_changes;
    /**
      Number of variable-size tuple parts, i.e. the number of tuples that has
      one or more non-NULL varchar/varbinary or blob fields. (The first few
      bytes of a blob is stored like that, the rest in a blob table.)
    */
    Uint64 m_varElemCount;

    // Consistency check.
    bool verifyVarSpace() const {
      if ((m_varWordsFree < Uint64(1) << 60) &&  // Underflow.
          m_varWordsFree * sizeof(Uint32) <=
              Uint64(noOfVarPages) * File_formats::NDB_PAGE_SIZE) {
        return true;
      } else {
        g_eventLogger->info(
            "TUP : T%uF%u verifyVarSpace fails : "
            "m_varWordsFree : %llu "
            "noOfVarPages : %u",
            fragTableId, fragmentId, m_varWordsFree, noOfVarPages);
        return false;
      }
    }
  };
  // FragrecordPtr typedef moved to the top of this class.
  typedef RecordPool64<RWPool64<Fragrecord> > Fragment_pool;
  Fragment_pool c_fragment_pool;
  RSS_OP_COUNTER(cnoOfAllocatedFragrec);
  RSS_OP_SNAPSHOT(cnoOfAllocatedFragrec);
  // prepare_fragptr lives alongside prepare_tabptr further down so they share
  // a single cache line; both are read back-to-back on the hash-compare hot
  // path (Dbacc::readTablePk → accReadPk → tuxReadPk).

  void acquire_frag_page_map_mutex(Fragrecord *fragPtrP,
                                   EmulatedJamBuffer *jamBuf)
  {
    ndbassert(globalData.ndbMtQueryWorkers > 0);
    thrjam(jamBuf);
    ndbrequire(!m_is_in_query_thread);
    NdbMutex_Lock(&fragPtrP->tup_frag_page_map_mutex);
  }
  void release_frag_page_map_mutex(Fragrecord *fragPtrP,
                                   EmulatedJamBuffer *jamBuf)
  {
    ndbassert(globalData.ndbMtQueryWorkers > 0);
    NdbMutex_Unlock(&fragPtrP->tup_frag_page_map_mutex);
    thrjam(jamBuf);
  }
  void acquire_frag_page_map_mutex_read(EmulatedJamBuffer *jamBuf)
  {
    acquire_frag_page_map_mutex_read(prepare_fragptr.p, jamBuf);
  }
  void release_frag_page_map_mutex_read(EmulatedJamBuffer* jamBuf)
  {
    release_frag_page_map_mutex_read(prepare_fragptr.p, jamBuf);
  }
  void acquire_frag_page_map_mutex_read(Fragrecord *fragPtrP,
                                        EmulatedJamBuffer* jamBuf)
  {
    if (unlikely(m_is_in_query_thread))
    {
      thrjam(jamBuf);
      NdbMutex_Lock(&fragPtrP->tup_frag_page_map_mutex);
    }
  }
  void release_frag_page_map_mutex_read(Fragrecord *fragPtrP,
                                        EmulatedJamBuffer* jamBuf)
  {
    if (unlikely(m_is_in_query_thread))
    {
      NdbMutex_Unlock(&fragPtrP->tup_frag_page_map_mutex);
      thrjam(jamBuf);
    }
  }
  void acquire_frag_mutex(Fragrecord *fragPtrP,
                          Uint32 logicalPageId,
                          EmulatedJamBuffer *jamBuf)
  {
    ndbassert(globalData.ndbMtQueryWorkers > 0);
    {
      ndbrequire(!m_is_in_query_thread);
      Uint32 hash = logicalPageId & (NUM_TUP_FRAGMENT_MUTEXES - 1);
      thrjamDebug(jamBuf);
      thrjamLine(jamBuf, hash);
      NdbMutex_Lock(&fragPtrP->tup_frag_mutex[hash]);
    }
  }
  void release_frag_mutex(Fragrecord *fragPtrP,
                          Uint32 logicalPageId,
                          EmulatedJamBuffer *jamBuf)
  {
    ndbassert(globalData.ndbMtQueryWorkers > 0);
    {
      Uint32 hash = logicalPageId & (NUM_TUP_FRAGMENT_MUTEXES - 1);
      NdbMutex_Unlock(&fragPtrP->tup_frag_mutex[hash]);
      thrjamDebug(jamBuf);
      thrjamLineDebug(jamBuf, hash);
    }
  }
  void acquire_frag_mutex_read(Fragrecord *fragPtrP,
                               Uint32 logicalPageId,
                               EmulatedJamBuffer* jamBuf)
  {
    if (unlikely(m_is_in_query_thread))
    {
      Uint32 hash = logicalPageId & (NUM_TUP_FRAGMENT_MUTEXES - 1);
      thrjamDebug(jamBuf);
      thrjamLine(jamBuf, hash);
      NdbMutex_Lock(&fragPtrP->tup_frag_mutex[hash]);
    }
  }
  void release_frag_mutex_read(Fragrecord *fragPtrP,
                               Uint32 logicalPageId,
                               EmulatedJamBuffer* jamBuf)
  {
    if (unlikely(m_is_in_query_thread))
    {
      Uint32 hash = logicalPageId & (NUM_TUP_FRAGMENT_MUTEXES - 1);
      NdbMutex_Unlock(&fragPtrP->tup_frag_mutex[hash]);
      thrjamDebug(jamBuf);
      thrjamLine(jamBuf, hash);
    }
  }

struct Operationrec {
  static constexpr Uint32 TYPE_ID = RT_DBTUP_OPERATION;
  Uint32 m_magic;

  Operationrec() :
    m_magic(Magic::make(TYPE_ID)),
    fragmentPtr(RNIL64),
    prevActiveOp(RNIL),
    nextActiveOp(RNIL),
    fragPageId(RNIL),
    m_commit_state(CommitNotStarted),
    m_any_value(0),
    op_type(ZREAD),
    trans_state(Uint32(TRANS_DISCONNECTED)),
    get_disk_page_flags(RNIL),
    original_op_type(ZREAD),
    ttl_ignore(0),
    ttl_only_expired(0),
    ring_buffer_op(0),
    ring_buffer_show_meta(0)
  {
    op_struct.bit_field.in_active_list = false;
    op_struct.bit_field.tupVersion = ZNIL;
    op_struct.bit_field.delete_insert_flag = false;
  }

  ~Operationrec()
  {
  }

  enum CommitState
  {
    CommitNotStarted = 0,
    CommitStartedNotReceived = 1,
    CommitStartedReceived = 2,
    CommitPerformedNotReceived = 3,
    CommitPerformedReceived = 4,
    CommitDoneReceived = 5,
    CommitDoneNotReceived = 6
  };
  /*
   * From fragment i-value we can find fragment and table record
   */
  Uint64 fragmentPtr;

  /*
   * Doubly linked list with anchor on tuple.
   * This is to handle multiple updates on the same tuple
   * by the same transaction.
   */
  Uint32 prevActiveOp;
  Uint32 nextActiveOp;

  Uint32 fragPageId;

  CommitState m_commit_state;

  bool is_first_operation() const { return prevActiveOp == RNIL; }
  bool is_last_operation() const { return nextActiveOp == RNIL; }

  Uint32 m_undo_buffer_space; // In words

  Uint32 m_any_value;
  Uint32 nextPool;
  
  /*
   * We need references to both the original tuple and the copy tuple.
   * We keep the page's real i-value and its index and from there we
   * can find out about the fragment page id and the page offset.
   */
  Local_key m_tuple_location;
  Uint32 *m_copy_tuple_location;

  /**
   * In case we need to allocate a new disk row part we store the new
   * part in this local key.
   * The page id is the memory representation of this page, more specifically
   * its i-value.
   */
  Uint32 m_uncommitted_used_space;

  /*
   * We keep the record linked to the operation record in LQH.
   * This is needed due to writing of REDO log must be performed
   * in correct order, which is the same order as the writes
   * occurred. LQH can receive the records in different order.
   */
  Uint32 userpointer;

  /*
   * When responding to queries in the same transaction they will see
   * a result from the save point id the query was started. Again
   * functionality for multi-updates of the same record in one
   * transaction.
   */
  Uint32 savepointId;

  /**
   * References to the disk page and the potential extra disk page
   * during commit processing. RNIL if no disk page is used.
   */
  Uint32 m_disk_callback_page;
  Uint32 m_disk_extra_callback_page;

  Uint32 op_type;
  Uint32 trans_state;
  Uint32 tuple_state;
 /*
   * State variables on connection.
   * State variable on tuple after multi-updates
   * Is operation undo logged or not
   * Is operation in fragment list
   * Is operation in multi-update list
   * Operation type (READ, UPDATE, etc)
   * Is record primary replica
   * Is delete or insert performed
   */
  struct OpBitFields {
  /*
   * TUX needs to know the tuple version of the tuple since it
   * keeps an entry for both the committed and all versions in
   * a transaction currently. So each update will create a new
   * version even if in the same transaction.
   */
    unsigned int tupVersion : 16;

    unsigned int m_reorg : 2;
    unsigned int in_active_list : 1;
    unsigned int delete_insert_flag : 1;
    unsigned int m_disk_preallocated : 1;
    unsigned int m_load_diskpage_on_commit : 1;
    unsigned int m_load_extra_diskpage_on_commit : 1;
    unsigned int m_wait_log_buffer : 1;
    unsigned int m_gci_written : 1;

      /**
       * @see TupKeyReq
       *
       * 0 = non-primary replica, fire detached triggers
       * 1 = primary replica, fire immediate and detached triggers
       * 2 = no fire triggers
       *     e.g If the op has no logical effect, it should not be
       *         sent as an event. Example op is OPTIMIZE table,
       *         which uses ZUPDATE to move varpart values physically.
       */
      unsigned int m_triggers : 2;

      /*
       * The TupKeyReq requested the after<Op>Triggers to be deferred.
       * Thus, the *constraints* defined in this trigger list should be
       * deferred until FIRE_TRIG_REQ arrives.
       * Note that this does not affect the triggers *declared* as deferred
       * ('no action') which are managed in the deferred<Op>Triggers and
       * always deferred until commit time (FIRE_TRIG_REQ)
       */
      unsigned int m_deferred_constraints : 1;

      /* No foreign keys should be checked for this operation.
       * No fk triggers will be fired.
       */
      unsigned int m_disable_fk_checks : 1;
      unsigned int m_tuple_existed_at_start : 1;
    };

    union OpStruct {
      OpBitFields bit_field;
      Uint32 op_bit_fields;
    };
    OpStruct op_struct;

    /*
     * Temporary variable to cache the flags for retrieving the original disk page.
     * This prevents issues in case of real-time break, where the callback
     * function might lose the flags' value and pass incorrect values when retrieving
     * the next extra disk page.
     */
    Uint32 get_disk_page_flags;

    /*
     * When refreshing a row, there are four scenarios
     * The actual scenario is encoded in the 'copy tuple location'
     * to enable special handling at commit time
     */
    enum RefreshScenario {
      RF_SINGLE_NOT_EXIST = 1, /* Refresh op first in trans, no row */
      RF_SINGLE_EXIST = 2,     /* Refresh op first in trans, row exists */
      RF_MULTI_NOT_EXIST = 3,  /* Refresh op !first in trans, row deleted */
      RF_MULTI_EXIST = 4       /* Refresh op !first in trans, row exists */
    };
    /*
     * TTL related
     * keep original operation type
     */
    Uint32 original_op_type;
    Uint8 ttl_ignore;
    Uint8 ttl_only_expired;
    Uint8 m_refresh_case;
    Uint8 ring_buffer_op;
    Uint8 ring_buffer_show_meta;
  };

  Uint32 m_base_header_bits;

  Uint32 get_operation_type(Operationrec *opPtrP)
  {
    return opPtrP->op_type;
  }

  Uint32 *get_disk_reference(Tablerec *regTabPtr,
                             PagePtr diskPagePtr,
                             Local_key key,
                             Uint32 & sz)
  {
    Uint32 *dst;
    if ((regTabPtr->m_bits & Tablerec::TR_UseVarSizedDiskData) == 0)
    {
      jam();
      sz= regTabPtr->m_offsets[DD].m_fix_header_size;
      dst= ((Fix_page*)diskPagePtr.p)->get_ptr(key.m_page_idx, sz);
    }
    else
    {
      jam();
      dst= ((Var_page*)diskPagePtr.p)->get_ptr(key.m_page_idx);
      sz= ((Var_page*)diskPagePtr.p)->get_entry_len(key.m_page_idx);
    }
    return dst;
  }
                             
  static constexpr Uint32 DBTUP_OPERATION_RECORD_TRANSIENT_POOL_INDEX = 0;
  typedef Ptr<Operationrec> OperationrecPtr;
  typedef TransientPool<Operationrec> Operationrec_pool;
  OperationrecPtr prepare_oper_ptr;

  /* ************* TRIGGER DATA ************* */
  /* THIS RECORD FORMS LISTS OF ACTIVE       */
  /* TRIGGERS FOR EACH TABLE.                 */
  /* THE RECORDS ARE MANAGED BY A TRIGGER     */
  /* POOL wHERE A TRIGGER RECORD IS SEIZED    */
  /* WHEN A TRIGGER IS ACTIVATED AND RELEASED */
  /* WHEN THE TRIGGER IS DEACTIVATED.         */
  /* **************************************** */
struct TupTriggerData {
  TupTriggerData() {}

  Uint32 m_magic;
  /**
   * Trigger id, used by DICT/TRIX to identify the trigger
   *
   * trigger Ids are unique per block for SUBSCRIPTION triggers.
   * This is so that BACKUP can use TUP triggers directly and delete them
   * properly.
   */
  Uint32 triggerId;

    /**
     * In 6.3 there is one trigger per operation
     */
    Uint32 oldTriggerIds[3];  // INS/UPD/DEL

    /**
     * Index id is needed for ordered index.
     */
    Uint32 indexId;

    /**
     * Trigger type etc, defines what the trigger is used for
     */
    TriggerType::Value triggerType;
    TriggerActionTime::Value triggerActionTime;
    TriggerEvent::Value triggerEvent;
    /**
     * Receiver block reference
     */
    Uint32 m_receiverRef;

    /**
     * Monitor all replicas, i.e. trigger will fire on all nodes where tuples
     * are stored
     */
    bool monitorReplicas;

    /**
     * Monitor all attributes, the trigger monitors all changes to attributes
     * in the table
     */
    bool monitorAllAttributes;

    /**
     * Send only changed attributes at trigger firing time.
     */
    bool sendOnlyChangedAttributes;

    /**
     * Send also before values at trigger firing time.
     */
    bool sendBeforeValues;

  /**
   * Attribute mask, defines what attributes are to be monitored
   * Can be seen as a compact representation of SQL column name list
   */
  AttributeMask attributeMask;
  
  /**
   * Next ptr (used in pool/list)
   */
  union {
    Uint64 nextPool;
    Uint64 nextList;
  };
  
  /**
   * Prev pointer (used in list)
   */
  Uint64 prevList;

    inline void print(NdbOut &s) const {
      s << "[TriggerData = " << triggerId << "]";
    }
  };

typedef Ptr64<TupTriggerData> TriggerPtr;
typedef RecordPool64<RWPool64<TupTriggerData> > TupTriggerData_pool;
typedef DLFifo64List<TupTriggerData_pool> TupTriggerData_list;
Uint32 cnoOfAllocatedTriggerRec;
Uint32 cnoOfMaxAllocatedTriggerRec;

  /**
   * Pool of trigger data record
   */
  TupTriggerData_pool c_triggerPool;

  /* ************ TABLE RECORD ************ */
  /* THIS RECORD FORMS A LIST OF TABLE      */
  /* REFERENCE INFORMATION. ONE RECORD      */
  /* PER TABLE REFERENCE.                   */
  /* ************************************** */
  static constexpr Uint32 MM = 0;
  static constexpr Uint32 DD = 1;
  static constexpr Uint32 DYN_BM_LEN_BITS = 8;
  static constexpr Uint32 DYN_BM_LEN_MASK = ((1 << DYN_BM_LEN_BITS) - 1);

  /* Array length in the data structures like
     dynTabDescriptor, dynVarSizeMask, dynFixSizeMask, etc.
     1 for dynamic main memory data,
     2 for dynamic main memory and dynamic disk data.
  */
  static constexpr Uint32 NO_DYNAMICS = 2;

  struct Tablerec {
    Tablerec(TupTriggerData_pool &triggerPool)
        : afterInsertTriggers(triggerPool),
          afterDeleteTriggers(triggerPool),
          afterUpdateTriggers(triggerPool),
          subscriptionInsertTriggers(triggerPool),
          subscriptionDeleteTriggers(triggerPool),
          subscriptionUpdateTriggers(triggerPool),
          constraintUpdateTriggers(triggerPool),
          deferredInsertTriggers(triggerPool),
          deferredUpdateTriggers(triggerPool),
          deferredDeleteTriggers(triggerPool),
          tuxCustomTriggers(triggerPool),
          m_ttl_sec(RNIL),
          m_ttl_col_no(RNIL),
          m_ttl_units_per_sec(0),
          m_is_ttl_table(0),
          m_ring_buffer_size(RNIL),
          m_ring_idx_col_no(RNIL),
          m_ring_meta_col_no(RNIL) {}

    AttributeMask notNullAttributeMask;
    AttributeMask blobAttributeMask;
    /*
      Mask of primary key attributes, resp. 'all' and the subset
      not being character data types. (No collation aware compare.)
    */
    AttributeMask allPkAttributeMask;
    AttributeMask nonCharPkAttributeMask;

    /*
      Extra table descriptor for dynamic attributes, or RNIL if none.
      The size of this depends on actual column definitions, so it is allocated
      _after_ seeing all columns, hence must be separate from the readKeyArray
      et al descriptor, which is allocated before seeing columns.
    */
    Uint32* dynTabDescriptor[2];

    /* Mask of variable-sized dynamic attributes. */
    Uint32 *dynVarSizeMask[2];
    /*
      Mask of fixed-sized dynamic attributes. There is one bit set for each
      32-bit word occupied by fixed-size attributes, so fixed-size dynamic
      attributes >32bit have multiple bits here.
    */
    Uint32 *dynFixSizeMask[2];

    ReadFunction *readFunctionArray;
    UpdateFunction *updateFunctionArray;
    const CHARSET_INFO **charsetArray;

    Uint32 *readKeyArray;
    /*
      Offset into Dbtup::tableDescriptor of the start of the descriptor
      words for each attribute.
      For attribute i, the AttributeDescriptor word is stored at index
      Tablerec::tabDescriptor+i*ZAD_SIZE, and the AttributeOffset word at
      index Tablerec::tabDescriptor+i*ZAD_SIZE+1.
    */
    Uint32* tabDescriptor;
    /*
      Offset into Dbtup::tableDescriptor of memory used as an array of Uint16.

      The values stored are offsets from Tablerec::tabDescriptor first for all
      fixed-sized static attributes, then static varsized attributes, then
      dynamic fixed-size, then dynamic varsized, and finally disk-stored fixed
      size:
              [mm_fix mm_var mm_dynfix mm_dynvar dd_fix]
      This is used to find the AttributeDescriptor and AttributeOffset words
      for an attribute. For example, the offset for the second dynamic
      fixed-size attribute is at index <num fixed> + <num varsize> + 1.
    */
    Uint16* m_real_order_descriptor;

    enum Bits
    {
      TR_Checksum = 0x1, // Need to be 1
      TR_RowGCI   = 0x2,
      TR_ForceVarPart = 0x4,
      TR_DiskPart = 0x8,
      TR_ExtraRowGCIBits = 0x10,
      TR_ExtraRowAuthorBits = 0x20,
      TR_UseVarSizedDiskData = 0x40,
      TR_HashFunction = 0x80
    };
    Uint16 m_bits;
    Uint16 total_rec_size;  // Max total size for entire tuple in words

    /**
     * Aggregates
     */
    Uint16 m_no_of_extra_columns;  // "Hidden" columns
    Uint16 m_dyn_null_bits[2];
    Uint16 noOfKeyAttr;
    Uint16 noOfCharsets;
    Uint16 m_no_of_real_disk_attributes;
    Uint16 m_no_of_disk_attributes;
    Uint16 m_no_of_attributes;

    bool m_allow_use_spare;

    /*
     * True iff every attribute listed in readKeyArray is fixed-size and
     * non-dynamic. Computed once in setUpKeyArray. Lets PK-read paths
     * (tuxReadPk) skip the prepare_read call entirely: prepare_read's only
     * effect on such reads is setting is_expanded and m_disk_ptr, which are
     * cheaper to assign at the call site.
     */
    bool m_pk_all_fixed;

    bool need_expand() const {
      return m_no_of_attributes > m_attributes[MM].m_no_of_fixsize;
    }

    bool need_expand(bool disk) const {
      return m_attributes[MM].m_no_of_varsize > 0 ||
             m_attributes[MM].m_no_of_dynamic > 0 ||
             (disk && m_no_of_disk_attributes > 0);
    }

    bool need_shrink() const {
      return 
	m_attributes[MM].m_no_of_varsize > 0 ||
        m_attributes[MM].m_no_of_dynamic > 0 ||
        m_no_of_disk_attributes > 0;
    }

    bool need_shrink(bool disk) const {
      return m_attributes[MM].m_no_of_varsize > 0 ||
             m_attributes[MM].m_no_of_dynamic > 0 ||
             (disk && m_attributes[DD].m_no_of_varsize > 0);
    }

    template <Uint32 bit>
    Uint32 getExtraAttrId() const {
      if (bit == TR_ExtraRowGCIBits) return 0;
      Uint32 no = 0;
      if (m_bits & TR_ExtraRowGCIBits) no++;
      assert(bit == TR_ExtraRowAuthorBits);
      // if (bit == TR_ExtraRowAuthorBits)
      return no;
    }

    Uint32 get_checksum_length() const {
      if (m_bits & TR_Checksum) return 1;
      return 0;
    }

    struct {
      Uint16 m_no_of_fixsize;
      Uint16 m_no_of_varsize;
      Uint16 m_no_of_dynamic;  // Total no. of dynamic attrs
      Uint16 m_no_of_dyn_fix;  // No. of fixsize dynamic
      Uint16 m_no_of_dyn_var;  // No. of varsize dynamic
      /*
        Note that due to bit types, we may have
            m_no_of_dynamic > m_no_of_dyn_fix + m_no_of_dyn_var
      */
    } m_attributes[2];

    /**
     * Descriptors for MM and DD part
     */
    struct Tuple_offsets {
      Uint8 m_null_words;
      Uint8 m_null_offset;
      Uint16 m_disk_ref_offset;  // In words relative m_data
      Uint16 m_fix_header_size;  // For fix size tuples= total rec size(part)
      Uint16 m_max_var_offset;   // In bytes relative m_var_data.m_data_ptr
      Uint16 m_max_dyn_offset;   // In bytes relative m_var_data.m_dyn_data_ptr
      Uint16 m_dyn_null_words;   // 32-bit words in dynattr bitmap
    } m_offsets[2];

    Uint32 get_check_offset(Uint32 mm) const {
      return m_offsets[mm].m_fix_header_size;
    }

    // Lists of trigger data for active triggers
    TupTriggerData_list afterInsertTriggers;
    TupTriggerData_list afterDeleteTriggers;
    TupTriggerData_list afterUpdateTriggers;
    TupTriggerData_list subscriptionInsertTriggers;
    TupTriggerData_list subscriptionDeleteTriggers;
    TupTriggerData_list subscriptionUpdateTriggers;
    TupTriggerData_list constraintUpdateTriggers;
    TupTriggerData_list deferredInsertTriggers;
    TupTriggerData_list deferredUpdateTriggers;
    TupTriggerData_list deferredDeleteTriggers;

    // List of ordered indexes
    TupTriggerData_list tuxCustomTriggers;
    
    struct {
      Uint64 m_fragPtrI;
      Uint32 tabUserPtr;
      Uint32 tabUserRef;
      Uint32 m_outstanding_ops;
      Uint32 m_filePointer;
      Uint16 m_firstFileId;
      Uint16 m_lastFileId;
      Uint16 m_numDataFiles;
      Uint8 m_file_type;
      Uint8 m_lcpno;
    } m_dropTable;
    struct {
      Uint32 m_fragOpPtrI;
      Uint32 defValSectionI;
      Local_key defValLocation; 
    } m_createTable;
    struct {
      Uint32 m_gci_hi;
    } m_reorg_suma_filter;
    State tableStatus;
    Local_key m_default_value_location;

    /*
     * TTL
     */
    Uint32 m_ttl_sec;
    Uint32 m_ttl_col_no;
    /* Units per second of a BIGINT TTL column, 0 for any other table */
    Uint32 m_ttl_units_per_sec;
    // Cached: non-zero iff (m_ttl_sec != RNIL && m_ttl_col_no != RNIL).
    // Set whenever m_ttl_sec / m_ttl_col_no are updated. Lets hot-path
    // is_ttl_table() be a single byte load + branch instead of two
    // Uint32 compares.
    Uint8 m_is_ttl_table;

    /*
     * Ring Buffer
     */
    Uint32 m_ring_buffer_size;
    Uint32 m_ring_idx_col_no;
    Uint32 m_ring_meta_col_no;
  };
  Uint32 m_read_ctl_file_data[BackupFormat::LCP_CTL_FILE_BUFFER_SIZE_IN_WORDS];
  /*
    It is more space efficient to store dynamic fixed-size attributes
    of more than about 16 words as variable-sized internally.
   */
  static constexpr Uint32 InternalMaxDynFix = 16;

  struct Disk_undo 
  {
    enum 
    {
      UNDO_ALLOC = File_formats::Undofile::UNDO_TUP_ALLOC
      ,UNDO_UPDATE = File_formats::Undofile::UNDO_TUP_UPDATE
      ,UNDO_FREE = File_formats::Undofile::UNDO_TUP_FREE
      ,UNDO_DROP = File_formats::Undofile::UNDO_TUP_DROP
      ,UNDO_UPDATE_PART = File_formats::Undofile::UNDO_TUP_UPDATE_PART
      ,UNDO_UPDATE_VAR_PART = File_formats::Undofile::UNDO_TUP_UPDATE_VAR_PART
      ,UNDO_FIRST_UPDATE_PART =
        File_formats::Undofile::UNDO_TUP_FIRST_UPDATE_PART
      ,UNDO_FIRST_UPDATE_VAR_PART =
        File_formats::Undofile::UNDO_TUP_FIRST_UPDATE_VAR_PART
      ,UNDO_FREE_PART = File_formats::Undofile::UNDO_TUP_FREE_PART
      ,UNDO_FREE_VAR_PART = File_formats::Undofile::UNDO_TUP_FREE_VAR_PART
    };

    struct Alloc {
      Uint32 m_file_no_page_idx;  // 16 bit file_no, 16 bit page_idx
      Uint32 m_page_no;
      Uint32 m_type_length;  // 16 bit type, 16 bit length
    };
    
    struct Update_Free
    {
      Uint32 m_file_no_page_idx; // 16 bit file_no, 16 bit page_idx
      Uint32 m_page_no;
      Uint32 m_gci;
      Uint32 m_data[1];
      Uint32 m_type_length;  // 16 bit type, 16 bit length
    };

    struct Update_Free_FirstVarPart
    {
      Uint32 m_file_no_page_idx; // 16 bit file_no, 16 bit page_idx
      Uint32 m_page_no;
      Uint32 m_gci;
      Uint32 m_tot_len;
      Uint32 m_data[1];
      Uint32 m_type_length;  // 16 bit type, 16 bit length
    };
    
    struct UpdatePart
    {
      Uint32 m_file_no_page_idx; // 16 bit file_no, 16 bit page_idx
      Uint32 m_page_no;
      Uint32 m_gci;
      Uint32 m_offset;
      Uint32 m_data[1];
      Uint32 m_type_length;  // 16 bit type, 16 bit length
    };

    struct Create {
      Uint32 m_table;
      Uint32 m_type_length;  // 16 bit type, 16 bit length
    };

    struct Drop {
      Uint32 m_table;
      Uint32 m_type_length;  // 16 bit type, 16 bit length
    };
  };

  Extent_info_pool c_extent_pool;
  Extent_info_hash c_extent_hash;
  Page_request_pool c_page_request_pool;

  // TablerecPtr typedef moved to the top of this class.

  struct storedProc {
    static constexpr Uint32 TYPE_ID = RT_DBTUP_STORED_PROCEDURE;
    Uint32 m_magic;

    /**
     * The constructor or destructor is more or less empty by design.
     * We need cacheLinearAttrInfo, cachedLinearLen, storedProcIVal
     * lastSegment, copyOverwrite, copyOverwriteLen, storedCode to
     * survive a deallocation, allocation without changes. These values
     * should not change then. In particular the cacheLinearAttrInfo keep
     * the buffer for Attrinfo for Copy Fragment operations.
     * These buffers are not reallocated on each COPY FRAGMENT, they
     * are reused.
     *
     * For Copy fragment the only variables that change are the copyOverwrite
     * variables that are used to restore the memory array to its initial
     * state.
     */
    storedProc() : m_magic(Magic::make(TYPE_ID)) {}

    ~storedProc() {}

    Uint32 storedProcIVal;
    /* Word offset of the parameter area of an interpreted scan program,
     * 0 when scanCopyAttrinfo refused the program's header. */
    Uint32 storedParamAreaStart;
    Uint32 storedParamOffset; // Cumulative word offset to current param
    Uint32 lastSegment;
    Uint32* cachedLinearAttrInfo;  // Linearized copy of section, or nullptr
    Uint32  cachedLinearLen;       // Length in words
    Uint16 storedCode;
    Uint8 copyOverwrite;
    Uint8 copyOverwriteLen;
    bool  copyAttrinfoCalled;    // Set true after first copyAttrinfo call

    /* RONDB-1056 Phase 7: JIT-compiled scan-filter cache.
     * m_jit_filter_state is a tri-state (0 = untried, 1 = compiled,
     * 2 = ineligible): UNTRIED until the first interpreted scan setup
     * attempts a compile, then COMPILED (entry valid) or INELIGIBLE.
     * The entry is compiled once per prepared scan program and reused
     * by every scan that shares this stored procedure; the per-scan
     * fast pointer is copied onto Dblqh::ScanRecord at setup.  Both
     * fields are reset when a record is (re)initialised for a new scan
     * procedure so a pooled record can never run a stale program's
     * compiled filter.
     *
     * m_jit_filter_reject_code holds the program's EXIT_REFUSE code
     * (theInstruction >> 16, captured at compile), so the per-row reject
     * path can TUPKEY_abort with the program's actual code rather than a
     * hardcoded one. It is a 16-bit field in the wire format.
     *
     * Field order: the Uint8 + Uint16 join the existing byte cluster above
     * and the 8-byte pointer follows, so the pointer's alignment padding is
     * not duplicated. */
    Uint8 m_jit_filter_state;
    Uint16 m_jit_filter_reject_code;
    void* m_jit_filter_entry;    // JitEntry, or nullptr
    /* RONDB-1056 Phase 8: opaque program-reuse-cache handle (NjpEntry*)
     * for the compiled filter. Held for this stored procedure's life and
     * released in deleteScanProcedure, dropping the cache refcount (the
     * code-memory slot is freed when the last holder releases). Adjacent
     * to m_jit_filter_entry so the two pointers share alignment. */
    void* m_jit_filter_cache_handle;  // NjpEntry*, or nullptr
    union {
      Uint32 nextPool;
      Uint32 nextList;
    };
    Uint32 prevList;
  };
  /* RONDB-1056 Phase 7: storedProc::m_jit_filter_state values. */
  static constexpr Uint8 JIT_FILTER_UNTRIED = 0;
  static constexpr Uint8 JIT_FILTER_COMPILED = 1;
  static constexpr Uint8 JIT_FILTER_INELIGIBLE = 2;

  typedef Ptr<storedProc> StoredProcPtr;
  typedef TransientPool<storedProc> StoredProc_pool;
  static constexpr Uint32 DBTUP_STORED_PROCEDURE_TRANSIENT_POOL_INDEX = 1;
  typedef DLList<StoredProc_pool> StoredProc_list;

  StoredProc_pool c_storedProcPool;
  StoredProc_list m_reserved_stored_proc_copy_frag;
  RSS_AP_SNAPSHOT(c_storedProcPool);
  Uint32 c_storedProcCountNonAPI;
  void storedProcCountNonAPI(BlockReference apiBlockref, int add_del);

  /* **************************** TABLE_DESCRIPTOR RECORD ****************** */
  /* THIS VARIABLE IS USED TO STORE TABLE DESCRIPTIONS. A TABLE DESCRIPTION  */
  /* IS STORED AS A CONTIGUOUS ARRAY IN THIS VARIABLE. WHEN A NEW TABLE IS   */
  /* ADDED A CHUNK IS ALLOCATED IN THIS RECORD. WHEN ATTRIBUTES ARE ADDED TO */
  /* THE TABLE, A NEW CHUNK OF PROPER SIZE IS ALLOCATED AND ALL DATA IS      */
  /* COPIED TO THIS NEW CHUNK AND THEN THE OLD CHUNK IS PUT IN THE FREE      */
  /* LIST. EACH TABLE IS DESCRIBED BY A NUMBER OF TABLE DESCRIPTIVE          */
  /* ATTRIBUTES AND A NUMBER OF ATTRIBUTE DESCRIPTORS AS SHOWN IN FIGURE     */
  /* BELOW.                                                                  */
  /* WHEN ALLOCATING A TABLE DESCRIPTOR THE SIZE IS ALWAYS A MULTIPLE        */
  /* OF 16 WORDS.                                                            */
  /*                                                                         */
  /*               ----------------------------------------------            */
  /*               |    TRAILER USED FOR ALLOC/DEALLOC          |            */
  /*               ----------------------------------------------            */
  /*               |    TABLE DESCRIPTIVE ATTRIBUTES            |            */
  /*               ----------------------------------------------            */
  /*               |    ATTRIBUTE DESCRIPTION 1                 |            */
  /*               ----------------------------------------------            */
  /*               |    ATTRIBUTE DESCRIPTION 2                 |            */
  /*               ----------------------------------------------            */
  /*               |                                            |            */
  /*               |                                            |            */
  /*               |                                            |            */
  /*               ----------------------------------------------            */
  /*               |    ATTRIBUTE DESCRIPTION N                 |            */
  /*               ----------------------------------------------            */
  /*                                                                         */
  /* THE TABLE DESCRIPTIVE ATTRIBUTES CONTAINS THE FOLLOWING ATTRIBUTES:     */
  /*                                                                         */
  /*               ----------------------------------------------            */
  /*               |    HEADER (TYPE OF INFO)                   |            */
  /*               ----------------------------------------------            */
  /*               |    SIZE OF WHOLE CHUNK (INCL. TRAILER)     |            */
  /*               ----------------------------------------------            */
  /*               |    TABLE IDENTITY                          |            */
  /*               ----------------------------------------------            */
  /*               |    FRAGMENT IDENTITY                       |            */
  /*               ----------------------------------------------            */
  /*               |    NUMBER OF ATTRIBUTES                    |            */
  /*               ----------------------------------------------            */
  /*               |    SIZE OF FIXED ATTRIBUTES                |            */
  /*               ----------------------------------------------            */
  /*               |    NUMBER OF NULL FIELDS                   |            */
  /*               ----------------------------------------------            */
  /*               |    NOT USED                                |            */
  /*               ----------------------------------------------            */
  /*                                                                         */
  /* THESE ATTRIBUTES ARE ALL ONE R-VARIABLE IN THE RECORD.                  */
  /* NORMALLY ONLY ONE TABLE DESCRIPTOR IS USED. DURING SCHEMA CHANGES THERE */
  /* COULD HOWEVER EXIST MORE THAN ONE TABLE DESCRIPTION SINCE THE SCHEMA    */
  /* CHANGE OF VARIOUS FRAGMENTS ARE NOT SYNCHRONISED. THIS MEANS THAT       */
  /* ALTHOUGH THE SCHEMA HAS CHANGED IN ALL FRAGMENTS, BUT THE FRAGMENTS     */
  /* HAVE NOT REMOVED THE ATTRIBUTES IN THE SAME TIME-FRAME. THEREBY SOME    */
  /* ATTRIBUTE INFORMATION MIGHT DIFFER BETWEEN FRAGMENTS. EXAMPLES OF       */
  /* ATTRIBUTES THAT MIGHT DIFFER ARE SIZE OF FIXED ATTRIBUTES, NUMBER OF    */
  /* ATTRIBUTES, FIELD START WORD, START BIT.                                */
  /*                                                                         */
  /* AN ATTRIBUTE DESCRIPTION CONTAINS THE FOLLOWING ATTRIBUTES:             */
  /*                                                                         */
  /*               ----------------------------------------------            */
  /*               |    Field Type, 4 bits (LSB Bits)           |            */
  /*               ----------------------------------------------            */
  /*               |    Attribute Size, 4 bits                  |            */
  /*               ----------------------------------------------            */
  /*               |    NULL indicator 1 bit                    |            */
  /*               ----------------------------------------------            */
  /*               |    Indicator if TUP stores attr. 1 bit     |            */
  /*               ----------------------------------------------            */
  /*               |    Not used 6 bits                         |            */
  /*               ----------------------------------------------            */
  /*               |    No. of elements in fixed array 16 bits  |            */
  /*               ----------------------------------------------            */
  /*               ----------------------------------------------            */
  /*               |    Field Start Word, 21 bits (LSB Bits)    |            */
  /*               ----------------------------------------------            */
  /*               |    NULL Bit, 11 bits                       |            */
  /*               ----------------------------------------------            */
  /*                                                                         */
  /* THE ATTRIBUTE SIZE CAN BE 1,2,4,8,16,32,64 AND 128 BITS.                */
  /*                                                                         */
  /* THE UNUSED PARTS OF THE RECORDS ARE PUT IN A LINKED LIST OF FREE PARTS. */
  /* EACH OF THOSE FREE PARTS HAVE THREE RECORDS ASSIGNED AS SHOWN IN THIS   */
  /* STRUCTURE ALL FREE PARTS ARE SET INTO A CHUNK LIST WHERE EACH CHUNK IS  */
  /* AT LEAST 16 WORDS                                                       */
  /*                                                                         */
  /*               ----------------------------------------------            */
  /*               |    HEADER = RNIL                           |            */
  /*               ----------------------------------------------            */
  /*               |    SIZE OF FREE AREA                       |            */
  /*               ----------------------------------------------            */
  /*               |    POINTER TO PREVIOUS FREE AREA           |            */
  /*               ----------------------------------------------            */
  /*               |    POINTER TO NEXT FREE AREA               |            */
  /*               ----------------------------------------------            */
  /*                                                                         */
  /* IF THE POINTER TO THE NEXT AREA IS RNIL THEN THIS IS THE LAST FREE AREA.*/
  /*                                                                         */
  /***************************************************************************/
  struct HostBuffer {
    bool inPackedList;
    Uint32 packetLenTA;
    Uint32 noOfPacketsTA;
    Uint32 packetBufferTA[30];
  };
  typedef Ptr<HostBuffer> HostBufferPtr;

  /*
   * Build index operation record.
   */
  struct BuildIndexRec {
    BuildIndexRec() {}

    BuildIndxImplReq m_request;
    Uint8 m_build_vs;      // varsize pages
    Uint32 m_indexId;      // the index
    Uint32 m_fragNo;       // fragment number under Tablerec
    Uint32 m_pageId;       // logical fragment page id
    Uint32 m_tupleNo;      // tuple number on page
    Uint32 m_buildRef;     // Where to send tuples
    Uint32 m_outstanding;  // If mt-build...
    Uint32 m_num_fragments;// Number of fragments
    Uint64 m_nsl_rows;     // [NODE-START] rows scanned by the single-
                           // threaded build, not yet published to DBTUX
    BuildIndxImplRef::ErrorCode m_errorCode;
    union {
      Uint32 nextPool;
      Uint32 nextList;
    };
    Uint32 prevList;
  };
  typedef Ptr<BuildIndexRec> BuildIndexPtr;
  typedef ArrayPool<BuildIndexRec> BuildIndexRec_pool;
  typedef DLList<BuildIndexRec_pool> BuildIndexRec_list;
  BuildIndexRec_pool c_buildIndexPool;
  BuildIndexRec_list c_buildIndexList;
  Uint32 c_noOfBuildIndexRec;
  Uint32 m_offline_rebuild_outstanding;
  Uint32 m_queued_offline_rebuild_counter;
#ifdef VM_TRACE
#define MAX_OFFLINE_REBUILD_INDEXES 1
#else
#define MAX_OFFLINE_REBUILD_INDEXES 4
#endif
  Uint32 m_queued_offline_rebuild[MAX_OUTSTANDING_REBUILD_INDEXES + 1];
  void insertOfflineRebuildQueue(Uint32 buildPtrI, Uint32 line);
  void removeOfflineRebuildQueue(Uint32 buildPtrI, Uint32 line);
  /**
   * [NODE-START] step 11 progress of the index build in progress: the
   * index, the base table fragments on this LDM (the unit of the
   * offline build fan-out) and how many of them are done.
   */
  Uint32 m_nsl_build_index_id;
  Uint32 m_nsl_build_frags_total;
  Uint32 m_nsl_build_frags_done;
  bool m_nsl_build_parallel; /* fragments handed to the NDBFS threads */

  int mt_scan_init(Uint32 tableId,
                   Uint32 fragId,
                   Local_key * pos,
                   Uint64 * fragPtrI);
  int mt_scan_next(Uint32 tableId,
                   Uint64 fragPtrI,
                   Local_key* pos,
                   bool moveNext);

  /**
   * Reference to variable part when a tuple is chained
   */
  struct Var_part_ref {
    Uint32 m_page_no;
    Uint32 m_page_idx;
    static constexpr Uint32 SZ32 = 2;

    void copyout(Local_key *dst) const {
      dst->m_page_no = m_page_no;
      dst->m_page_idx = m_page_idx;
    }

    void assign(const Local_key *src) {
      m_page_no = src->m_page_no;
      m_page_idx = src->m_page_idx;
    }
  };

  struct Disk_part_ref {
    static constexpr Uint32 SZ32 = 2;
  };

  struct Tuple_header {
    union {
      /**
       * List of prepared operations for this tuple.
       * Points to most recent/last operation, ie. to walk the list must follow
       * regOperPtr->prevActiveOp links.
       */
      Uint32 m_operation_ptr_i;      // OperationPtrI
      Uint32 m_base_record_page_no;  // For disk tuple, ref to MM tuple
      Uint32 m_first_words[1];
    };
    union {
      Uint32 m_header_bits;           // Header word
      Uint32 m_base_record_page_idx;  // For disk tuple, ref to MM tuple
    };
    union {
      Uint32 m_checksum;
      Uint32 m_data[1];
      Uint32 m_null_bits[1];
    };

    static constexpr Uint32 HeaderSize = 2;

    /*
     Header bits.

     MM_GROWN: When a tuple is updated to a bigger size, the original varpart
     of the tuple is immediately re-allocated to a location with sufficient
     size for the new data (but containing only the original smaller-sized
     data). This is so that commit can be sure to find room for the extra
     data. In the case of abort, the varpart must then be shrunk. For a
     MM_GROWN tuple, the original size is stored in the last word of the
     varpart until commit.

     DELETE_WAIT: When a tuple has been marked to be deleted, the tuple header
     has the DELETE_WAIT bit set. Note that DELETE_WAIT means that the tuple
     hasn't actually been deleted. When a tuple has been deleted, it is marked
     with the FREE flag and DELETE_WAIT is reset.
     The need for DELETE_WAIT arises due to the real-time break between the
     marking of the tuple and the actual deletion of the tuple for disk data
     rows. This information would be useful for reads since they'd know the
     proper state of the row. (Related Bug #27584165)
    */
    static constexpr Uint32 TUP_VERSION_MASK = 0xFFFF;
    static constexpr Uint32 COPY_TUPLE = 0x00010000; // Is this a copy tuple
    static constexpr Uint32 DISK_PART = 0x00020000; // Is there a disk part
    static constexpr Uint32 DISK_ALLOC = 0x00040000; // Is disk part allocated
    static constexpr Uint32 DISK_INLINE = 0x00080000; // Is disk inline
    static constexpr Uint32 ALLOC = 0x00100000; // Is record allocated now
    static constexpr Uint32 DISK_REORG = 0x00200000; //Has disk part been moved
    static constexpr Uint32 MM_GROWN = 0x00400000; // Has MM part grown
    static constexpr Uint32 FREE = 0x00800000; // Is free
    static constexpr Uint32 LCP_SKIP = 0x01000000; // Should not be returned in LCP
    static constexpr Uint32 VAR_PART = 0x04000000; // Is there a varpart
    static constexpr Uint32 REORG_MOVE = 0x08000000; // Tuple will be moved in reorg
    static constexpr Uint32 LCP_DELETE = 0x10000000; // Tuple deleted at LCP start
    static constexpr Uint32 DELETE_WAIT = 0x20000000; // Waiting for delete tuple page
    static constexpr Uint32 DISK_VAR_PART = 0x40000000; // Is there a disk varpart

    Tuple_header() {}
    Uint32 get_tuple_version() const {
      return m_header_bits & TUP_VERSION_MASK;
    }
    void set_tuple_version(Uint32 version) {
      m_header_bits = (m_header_bits & ~(Uint32)TUP_VERSION_MASK) |
                      (version & TUP_VERSION_MASK);
    }
    void get_base_record_ref(Local_key &key) {
      require(m_base_record_page_idx <= MAX_TUPLES_PER_PAGE);
      key.m_page_no = m_base_record_page_no;
      key.m_page_idx = m_base_record_page_idx;
    }
    void set_base_record_ref(Local_key key) {
      m_base_record_page_no = key.m_page_no;
      m_base_record_page_idx = key.m_page_idx;
    }
    Uint32 *get_null_bits(const Tablerec *tabPtrP) {
      return m_null_bits + tabPtrP->m_offsets[MM].m_null_offset;
    }

    Uint32 *get_null_bits(const Tablerec *tabPtrP, Uint32 mm) {
      return m_null_bits + tabPtrP->m_offsets[mm].m_null_offset;
    }

    Var_part_ref *get_var_part_ref_ptr(const Tablerec *tabPtrP) {
      return (Var_part_ref *)(get_disk_ref_ptr(tabPtrP) + Disk_part_ref::SZ32);
    }

    const Var_part_ref *get_var_part_ref_ptr(const Tablerec *tabPtrP) const {
      return (Var_part_ref *)(get_disk_ref_ptr(tabPtrP) + Disk_part_ref::SZ32);
    }

    Uint32 *get_end_of_fix_part_ptr(const Tablerec *tabPtrP) {
      return m_data + tabPtrP->m_offsets[MM].m_fix_header_size -
             Tuple_header::HeaderSize;
    }

    const Uint32 *get_end_of_fix_part_ptr(const Tablerec *tabPtrP) const {
      return m_data + tabPtrP->m_offsets[MM].m_fix_header_size -
             Tuple_header::HeaderSize;
    }
    
    Uint32* get_disk_ref_ptr(const Tablerec* tabPtrP) {
      return (Uint32*)(&m_first_words[0]) + tabPtrP->m_offsets[MM].m_disk_ref_offset;
    }

    const Uint32* get_disk_ref_ptr(const Tablerec* tabPtrP) const {
      return (Uint32*)(&m_first_words[0]) + tabPtrP->m_offsets[MM].m_disk_ref_offset;
    }

    static Uint32 get_mm_gci_pos(const Tablerec *tabPtrP) {
      return Tuple_header::HeaderSize + tabPtrP->get_checksum_length();
    }

    Uint32 *get_mm_gci(const Tablerec *tabPtrP) {
      /* Mandatory position even if TR_RowGCI isn't set (happens in restore */
      return m_data + tabPtrP->get_checksum_length();
    }

    Uint32 *get_dd_gci(const Tablerec *tabPtrP, Uint32 mm) {
      assert(tabPtrP->m_bits & Tablerec::TR_RowGCI);
      return m_data;
    }
  };

  /**
   * Format of varpart after insert/update
   */
  struct Varpart_copy {
    Uint32 m_len;
    Uint32 m_data[1];  // Only used for easy offset handling

    static constexpr Uint32 SZ32 = 1;
  };

  static constexpr Uint32 MAX_EXPANDED_TUPLE_SIZE_IN_WORDS =
      Tuple_header::HeaderSize +

      /* Fixpart without null bits (see below) */
      1 /* checksum */ + 1 /* GCI */ + Var_part_ref::SZ32 +
      Disk_part_ref::SZ32 +

      /* Varpart without dynamic column bits (see below) */
      1 /* Length word, only in expanded tuple */ +
      ndb_ceil_div(MAX_ATTRIBUTES_IN_TABLE + 1 /* dynamic part */, 2) +
      1 /* Dynamic bit length (8bit) plus padding */ +

      /* Diskpart */
      0 +

      /* Null bits and dynamic columns bits.  Dynamic columns do not have null
         bits so total number of bits will not be more than
         MAX_ATTRIBUTES_IN_TABLE.  But since bits are split on two parts an
         extra word for padding may be needed.
       */
      ndb_ceil_div(MAX_ATTRIBUTES_IN_TABLE, 32) + 1 +

      /* Tuple data for all parts */
      MAX_TUPLE_SIZE_IN_WORDS;

  enum When {
    KRS_PREPARE = 0,
    KRS_COMMIT = 1,
    KRS_PRE_COMMIT_BASE = 2,
    KRS_UK_PRE_COMMIT0 = KRS_PRE_COMMIT_BASE + TriggerPreCommitPass::UK_PASS_0,
    KRS_UK_PRE_COMMIT1 = KRS_PRE_COMMIT_BASE + TriggerPreCommitPass::UK_PASS_1,
    KRS_FK_PRE_COMMIT = KRS_PRE_COMMIT_BASE + TriggerPreCommitPass::FK_PASS_0
  };

  struct KeyReqStruct {
    /*
     * changeMask and var_pos_array are references bound to per-Dbtup-instance
     * scratch buffers. The reference members sit at the very start of the
     * struct; the debug poison starts at &tablePtrP and covers everything
     * after them, so the references themselves are never corrupted. The
     * scratch buffers on the owning Dbtup instance are poisoned separately
     * to catch reads of uninitialised changeMask / var_pos_array state.
     */
    KeyReqStruct(Dbtup *tup)
        : changeMask(tup->m_changeMask_scratch),
          var_pos_array(tup->m_var_pos_scratch) {
      poison_debug(tup);
      jamBuffer = tup->jamBuffer();
      m_when = KRS_PREPARE;
      m_deferred_constraints = true;
      m_disable_fk_checks = false;
      m_dbtup_ptr = tup;
      ttl_purge_window_size = 0;
      m_use_corr_factor = 0;
      m_linked_attr_data = nullptr;
      m_linked_attr_len = 0;
      ttl_now_us = 0;
      m_interpreter_input_defined = 0;
      m_interpreter_output_defined = 0;
    }

    KeyReqStruct(Dbtup *tup, When when)
        : changeMask(tup->m_changeMask_scratch),
          var_pos_array(tup->m_var_pos_scratch) {
      poison_debug(tup);
      changeMask.clear();
      jamBuffer = tup->jamBuffer();
      m_when = when;
      m_deferred_constraints = true;
      m_disable_fk_checks = false;
      m_tuple_ptr = NULL;
      m_dbtup_ptr = tup;
      ttl_purge_window_size = 0;
      m_use_corr_factor = 0;
      m_linked_attr_data = nullptr;
      m_linked_attr_len = 0;
      ttl_now_us = 0;
      m_interpreter_input_defined = 0;
      m_interpreter_output_defined = 0;
    }

    /*
     * Tag for the simple-read ctor overload below. Used to pick the
     * fast-init variant of KeyReqStruct that is safe for simple attribute
     * reads:
     *   - Dbtup::tuxReadPk    (ACC PK fetch)
     *   - Dbtup::tuxReadAttrsOpt (TUX index-key attr fetch)
     */
    struct SimpleReadTag {};

    /*
     * Fast constructor for the simple-read paths (tuxReadPk, tuxReadAttrsOpt).
     * It deliberately omits the default-init of fields that are never read on
     * those paths, trading a handful of ctor stores for correctness
     * constrained by the simple-read contract. Audited-safe omissions
     * (release-build state is stack-garbage; VM_TRACE/ERROR_INSERT
     * poison_debug fills them with 0xf3):
     *
     *   m_when                 - only read by DbtupTrigger.cpp
     *   m_deferred_constraints - only read by DbtupTrigger.cpp
     *   m_disable_fk_checks    - only read by DbtupTrigger.cpp
     *   ttl_purge_window_size  - only read by checkTTL (execTUPKEYREQ path)
     *   m_use_corr_factor      - only read when dispatching CORR_FACTOR*
     *                            pseudo-columns (scan-buffer path)
     *   m_linked_attr_data/len - only read by JoinAggInterpreter READ_LINKED
     *   m_interpreter_input_defined / m_interpreter_output_defined
     *                          - only read by the interpreter and by
     *                            READ_INTERPRETER_OUTPUT pseudo-column reads
     *
     * jamBuffer and m_dbtup_ptr are still set: the former is used by every
     * read function; the latter is reached by handle_partial_read, which is
     * unreachable on these simple-read paths (partial_size==0) but kept for
     * safety.
     */
    KeyReqStruct(Dbtup *tup, SimpleReadTag)
        : changeMask(tup->m_changeMask_scratch),
          var_pos_array(tup->m_var_pos_scratch) {
      poison_debug(tup);
      jamBuffer = tup->jamBuffer();
      m_dbtup_ptr = tup;
      ttl_now_us = 0;
    }

    /*
     * Stand-alone constructor for call paths that run OUTSIDE an LDM/query
     * thread and therefore cannot legitimately use the caller's Dbtup
     * instance (its jamBuffer belongs to the LDM thread and its scratch
     * buffers are not safe to share across threads). Currently used by
     * Dbtup::tuxReadAttrs / tuxReadAttrsOpt, which can be invoked from
     * Dbtux::mt_buildIndexFragment running on an AsyncIoThread.
     *
     * changeMask / var_pos_array bind to TU-level dummies defined in
     * DbtupIndex.cpp. The read path from these two entry points does NOT
     * touch either field (audited Apr 2026: all writers/readers live in
     * update / trigger / expand_tuple / shrink_tuple code). If that
     * invariant ever changes, this ctor must switch to caller-supplied
     * stack storage for those two fields.
     */
    KeyReqStruct(EmulatedJamBuffer *_jamBuffer)
        : changeMask(s_dummy_changeMask),
          var_pos_array(s_dummy_var_pos_array) {
      poison_debug_self();
      jamBuffer = _jamBuffer;
      m_when = KRS_PREPARE;
      m_deferred_constraints = true;
      m_disable_fk_checks = false;
      ttl_purge_window_size = 0;
      m_use_corr_factor = 0;
      m_linked_attr_data = nullptr;
      m_linked_attr_len = 0;
      ttl_now_us = 0;
      m_interpreter_input_defined = 0;
      m_interpreter_output_defined = 0;
    }

   private:
    /*
     * Poison struct members and scratch buffers in debug builds so that any
     * read of a field before it is explicitly initialised surfaces as 0xf3
     * bytes rather than whatever remained from the previous operation.
     * In release builds this compiles to nothing.
     */
    inline void poison_debug(Dbtup *tup) {
      poison_debug_self();
#if defined VM_TRACE || defined ERROR_INSERT
      std::memset(&tup->m_var_pos_scratch, 0xf3,
                  sizeof(tup->m_var_pos_scratch));
      std::memset(&tup->m_changeMask_scratch, 0xf3,
                  sizeof(tup->m_changeMask_scratch));
#else
      (void)tup;
#endif
    }

    /*
     * Poison just this struct's non-reference members (from &tablePtrP to
     * end). Used by the stand-alone ctor that has no Dbtup to poison
     * scratch buffers on.
     */
    inline void poison_debug_self() {
#if defined VM_TRACE || defined ERROR_INSERT
      char *poison_begin = reinterpret_cast<char *>(&tablePtrP);
      char *poison_end = reinterpret_cast<char *>(this) + sizeof(*this);
      std::memset(poison_begin, 0xf3, poison_end - poison_begin);
#endif
    }

    /*
     * Dummy scratch for the stand-alone ctor. Never read on the
     * tuxReadAttrs path; exists only so the two reference members have
     * something valid to bind to.
     */
    static AttributeMask s_dummy_changeMask;
    static Uint16 s_dummy_var_pos_array[2][2 * MAX_ATTRIBUTES_IN_TABLE + 1];

   public:
    /*
     * True iff this KeyReqStruct was built via the stand-alone ctor and
     * therefore has changeMask / var_pos_array bound to the shared dummy
     * buffers. Readers of either field must ndbassert(!uses_dummy_scratch())
     * to catch a regression that routes a tuxReadAttrs-path struct into
     * update / trigger / expand / shrink code.
     */
    inline bool uses_dummy_scratch() const {
      return &changeMask == &s_dummy_changeMask;
    }


    /**
     * These variables are used as temporary storage during execution of the
     * TUPKEYREQ signal.
     *
     * The first set of variables defines a number of variables needed for
     * the fix part of the tuple.
     *
     * The second part defines a number of commonly used meta data variables.
     *
     * The third part is variables needed only for updates and inserts.
     *
     * The fourth set of variables defines a set of variables needed for the
     * variable part.
     *
     * The fifth part is a long array of real lengths which is is put last
     * for cache memory reasons. This is part of the variable part and
     * contains the real allocated lengths whereas the tuple contains
     * the length of attribute stored.
     */

    /*
     * Reference members bound to per-Dbtup-instance scratch buffers. Placed at
     * the very beginning of the struct so the debug memset(0xf3) can poison
     * the rest of the struct by starting at &tablePtrP without touching these
     * reference slots (memset would otherwise corrupt them).
     */
    AttributeMask &changeMask;
    Uint16 (&var_pos_array)[2][2 * MAX_ATTRIBUTES_IN_TABLE + 1];

    Tablerec *tablePtrP;
    Fragrecord *fragPtrP;
    Operationrec *operPtrP;
    EmulatedJamBuffer *jamBuffer;
    Tuple_header *m_tuple_ptr;
    Dbtup *m_dbtup_ptr;

    /**
     * Variables often used in read of columns
     */
    Uint32 *attr_descr;
    Uint32 check_offset[2];
    Uint32 max_read;
    Uint32 out_buf_index;

    Uint32 partial_size;
    Uint32 start_partial_pos;
    /* Are we currently executing inside the interpreter? */
    bool m_write_log_memory_in_update;

    Uint32 out_buf_bits;
    Uint32 in_buf_index;

    union {
      Uint32 in_buf_len;
      Uint32 m_lcp_varpart_len;
    };
    Uint32 errorCode;  // Used in DbtupRoutines read/update functions
    bool xfrm_flag;

    /* Flag: is tuple in expanded or in shrunken/stored format? */
    bool is_expanded;
    bool m_is_lcp;
    enum When m_when;
    Uint8 m_use_corr_factor;


#ifdef ERROR_INSERT
    Uint32 instance_num;
    bool is_query_block;
#endif
    Tuple_header *m_disk_ptr;
    PagePtr m_page_ptr;
    PagePtr m_varpart_page_ptr[2]; // could be same as m_page_ptr_p
    PagePtr m_disk_page_ptr;     //
    Local_key m_row_id;
    Uint32 optimize_options;
    Uint32 m_prio_a_flag;
    Uint32 m_reorg;

    bool dirty_op;
    bool interpreted_exec;
    bool interpreted_insert;
    bool last_row;
    bool m_use_rowid;
    bool m_nr_copy_or_redo;
    /*
     * Base row read of a unique index lookup that takes no row lock (the
     * index row was read with a lock, the base row is read committed).
     * An insert of that row that is not committed here yet is reported as
     * ZTUPLE_NOT_YET_COMMITTED_ERROR instead of ZTUPLE_DELETED_ERROR.
     */
    bool m_lock_free_read;
    /*
     * TTL related (same-transaction unique-dup gap fix). True iff this op carries
     * genuine TTL-ignore provenance (OP_TTL_OWNER_CHECK_BYPASS): recovery,
     * replication apply, or explicit OO_TTL_IGNORE. When true, handleUpdateReq
     * skips the unique-index same-owner duplicate check. NOT set merely because
     * ttl_ignore == 1 (same-transaction lock visibility leaves this false).
     */
    bool m_ttl_owner_check_bypass;
    /*
     * TTL related: run an insert over an expired row (ZINSERT_TTL) with
     * insert semantics (Dblqh::TcConnectionrec::OP_TTL_INSERT_AS_INSERT).
     * handleUpdateReq then resets the row to NULL and default values before
     * it applies the insert's values.
     */
    bool m_ttl_insert_as_insert;
    bool m_deferred_constraints;
    bool m_disable_fk_checks;

    /*
     * Bit n is set when interpreter input / output slot n has been
     * defined by this operation: an input slot when the ATTRINFO input
     * parameter section supplied it, an output slot when the program
     * executed WRITE_INTERPRETER_OUTPUT on it. The slot arrays
     * (Dbtup::m_interpreter_input / c_interpreter_output) are shared
     * by all operations of the LDM thread and are never cleared, so a
     * slot not defined by this operation holds a value from an earlier
     * operation. Reading it is an error, checking the bitmap is cheaper
     * than clearing the slot arrays for each operation.
     */
    Uint32 m_interpreter_input_defined;
    Uint32 m_interpreter_output_defined;

    Signal *signal;
    Uint32 num_fired_triggers;
    Uint32 no_exec_instructions;
    Uint32 frag_page_id;
    Uint32 hash_value;
    Uint32 gci_hi;
    Uint32 gci_lo;
    Uint32 log_size;
    Uint32 read_length;
    Uint32 attrinfo_len;
    Uint32 tc_operation_ptr;
    Uint32 trans_id1;
    Uint32 trans_id2;
    Uint32 TC_index;
    // next 2 apply only to attrids >= 64 (zero otherwise)
    BlockReference TC_ref;
    BlockReference rec_blockref;

    struct Var_data {
      /*
        These are the pointers and offsets to the variable-sized part of the row
        (static part, alwways stored even if NULL). They are used both for
        expanded and shrunken form, with different values to allow using the
        same read/update code for both forms.
      */
      char *m_data_ptr;
      Uint16 *m_offset_array_ptr;
      Uint16 m_var_len_offset;
      Uint16 m_max_var_offset;
      Uint16 m_max_dyn_offset;

      /* These are the pointers and offsets to the dynamic part of the row. */

      /* Pointer to the start of the bitmap for the dynamic part of the row. */
      char *m_dyn_data_ptr;
      /* Number of 32-bit words in dynamic part (stored/shrunken format). */
      Uint32 m_dyn_part_len;
      /*
        Pointer to array with one element for each dynamic attribute (both
        variable and fixed size). Each value is the offset from the end of the
        bitmap to the start of the data for that attribute.
      */
      Uint16 *m_dyn_offset_arr_ptr;
      /*
        Offset from m_dyn_offset_array_ptr of array with one element for each
        dynamic attribute. Each value is the offset to the end of data for that
        attribute, so the difference to m_dyn_offset_array_ptr elements provides
        the data lengths.
      */
      Uint16 m_dyn_len_offset;
    } m_var_data[2];

    /*
     * A bitmap where a set bit means that the operation has
     * supplied a value for this column
     */
    OperationrecPtr prevOpPtr;
    Dblqh *m_lqh;

    Uint32 scan_op_i;
    void* scan_rec;
    Uint32 agg_curr_batch_size_rows;
    Uint32 agg_curr_batch_size_bytes;
    Uint32 agg_n_res_recs;
    Uint32 m_join_agg_state_key;  // Pool index for join agg state (RNIL if none)
    /* RONDB-1167: the row is of the leaf scan of an existence join
     * (Dblqh::ScanRecord::m_join_agg_existence): handleJoinAggRow() does
     * not give it to the aggregation. */
    bool m_join_agg_existence;
    /* Aggregation on a primary-key read (RONDB-1124 WP-F F1b): key
     * operations only, copied from Dblqh::TcConnectionrec::m_agg_read. */
    Uint32 m_agg_read;
    Uint32 ttl_purge_window_size;

    /**
     * Linked attribute data from a pushed-join parent row.
     * Set by the AggInterpreter before calling interpreterNextLab() for
     * embedded interpreter sections that need READ_LINKED_TO_MEM.
     * Format: sequence of [tableId, schemaVersion, AttrHeader, data...] entries.
     */
    const Uint32* m_linked_attr_data;
    Uint32 m_linked_attr_len;
    Uint64 ttl_now_us;  // per-scan-batch UTC "now" from DBLQH, microseconds
                        // since 1970; 0 = read the clock in checkTTL (PK
                        // ops, unsampled scans)
  };

  friend struct Undo_buffer;
  Undo_buffer c_undo_buffer;

  /*
   No longer used:
   Implemented by shift instructions in subroutines instead

  struct TupHeadInfo {
    struct BitPart {
      unsigned int disk_indicator : 1;
      unsigned int var_part_loc_ind : 1;
      unsigned int initialised : 1;
      unsigned int not_used_yet : 5;
      unsigned int no_var_sized : 8;
      unsigned int tuple_version : 16;
    };
    union {
      Uint32 all;
      BitPart bit_part;
    };
  };
  */

  struct ChangeMask {
    Uint32 m_cols;
    Uint32 m_mask[1];

    const Uint32 *end_of_mask() const { return end_of_mask(m_cols); }
    const Uint32 *end_of_mask(Uint32 cols) const {
      return m_mask + ((cols + 31) >> 5);
    }

    Uint32 *end_of_mask() { return end_of_mask(m_cols); }
    Uint32 *end_of_mask(Uint32 cols) { return m_mask + ((cols + 31) >> 5); }
  };

  // updateAttributes module
  Uint32 terrorCode;

 public:
  Dbtup(Block_context &, Uint32 instanceNumber = 0, Uint32 blockNo = DBTUP);
  ~Dbtup() override;

  /*
   * TUX uses physical tuple address when talking to ACC and LQH.
   */
  void tuxGetTupAddr(Uint32 pageId, Uint32 pageOffset,
                     Uint32& lkey1, Uint32& lkey2);

  /*
   * TUX index in TUP has single Uint32 array attribute which stores an
   * index node.  TUX reads and writes the node directly via pointer.
   */
  int tuxAllocNode(EmulatedJamBuffer*,
                   Uint32* fragPtrP,
                   Uint32* tablePtrP,
                   Uint32& pageId,
                   Uint32& pageOffset,
                   Uint32*& node);
  void tuxFreeNode(Uint32* fragPtrP,
                   Uint32* tablePtrP,
                   Uint32 pageId,
                   Uint32 pageOffset,
                   Uint32* node);
  void tuxGetNode(Uint32 attrDataOffset, Uint32 tuxFixHeaderSize, Uint32 pageId,
                  Uint32 pageOffset, Uint32 *&node);

  /*
   * TUX reads primary table attributes for index keys.  Tuple is
   * specified by location of original tuple and version number.  Input
   * is attribute ids in AttributeHeader format.  Output is attribute
   * data with headers.  Uses readAttributes with xfrm option set.
   * After wl4163, xfrm is not set.
   * Returns number of words or negative (-terrorCode) on error.
   */
  int tuxReadAttrs(EmulatedJamBuffer*,
                   Uint64 fragPtrI,
                   Uint32 pageId,
                   Uint32 pageOffset,
                   Uint32 tupVersion,
                   const Uint32* attrIds,
                   Uint32 numAttrs,
                   Uint32* dataOut);
  /**
   * Called from MT-build of ordered indexes. Inlined here so the single
   * caller (Dbtux::readKeyAttrs) can avoid the cross-TU bl and argument
   * marshalling.
   */
  ALWAYS_INLINE int tuxReadAttrsOpt(EmulatedJamBuffer *jamBuf, Uint32 *fragPtrP,
                             Uint32 *tablePtrP, Uint32 pageId,
                             Uint32 pageIndex, Uint32 tupVersion,
                             const Uint32 *attrIds, Uint32 numAttrs,
                             Uint32 *dataOut) {
    thrjamEntryDebug(jamBuf);
    /*
     * Use the stand-alone ctor: mt_buildIndexFragment calls this on an
     * AsyncIoThread, where `this->jamBuffer()` would be the LDM thread's
     * jam (wrong thread). jamBuf is the running thread's TLS jam.
     */
    KeyReqStruct req_struct(jamBuf);
    Tablerec *regTabPtr = (Tablerec *)tablePtrP;
    /*
     * Build a Local_key on the stack rather than a full Operationrec.
     * The *_simple_read setup helpers only need the tuple location;
     * that avoids ~0x70 bytes of tmpOp stack + ~8 wasted init stores
     * (m_magic, bitfield q0, op_type bits, sentinel halfwords). File no.
     * is not touched by get_ptr on this path.
     */
    Local_key tuple_loc;
    tuple_loc.m_page_no = pageId;
    tuple_loc.m_page_idx = pageIndex;

    setup_fixed_tuple_ref_simple_read(&req_struct, &tuple_loc, regTabPtr);
    req_struct.m_lqh = c_lqh;
    req_struct.tablePtrP = regTabPtr;
    req_struct.fragPtrP = (Fragrecord *)fragPtrP;
    setup_fixed_part_simple_read(&req_struct, regTabPtr);

    /*
     * Fast path: tuple version matches what the caller expects, so skip the
     * operation-list walk and go straight to prepare_read + readAttributes.
     * The slow path (version mismatch, requiring a walk of the operation
     * chain to locate the right copy-tuple) stays out-of-line in
     * tuxReadAttrsCommon so the common case doesn't pay for it.
     */
    if (likely(req_struct.m_tuple_ptr->get_tuple_version() == tupVersion)) {
      prepare_read(&req_struct, req_struct.tablePtrP, false);
      return readAttributes(&req_struct, attrIds, numAttrs, dataOut, ZNIL);
    }
    return tuxReadAttrsCommon(req_struct, attrIds, numAttrs, dataOut,
                              tupVersion);
  }
  int tuxReadAttrsCurr(EmulatedJamBuffer*,
                       const Uint32* attrIds,
                       Uint32 numAttrs,
                       Uint32* dataOut,
                       Uint32 tupVersion);
  int tuxReadAttrsCommon(KeyReqStruct &req_struct,
                         const Uint32* attrIds,
                         Uint32 numAttrs,
                         Uint32* dataOut,
                         Uint32 tupVersion);

  /*
   * TUX reads primary key without headers into an array of words. Used
   * for md5 summing and when returning keyinfo. Returns number of
   * words or negative (-terrorCode) on error.
   */
  int tuxReadPk(Uint32 *fragPtrP, Uint32 *tablePtrP, Uint32 pageId,
                Uint32 pageOffset, Uint32 *dataOut, bool xfrmFlag);

  /*
   * ACC reads primary key without headers into an array of words.  At
   * this point in ACC deconstruction, ACC still uses logical references
   * to fragment and tuple.
   *
   * Defined inline so cross-block callers (Dbacc::readTablePk,
   * Dblqh) merge the fragPageId→real pageId translation and the
   * tuxReadPk call at the caller site, eliminating the trampoline frame.
   */
  inline int accReadPk(Uint32 fragPageId, Uint32 pageIndex, Uint32 *dataOut,
                       bool xfrmFlag) {
    jamEntryDebug();
    // Cache the two prepare_* pointers in locals so the compiler can keep
    // them in callee-saved registers across the getRealpid call instead of
    // reloading prepare_fragptr.p from Dbtup's memory afterwards. Both
    // pointers are stable for the duration of the operation.
    Fragrecord *const fragPtrP = prepare_fragptr.p;
    Tablerec *const tabPtrP = prepare_tabptr.p;
    Uint32 pageId = getRealpid(fragPtrP, fragPageId);

    /*
     * Issue speculative prefetches of the tuple's first two cache lines
     * (the first holds m_header_bits and the start of the fixed part; the
     * second holds further fixed columns — most tuples span at least two
     * lines). These run in parallel with the bl to tuxReadPk, its prologue
     * (~13 register saves) and the KeyReqStruct init (~15 stores), hiding
     * tuple-miss latency on cold rows. Bounds are not re-checked here;
     * tuxReadPk does the real check and a stray prefetch has no side
     * effects.
     *
     *   tuple_data = (Uint32 *)memBase
     *              + pageId * (32 KB / 4)
     *              + Tup_fixsize_page::HEADER_WORDS
     *              + pageIndex
     * which matches what tuxReadPk's get_ptr expands to internally. The
     * second prefetch adds one cache line (16 Uint32s = 64 B).
     */
    {
      static constexpr Uint32 PAGE_WORDS = 8192;  // 32 KB page as Uint32s
      static constexpr Uint32 HEADER_WORDS = 32;  // Tup_fixsize_page header
      static constexpr Uint32 CL_WORDS = 16;      // 64 B cache line
      const Uint32 *memBase = (const Uint32 *)c_page_pool.getArrayPtr();
      const Uint32 *tuple_data =
          memBase + pageId * PAGE_WORDS + HEADER_WORDS + pageIndex;
      NDB_PREFETCH_READ(const_cast<Uint32 *>(tuple_data));
      NDB_PREFETCH_READ(const_cast<Uint32 *>(tuple_data + CL_WORDS));
    }

    return tuxReadPk((Uint32 *)fragPtrP, (Uint32 *)tabPtrP, pageId, pageIndex,
                     dataOut, xfrmFlag);
  }

  inline Uint32 get_tuple_operation_ptr_i() {
    Tuple_header *tuple_ptr = (Tuple_header *)prepare_tuple_ptr;
    return tuple_ptr->m_operation_ptr_i;
  }
  /*
   * TUX checks if tuple is visible to scan.
   */
  bool tuxQueryTh(Uint32 opPtrI, Uint32 tupVersion, Uint32 transId1,
                  Uint32 transId2, bool dirty, Uint32 savepointId);

  int load_diskpage(Signal*,
                    Uint32 opRec,
		    Uint32 lkey1,
                    Uint32 lkey2,
                    Uint32 flags);

  int load_extra_diskpage(Signal*, Uint32, Uint32);

  int load_diskpage_scan(Signal*,
                         Uint32 opRec,
			 Uint32 lkey1,
                         Uint32 lkey2,
                         Uint32 tux_flags,
                         Uint32 disk_flag);

  void start_restore_table(Uint32 tableId);
  void complete_restore_table(Uint32 tableId);
  void complete_restore_fragment(Signal *, Uint32 ref, Uint32 data,
                                 Uint32 restoredLcpId,
                                 Uint32 restoredLocalLcpId,
                                 Uint32 maxGciCompleted, Uint32 maxGciWritten,
                                 Uint32 tableId, Uint32 fragmentId);
  Uint32 get_max_lcp_record_size(Uint32 tableId);
  
  int nr_read_pk(Uint64 fragPtr, const Local_key*, Uint32* dataOut, bool&copy);
  int nr_update_gci(Uint64 fragPtr,
                    const Local_key*,
                    Uint32 gci,
                    bool tuple_exists);
  int nr_delete(Signal*,
                Uint32,
                Uint64 fragPtrI,
                const Local_key*,
                Uint32 gci);

  void nr_delete_page_callback(Signal *, Uint32 op, Uint32 page);
  void nr_delete_log_buffer_callback(Signal *, Uint32 op, Uint32 page);

  bool get_frag_info(Uint32 tableId, Uint32 fragId, Uint32 *maxPage);

  void execSTORED_PROCREQ(Signal *signal);

  void start_lcp_scan(Uint32 tableId, Uint32 fragmentId, Uint32 &max_page_cnt);
  void stop_lcp_scan(Uint32 tableId, Uint32 fragmentId, bool lcp_error);
  void lcp_frag_watchdog_print(Uint32 tableId, Uint32 fragmentId);

  Uint64 get_restore_row_count(Uint32 tableId, Uint32 fragmentId);
  void get_lcp_frag_stats(Uint64 fragPtrI,
                          Uint32 startGci,
                          Uint32 & maxPageCount,
                          Uint64 & row_count,
                          Uint64 & prev_row_count,
                          Uint64 & row_change_count,
                          Uint64 & memory_used_in_bytes,
                          bool reset_flag);

  // Statistics about fragment memory usage.
  struct FragStats {
    Uint64 committedRowCount;
    Uint64 committedChanges;
    // Size of fixed-size part of record.
    Uint32 fixedRecordBytes;
    // Page size (32k, see File_formats::NDB_PAGE_SIZE).
    Uint32 pageSizeBytes;
    // Number of fixed-size parts that fits in each page.
    Uint32 fixedSlotsPerPage;
    // Number of pages allocated for storing fixed-size parts.
    Uint64 fixedMemoryAllocPages;
    // Number of pages allocated for storing var-size parts.
    Uint64 varMemoryAllocPages;
    /**
      Number of bytes for storing var-size parts that are allocated but not yet
      used.
    */
    Uint64 varMemoryFreeBytes;
    // Number of fixed-size elements (i.e. number of rows.)
    Uint64 fixedElemCount;
    /**
      Number of var-size elements. There will be one for each row that has at
      least one non-null var-size field (varchar/varbinary/blob).
     */
    Uint64 varElemCount;
    // Size of the page map (DynArr256) that maps from logical to physical
    // pages.
    Uint64 logToPhysMapAllocBytes;
  };

  const FragStats get_frag_stats(Uint64 fragPtrI) const;
  void get_frag_memory(Uint64 fragPtrI,
                       Uint64 & mem_bytes,
                       Uint64 & free_mem_bytes,
                       Uint64 & disk_bytes,
                       Uint64 & free_disk_bytes);

  /**
   * [NODE-START] step 11: fragments done/total of the index being
   * built and the fragment builds running right now (the offline build
   * hands up to BuildIndexThreads fragments to the NDBFS threads).
   */
  void nsl_build_index_progress(Uint32 &indexId, Uint32 &fragsDone,
                                Uint32 &fragsTotal, Uint32 &building);

 private:
  BLOCK_DEFINES(Dbtup);

 public:
  void execTUP_ABORTREQ(Signal *signal);
  void execTUP_WRITELOG_REQ(Signal *signal);
  void execTUP_DEALLOCREQ(Signal *signal);
  void do_tup_abortreq(Signal *, Uint32 flags);

 private:
  // Transit signals
  void execDEBUG_SIG(Signal *signal);
  void execCONTINUEB(Signal *signal);

  // Received signals
  void execDUMP_STATE_ORD(Signal *signal);
  void execSEND_PACKED(Signal *signal);
  void execSTTOR(Signal *signal);
  void execTUP_LCPREQ(Signal *signal);
  void execEND_LCPREQ(Signal *signal);
  void execSTART_RECREQ(Signal *signal);
  void execMEMCHECKREQ(Signal *signal);
  void execTUPSEIZEREQ(Signal *signal);

  void execCREATE_TAB_REQ(Signal *);
  void execTUP_ADD_ATTRREQ(Signal *signal);
  void execTUPFRAGREQ(Signal *signal);
  void execTUP_COMMITREQ(Signal *signal);
  void execNDB_STTOR(Signal *signal);
  void execREAD_CONFIG_REQ(Signal *signal);
  void execDROP_TAB_REQ(Signal *signal);
  void execALTER_TAB_REQ(Signal *signal);
  void execNODE_FAILREP(Signal *signal);

  void execDROP_FRAG_REQ(Signal *);

  // Ordered index related
  void execBUILD_INDX_IMPL_REQ(Signal *signal);
  void execBUILD_INDX_IMPL_REF(Signal *signal);
  void execBUILD_INDX_IMPL_CONF(Signal *signal);
  void buildIndex(Signal *signal, Uint32 buildPtrI);
  void buildIndexReply(Signal *signal, const BuildIndexRec *buildRec);
  void buildIndexOffline(Signal *signal, Uint32 buildPtrI);
  void buildIndexOffline_table_readonly(Signal *signal, Uint32 buildPtrI);
  void execALTER_TAB_CONF(Signal *);

  // Tup scan
  void execACC_SCANREQ(Signal *signal);
  void execNEXT_SCANREQ(Signal *signal);
  void execACC_CHECK_SCAN(Signal *signal);
  void execACCKEYCONF(Signal *signal);
  void execACCKEYREF(Signal *signal);
  void execACC_ABORTCONF(Signal *signal);

  // Drop table
  void execFSREMOVEREF(Signal *);
  void execFSREMOVECONF(Signal *);
  void execFSOPENREF(Signal *);
  void execFSOPENCONF(Signal *);
  void execFSREADREF(Signal *);
  void execFSREADCONF(Signal *);
  void execFSCLOSEREF(Signal *);
  void execFSCLOSECONF(Signal *);

  void execDBINFO_SCANREQ(Signal *);
  void execSUB_GCP_COMPLETE_REP(Signal *);

#ifdef ERROR_INSERT
  /* Functions to find bugs in TUP commit code */
  /**
   * These variables are first used uninitialised by design, this creates
   * a bit of randomness in the testing.
   */
  Uint32 m_delayed_commit;
  Uint32 m_continue_report_commit_counter;
  bool check_delayed_commit(Signal *, TupCommitReq *, Uint32);

  /**
   * Copy tuple allocation counter for leak detection.
   * Incremented in alloc_copy_tuple, decremented in free_copy_tuple.
   * Used via DumpStateOrd: TupSaveCopyTupleCount saves, and
   * TupCheckCopyTupleCount verifies count matches saved value.
   */
  Uint64 m_copy_tuple_alloc_count;
  Uint64 m_copy_tuple_saved_count;

  /* Join-aggregation rows fed by this thread, counted only while error
   * insert 4041 (intermittent group eviction) is active. */
  Uint32 m_join_agg_evict_row_count;
#endif
  void set_commit_started(Uint32 leaderOperPtrI);
  void set_commit_performed(OperationrecPtr firstOperPtr, Fragrecord *fragPtrP);
  void continue_report_commit_performed(Signal *, Uint32 firstOperPtrI);
  void send_continue_report_commit_performed(Signal *, Uint32 nextOp);
  void report_commit_performed(Signal *, OperationrecPtr &firstOperPtr,
                               Uint32 max_commits, Fragrecord *fragPtrP);

 public:
#define ZTUP_COMMITTED 0
#define ZTUP_NOT_COMMITTED 1
#define ZTUP_WAIT_COMMIT 2
  Uint32 exec_prepare_tup_commit(Uint32 regOperPtrI);

  Uint32 exec_tup_commit(Signal *signal);

 private:
#define ZDISK_PAGE_READY_FOR_COMMIT 0
#define ZDISK_PAGE_NOT_READY_FOR_COMMIT 1
  Uint32 prepare_disk_page_for_commit(Signal *signal,
                                      OperationrecPtr regOperPtr,
                                      Tuple_header *tuple_ptr,
                                      Ptr<GlobalPage> & diskPagePtr,
                                      Tablerec *regTabPtr);

  void execute_real_commit(Signal *signal, KeyReqStruct &req_struct,
                           PagePtr tupPagePtr, Ptr<GlobalPage> diskPagePtr);

  void get_execute_commit_operation(OperationrecPtr &executeOperPtr);

  void finalize_commit(Operationrec *regOperPtrP, Fragrecord *fragPtrP);

  //------------------------------------------------------------------
  //------------------------------------------------------------------
  // Methods to handle execution of TUPKEYREQ + ATTRINFO.
  //
  // Module Execution Manager
  //
  // The TUPKEYREQ signal is central to this block. This signal is used
  // by everybody that needs to read data residing in DBTUP. The data is
  // read using an interpreter approach.
  //
  // Operations only needing to read execute a simplified version of the
  // interpreter where the only instruction is read Attribute to send.
  // Operations only needing to update the record (insert or update)
  // execute a simplified version of the interpreter where the only
  // instruction is write Attribute.
  //
  // Currently TUPKEYREQ is used in the following situations.
  // 1) Normal transaction execution. Can be any of the types described
  //    below.
  // 2) Execution of fragment redo log during system restart.
  //    In this situation there will only be normal updates, inserts
  //    and deletes performed.
  // 3) A special type of normal transaction execution is to write the
  //    records arriving from the primary replica in the node restart
  //    processing. This will always be normal write operations which
  //    are translated to inserts or updates before arriving to TUP.
  // 4) Scan processing. The scan processing will use normal reads or
  //    interpreted reads in their execution. There will be one TUPKEYREQ
  //    signal for each record processed.
  // 5) Copy fragment processing. This is a special type of scan used in the
  //    primary replica at system restart. It reads the entire reads and
  //    converts those to writes to the starting node. In this special case
  //    LQH acts as an API node and receives also the ATTRINFO sent in the
  //    TRANSID_AI signals.
  //
  // Signal Diagram:
  //
  // In Signals:
  // -----------
  //
  // ---> TUPKEYREQ
  // A single TUPKEYREQ is received.  The TUPKEYREQ can contain an I-value
  // for a long section containing AttrInfo words.  Delete requests usually
  // contain no AttrInfo, and requests referencing a stored procedure (e.g.
  // scan originated requests) do not contain AttrInfo.
  //
  // The total size of the ATTRINFO is not allowed to be more than 16384 words.
  // There is always one and only one TUPKEYREQ.
  //
  // Response Signals (successful case):
  //
  // Simple/Dirty Read Operation
  // ---------------------------
  //
  // <---- TRANSID_AI (to API)
  // ...
  // <---- TRANSID_AI (to API)
  // <---- READCONF   (to API)
  // <---- TUPKEYCONF (to LQH)
  // There is always exactly one READCONF25 sent last. The number of
  // TRANSID_AI is dependent on how much that was read. The maximum size
  // of the ATTRINFO sent back is 16384 words. The signals are sent
  // directly to the application with an address provided by the
  // TUPKEYREQ signal.
  // A positive response signal is also sent to LQH.
  //
  // Normal Read Operation
  // ---------------------
  //
  // <---- TRANSID_AI (to API)
  // ...
  // <---- TRANSID_AI (to API)
  // <---- TUPKEYCONF (to LQH)
  // The number of TRANSID_AI is dependent on how much that was read.
  // The maximum size of the ATTRINFO sent back is 16384 words. The
  // signals are sent directly to the application with an address
  // provided by the TUPKEYREQ signal.
  // A positive response signal is also sent to LQH.
  //
  // Normal update/insert/delete operation
  // -------------------------------------
  //
  // <---- TUPKEYCONF
  // After successful updating of the tuple LQH is informed of this.
  //
  // Delete with read
  // ----------------
  //
  // Will behave as a normal read although it also prepares the
  // deletion of the tuple.
  //
  // Interpreted Update
  // ------------------
  //
  // <---- TRANSID_AI (to API)
  // ...
  // <---- TRANSID_AI (to API)
  // <---- TUP_ATTRINFO (to LQH)
  // ...
  // <---- TUP_ATTRINFO (to LQH)
  // <---- TUPKEYCONF (to LQH)
  //
  // The interpreted Update contains five sections:
  // The first section performs read Attribute operations
  // that send results back to the API.
  //
  // The second section executes the interpreted program
  // where data from attributes can be updated and it
  // can also read attribute values into the registers.
  //
  // The third section performs unconditional updates of
  // attributes.
  //
  // The fourth section can read the attributes to be sent to the
  // API after updating the record.
  //
  // The fifth section contains subroutines used by the interpreter
  // in the second section.
  //
  // All types of interpreted programs contains the same five sections.
  // The only difference is that only interpreted updates can update
  // attributes. Interpreted inserts are not allowed.
  //
  // Interpreted Updates have to send back the information about the
  // attributes they have updated. This information will be shipped to
  // the log and also to any other replicas. Thus interpreted updates
  // are only performed in the primary replica. The fragment redo log
  // in LQH will contain information so that normal update/inserts/deletes
  // can be performed using TUPKEYREQ.
  //
  // Interpreted Read
  // ----------------
  //
  // From a signalling point of view the Interpreted Read behaves as
  // as a Normal Read. The interpreted Read is often used by Scan's.
  //
  // Interpreted Delete
  // ------------------
  //
  // <---- TUPKEYCONF
  // After successful preparation to delete the tuple LQH is informed
  // of this.
  //
  // Interpreted Delete with Read
  // ----------------------------
  //
  // From a signalling point of view an interpreted delete with read
  // behaves as a normal read.
  //
  // Continuation after successful case:
  //
  // After a read of any kind the operation record is ready to be used
  // again by a new operation.
  //
  // Any updates, inserts or deletes waits for either of two messages.
  // A commit specifying that the operation is to be performed for real
  // or an abort specifying that the operation is to be rolled back and
  // the record to be restored in its original format.
  //
  // This is handled by the module Transaction Manager.
  //
  // Response Signals (unsuccessful case):
  //
  // <---- TUPKEYREF (to LQH)
  // A signal is sent back to LQH informing about the unsuccessful
  // operation. In this case TUP waits for an abort signal to arrive
  // before the operation record is ready for the next operation.
  // This is handled by the Transaction Manager.
  //------------------------------------------------------------------
  //------------------------------------------------------------------

  // *****************************************************************
  // Signal Reception methods.
  // *****************************************************************
  //------------------------------------------------------------------
  //------------------------------------------------------------------
 public:
  bool execTUPKEYREQ(Signal *signal, void *_lqhOpPtrP, void *_lqhScanPtrP);
  /**
   * Prepare for execTUPKEYREQ by prefetching row and preparing
   * some variables as part of row address calculation.
   */
  void prepareTUPKEYREQ(Uint32 page_id,
                        Uint32 page_idx,
                        Uint64 fragPtrI);
  void prepare_scanTUPKEYREQ(Uint32 page_id, Uint32 page_idx);
  void prepare_scan_tux_TUPKEYREQ(Uint32 page_id, Uint32 page_idx);
  void prepare_op_pointer(Uint32 opPtrI,
                          Dbtup::Operationrec *opPtrP);
  void set_disk_callback_page(Uint32 page_id);
  void prepare_tab_pointers(Uint64 fragPtrI);
  void prepare_tab_pointers_acc(Uint32 table_id, Uint32 frag_id);
  void get_all_tup_ptrs(Uint64 indexFragPtrI,
                        Uint64 tableFragPtrI,
                        Uint32** index_fragptr,
                        Uint32** index_tabptr,
                        Uint32** real_fragptr,
                        Uint32** real_tabptr,
                        Uint32& attrDataOffset,
                        Uint32& tuxFixHeaderSize);
  Uint32 get_current_frag_page_id();
private:
  void disk_page_load_extra_callback(Signal*, Uint32 op, Uint32 page);
  void disk_page_load_callback(Signal*, Uint32 op, Uint32 page);
  void disk_page_load_scan_callback(Signal*, Uint32 op, Uint32 page);

  // Trigger signals
  //------------------------------------------------------------------
  //------------------------------------------------------------------
  void execCREATE_TRIG_IMPL_REQ(Signal *signal);

  //------------------------------------------------------------------
  //------------------------------------------------------------------
  void execDROP_TRIG_IMPL_REQ(Signal *signal);

  /**
   * Deferred triggers execute when execFIRE_TRIG_REQ
   *   is called
   */
  void execFIRE_TRIG_REQ(Signal* signal);
  void sendFIRE_TRIG_ORD(Signal* signal);
  void sendBatchedFIRE_TRIG_ORD(Signal* signal,
                                Uint32 ref,
                                Uint32 siglen,
                                SectionHandle* handle);
  void sendBatchedFIRE_TRIG_ORD(Signal* signal,
                                Uint32 ref,
                                Uint32 siglen,
                                LinearSectionPtr ptr[],
                                Uint32 nptr);

  /*
   * TTL row-expiry check. var_data_prepared says whether the caller has
   * already derived the var/dyn row metadata in req_struct->m_var_data
   * (prepare_read()): true on the read path, false on the write paths
   * (UPDATE/DELETE/converted upsert), where checkTTL prepares it itself
   * iff the TTL column is DYNAMIC-format and must go through
   * readAttributes().
   */
  int checkTTL(Tablerec* regTabPtr,
               KeyReqStruct *req_struct,
               bool var_data_prepared,
               bool* has_error,
               int* err_no);

  /*
   * TTL Bug #2 same-owner check for a converted ZINSERT_TTL on a unique
   * hash-index table. Returns 0 to allow the in-place overwrite (same base-row
   * owner), -1 with terrorCode set otherwise. See the definition in
   * DbtupExecQuery.cpp; must be called after the tuple expand/copy.
   */
  int ttlUniqueIndexSameOwnerCheck(KeyReqStruct *req_struct,
                                   Tablerec *regTabPtr);

  void PrepareAccLockReq4RAL(void* scan_rec,
                             Signal* signal);
// *****************************************************************
// Setting up the environment for reads, inserts, updates and deletes.
// *****************************************************************
//------------------------------------------------------------------
//------------------------------------------------------------------
  int handleReadReq(Signal* signal,
                    Operationrec* regOperPtr,
                    Tablerec* regTabPtr,
                    KeyReqStruct* req_struct);

//------------------------------------------------------------------
//------------------------------------------------------------------
  int handleUpdateReq(Signal* signal,
                      Operationrec* regOperPtr,
                      Fragrecord* regFragPtr,
                      Tablerec* regTabPtr,
                      KeyReqStruct* req_struct,
		      bool disk);

//------------------------------------------------------------------
//------------------------------------------------------------------
  int handleInsertReq(Signal* signal,
                      Ptr<Operationrec> regOperPtr,
                      FragrecordPtr,
                      Tablerec* regTabPtr,
                      KeyReqStruct* req_struct,
                      Local_key ** accminupdateptr,
                      bool is_refresh);

//------------------------------------------------------------------
//------------------------------------------------------------------
  int handleDeleteReq(Signal* signal,
                      Operationrec* regOperPtr,
                      Fragrecord* regFragPtr,
                      Tablerec* regTabPtr,
                      KeyReqStruct* req_struct,
		      bool disk);

  int handleRefreshReq(Signal* signal,
                       Ptr<Operationrec>,
                       FragrecordPtr,
                       Tablerec*,
                       KeyReqStruct*,
                       bool disk);

//------------------------------------------------------------------
//------------------------------------------------------------------
  int  updateStartLab(Signal* signal,
                      Operationrec* regOperPtr,
                      Fragrecord* regFragPtr,
                      Tablerec* regTabPtr,
                      KeyReqStruct* req_struct);

// *****************************************************************
// Interpreter Handling methods.
// *****************************************************************

//------------------------------------------------------------------
//------------------------------------------------------------------
  int interpreterStartLab(Signal* signal,
                          KeyReqStruct *req_struct);

//------------------------------------------------------------------
//------------------------------------------------------------------
  Uint32 brancher(Uint32, Uint32);
  int interpreterNextLab(Signal *signal, KeyReqStruct *req_struct,
                         Uint32 *mainProgram,
                         Uint32 TmainProgLen, Uint32 *subroutineProg,
                         Uint32 TsubroutineLen, Uint32 *tmpArea,
                         Uint32 tmpAreaSz);

public:
  /**
   * InterpreterContext — nested struct defined in DbtupExecQuery.cpp.
   *
   * Holds references to the loop-local state of interpreterNextLab so
   * that the extracted case handlers (static member functions of this
   * nested struct) can access interpreter state uniformly. Being a
   * nested type of Dbtup, the struct's static members can access
   * Dbtup's private members (brancher, tupkeyErrorLab, TUPKEY_abort, …)
   * via the ctx.tup pointer — from C++11 onwards, nested classes have
   * the same access rights as other members of the enclosing class.
   *
   * Declared public so that InterpreterHandler function-pointer typedef
   * and the dispatch tables in DbtupExecQuery.cpp can name the type.
   */
  struct InterpreterContext;

  /* Handler function-pointer type for the jump-table interpreter.
   * Defined here (not just in DbtupExecQuery.cpp) so interpreter
   * method signatures on Dbtup can name it. */
  typedef int (*InterpreterHandler)(InterpreterContext &ctx);

  /* INTERPRETER_FILTER_REJECT is returned by interpreterJumpTable in
   * IFLAG_REJECT_RETURNS_NEG mode when a row fails its WHERE clause
   * (EXIT_REFUSE in filter mode).  Picked far below any 16-bit error
   * code range so it can never collide with a handler's -error_code
   * return. */
  static constexpr int INTERPRETER_FILTER_REJECT = -0x7FFFFFFF;

  /* Mode flags for interpreterJumpTable.
   *
   *   IFLAG_REJECT_RETURNS_NEG — EXIT_REFUSE returns
   *       INTERPRETER_FILTER_REJECT instead of aborting the tuple
   *       operation (which has no meaning when running against a
   *       synthetic CTE row).  Implicit in the CTE filter path.
   *
   *   IFLAG_DISALLOW_BACKWARD_JUMPS — after every handler dispatch,
   *       check that the new TprogramCounter is past the
   *       pre-dispatch value (a branch of offset 0 lands on itself);
   *       violations set ZBACKWARD_JUMP_NOT_ALLOWED and return -1.
   *       Combined with a handler table that omits CALL / RETURN,
   *       this makes the program provably terminating — so the
   *       16000-instruction fuse is dropped in this mode for the
   *       aggregation interpreter's embedded programs.
   */
  enum InterpreterJumpTableFlags {
    IFLAG_REJECT_RETURNS_NEG       = 0x1,
    IFLAG_DISALLOW_BACKWARD_JUMPS  = 0x2,
  };

  /**
   * interpreterJumpTable — run an interpreter program via a
   * caller-supplied function-pointer dispatch table.
   *
   * Three call sites, each with its own handler table and mode
   * flags:
   *   1. CTE filter (execCTE_LOOKUP_REQ, cteScanAggFeed,
   *      cteScanEmitResults) — table s_cte_filter_handlers +
   *      IFLAG_REJECT_RETURNS_NEG.  Wrapper:
   *      Dbtup::interpreterFilterCte.
   *   2. Aggregation interpreter embedded programs
   *      (AggInterpreter::ProcessRec) — table s_agg_interp_handlers +
   *      IFLAG_DISALLOW_BACKWARD_JUMPS.
   *
   * Return values:
   *   >= 0                          — ACCEPT / normal exit
   *   INTERPRETER_FILTER_REJECT     — filter REJECT (requires
   *                                   IFLAG_REJECT_RETURNS_NEG;
   *                                   produced by handleExitRefuseCte)
   *   -1                            — interpreter error (terrorCode set)
   *
   * Caller is responsible for setting up req_struct with
   * m_linked_attr_data, m_linked_attr_len, no_exec_instructions = 0,
   * log_size = 0 before calling.
   */
  int interpreterJumpTable(Signal *signal, KeyReqStruct *req_struct,
                           Uint32 *mainProgram, Uint32 TmainProgLen,
                           Uint32 *subroutineProg, Uint32 TsubroutineLen,
                           Uint32 *tmpArea, Uint32 tmpAreaSz,
                           const InterpreterHandler *handlerTable,
                           Uint32 flags,
                           const Register *aggRegisters = nullptr,
                           Uint32 aggRegistersLoaded = 0);

  /* Thin wrapper preserved for the CTE filter call sites from
   * Phase A/B.  Calls interpreterJumpTable with s_cte_filter_handlers
   * and IFLAG_REJECT_RETURNS_NEG. */
  int interpreterFilterCte(Signal *signal, KeyReqStruct *req_struct,
                           Uint32 *mainProgram, Uint32 TmainProgLen,
                           Uint32 *subroutineProg, Uint32 TsubroutineLen,
                           Uint32 *tmpArea, Uint32 tmpAreaSz);

  /* Run an aggregation-interpreter embedded user-bytecode program
   * (the WHERE / CASE predicate compiled into an aggregation tree,
   * invoked from AggInterpreter::ProcessRec's kOpEmbeddedInterp
   * case).  Dispatches via the aggregation handler table with
   * IFLAG_DISALLOW_BACKWARD_JUMPS — programs are forward-only and
   * use no CALL/RETURN, so they terminate by construction and the
   * loop runs without the 16000-instruction fuse.
   *
   * The interpreter's temporary area is coutBuffer, as for a scan
   * filter: BRANCH_ATTR_OP_ARG and BRANCH_ATTR_EQ_NULL / NE_NULL read
   * their column into it, and it takes a column of any size.  The
   * scan filter of the row has returned when the aggregation program
   * runs, and the aggregation reads its own columns into
   * m_agg_attr_read_buf, so nothing else holds coutBuffer here. */
  int interpreterAggEmbedded(Signal *signal, KeyReqStruct *req_struct,
                             Uint32 *mainProgram, Uint32 TmainProgLen);
  /* aggRegistersLoaded: bit r set when the aggregation program's row
   * loaded aggRegisters[r]; READ_AGG_REG_TO_REG of another register
   * fails with ZREGISTER_INIT_ERROR (K-1). */
  int interpreterAggEmbedded(Signal *signal, KeyReqStruct *req_struct,
                             Uint32 *mainProgram, Uint32 TmainProgLen,
                             const Register *aggRegisters,
                             Uint32 aggRegistersLoaded);

  /* RONDB-1056 Phase 7: public forwarder to the private
   * readSingleAttribute fast path, callable from the DbtupJitGlue
   * cold-call helpers (free functions, not friends).  Used by the
   * scan-filter JIT path, which has no AggInterpreter to route
   * through.  Same contract as readSingleAttribute: returns words
   * written (>= 1) or a negative error code. */
  int readSingleAttributeForJit(KeyReqStruct *req_struct, Uint32 attrId,
                                Uint32 *outBuf, Uint32 maxWords) {
    return readSingleAttribute(req_struct, attrId, outBuf, maxWords);
  }

  /* ronsql_jit item 13: NULL-ness of a local column for the JIT's
   * presence-only load (COUNT over a string column needs only "is it
   * NULL"). Same fast path, but into the block's coutBuffer — sized for
   * any attribute and free on the JIT path (it is the interpreter's
   * tmpArea; evalBranchColForJit uses it the same way) — so no caller
   * buffer can be too small for a wide CHAR / VARCHAR / LONGVARCHAR
   * (readSingleAttribute fails the read past max_read).
   * Returns 1 = NULL, 0 = non-NULL, <0 = error code. */
  int readAttributeIsNullForJit(KeyReqStruct *req_struct, Uint32 attrId) {
    const int rc = readSingleAttribute(
        req_struct, attrId, coutBuffer,
        (Uint32)(sizeof(coutBuffer) / sizeof(coutBuffer[0])));
    if (unlikely(rc < 0)) return rc;
    return AttributeHeader(coutBuffer[0]).isNULL() ? 1 : 0;
  }

  /* RONDB-1056 Phase 7: evaluate a column-vs-value scan-filter branch for
   * the JIT cold-call helper — BRANCH_ATTR_OP_ARG (vs an inline literal),
   * BRANCH_ATTR_OP_PARAM (vs a parameter), and BRANCH_ATTR_OP_ATTR (vs a 2nd
   * column). `inst` points at the instruction's
   * word 0 in the program buffer (word0 = opcode|nulls|cond|branch_offset,
   * word1 = attrId|argLen|paramNo); `param_buf` is the subroutine/param
   * region (only dereferenced for OP_PARAM; may be nullptr otherwise). Reads
   * the column, compares against the operand via the type's NdbSqlUtil
   * compare, and applies the same NULL-semantics + condition mapping as the
   * interpreter's handleBranchAttrOp. Returns 1 to take the branch, 0 to
   * fall through, or a negative error code (read failure / missing param /
   * unsupported type or condition) which the caller treats as fatal.
   * param_len is the length of the param region in words. */
  int evalBranchColForJit(KeyReqStruct *req_struct, const Uint32 *inst,
                          const Uint32 *param_buf, Uint32 param_len);

  /* ronsql_jit slice 2 item 5: JIT evaluation of BRANCH_MEM_OP_ARG /
   * BRANCH_MEM_OP_ARG_INLINE_TYPE — compares the cheapMemory[0] value
   * (pre-loaded by READ_LINKED_TO_MEM) against the instruction's
   * inline literal, dispatching the two layouts on the opcode in
   * inst[0]. Same return convention as evalBranchColForJit; negative
   * (stale schema, bad charset, no comparator) means the caller
   * should fall the row back to the interpreter. */
  int evalBranchMemForJit(const Uint32 *inst);

  /* RONDB-1167: READ_ATTR_SUBSTR_TO_MEM.  Reads the column the
   * instruction names from the row of req_struct and writes
   * SUBSTRING(value, pos [, len]) to cheapMemory[0], as an
   * AttributeHeader and a VARCHAR or LONGVARCHAR value; the header of a
   * NULL column stays a NULL header.  inst0 and inst1 are the two words
   * of the instruction.  Returns 0, or the negative of the error the
   * row fails with: the column id is past the table, the read failed,
   * or the column is not a CHAR, VARCHAR or LONGVARCHAR with a
   * collation, the position is 0, or the substring does not fit the
   * length prefix the instruction asks for (ZPARTIAL_READ_ERROR).  The
   * interpreter's handler and the JIT both run it. */
  int readAttrSubstrToCheapMem(KeyReqStruct *req_struct, Uint32 inst0,
                               Uint32 inst1);

  /* RONDB-1167: JIT evaluation of a READ_ATTR_SUBSTR_TO_MEM and the
   * BRANCH_MEM_OP_ARG_INLINE_TYPE right behind it, which the bridge
   * lowers to one op: inst is the first word of the read.  Returns 1 to
   * take the branch, 0 to fall through, or the negative error of the
   * read or of evalBranchMemForJit, which are the errors the
   * interpreter fails the row with.  isReadAttrSubstrForJit tells
   * whether inst0 is the first word of such a read. */
  int evalSubstrBranchForJit(KeyReqStruct *req_struct, const Uint32 *inst);
  static bool isReadAttrSubstrForJit(Uint32 inst0);

  /* ronsql_jit slice 2 item 6: raw heap-memory (cheapMemory) read for
   * OP_READ_MEM_TO_REG. width 1/2/4 zero-extends; width 8 reads raw
   * bits (Int64 semantics). The caller (bridge) bounds-checked the
   * constant offset against MAX_HEAP_OFFSET at compile time. */
  Uint64 readCheapMemForJit(Uint32 byte_off, Uint32 width);

private:

  /* The parameter paramNo in the subroutine section of sectionLen words
   * at subptr, nullptr when it is not inside the section. */
  const Uint32 *lookupInterpreterParameter(Uint32 paramNo,
                                           const Uint32 *subptr,
                                           Uint32 sectionLen) const;

  // *****************************************************************
  // Signal Sending methods.
  // *****************************************************************
  //------------------------------------------------------------------
  //------------------------------------------------------------------
  void sendReadAttrinfo(Signal *signal, KeyReqStruct *req_struct,
                        Uint32 TnoOfData);
  // Cold helpers for the paths in sendReadAttrinfo that need a local
  // LinearSectionPtr[3]. Outlined to keep the array off the hot path
  // so the compiler does not emit a stack canary in sendReadAttrinfo.
  // Split by !connectedToNode vs connectedToNode — the two cases
  // share no state and splitting them lets each helper take only the
  // args it actually needs.

  // Disconnected-node path: route via TRANSID_AI_R through TC.
  void sendReadAttrinfoRouted(Signal *signal, KeyReqStruct *req_struct,
                              Uint32 ToutBufIndex,
                              BlockReference recBlockref,
                              BlockReference routeBlockref)
      __attribute__((noinline, cold));
  // Connected-node long-signal path: cross-node DN or same-node
  // (not same-instance EXECUTE_DIRECT).
  void sendReadAttrinfoLong(Signal *signal, KeyReqStruct *req_struct,
                            Uint32 ToutBufIndex,
                            BlockReference recBlockref,
                            Uint32 nodeId)
      __attribute__((noinline, cold));
  int handleJoinAggRow(KeyReqStruct *req_struct,
                       const Uint32 *linked_data, Uint32 linked_len);
  int prepareAndHandleJoinAggRow(KeyReqStruct *req_struct, Uint32 RsubLen);
  /* Aggregation on a primary-key read (RONDB-1124 WP-F F1b). */
  int handleAggReadRow(Signal *signal, KeyReqStruct *req_struct,
                       Uint32 RattroutCounter);
  bool writeLogMemory(KeyReqStruct *req_struct,
                      const char *input_ptr,
                      Uint32 byte_size);
                      

  void SendAggregationResult(Signal* signal, Uint32 res_len,
                             BlockReference api_blockref);

//------------------------------------------------------------------
//------------------------------------------------------------------
  int sendLogAttrinfo(Signal* signal,
                      KeyReqStruct *req_struct,
                      Operationrec * regOperPtr);

  //------------------------------------------------------------------
  //------------------------------------------------------------------
  void returnTUPKEYCONF(Signal *signal, KeyReqStruct *req_struct,
                        Operationrec *regOperPtr, TransState trans_state);

  //------------------------------------------------------------------
  //------------------------------------------------------------------
  // *****************************************************************
  // The methods that perform the actual read and update of attributes
  // in the tuple.
  // *****************************************************************
  //------------------------------------------------------------------
  //------------------------------------------------------------------
  int readAttributes(KeyReqStruct *req_struct, const Uint32 *inBuffer,
                     Uint32 inBufLen, Uint32 *outBuffer, Uint32 TmaxRead,
                     Uint32* max_vec_rec_size = nullptr);

  /*
   * Fast-path single-attribute read for interpreter hot loops
   * (AggInterpreter / JoinAggInterpreter group-by fetch + agg feed,
   * VecSearchInterpreter column fetch). Skips the loop bookkeeping,
   * PSEUDO-attr dispatch, partial-read handling, and the cross-TU bl
   * that readAttributes carries on every invocation.
   *
   * Preconditions (caller guarantees):
   *   - attrId is a real column id, NOT an AttributeHeader::PSEUDO attr
   *   - attrId < req_struct->tablePtrP->m_no_of_attributes
   *   - outBuf is Uint32-aligned with at least maxWords words space
   *   - req_struct has been set up by setup_fixed_part + prepare_read
   *     (attr_descr, tablePtrP, m_tuple_ptr, check_offset[], m_var_data[]
   *     all populated) — same contract as readAttributes
   *   - caller never requests a partial read
   *
   * Returns: words written (>= 1, including the AttributeHeader), or
   *          a negative error code on failure. -ZATTRIBUTE_ID_ERROR is
   *          returned in release builds for an attrId that violates
   *          the PSEUDO/range preconditions; debug builds catch the
   *          violation earlier via ndbassert. A wrong attrId would
   *          otherwise index past attr_descr and dispatch through a
   *          stale function pointer, so the runtime check is required
   *          for production safety.
   *
   * NOTE: If future edits to readAttributes introduce new invariant
   * setup for the ReadFunction dispatch, the same setup must be
   * replicated here — grep for "readAttributes" to find both.
   */
  ALWAYS_INLINE int readSingleAttribute(KeyReqStruct *req_struct,
                                        Uint32 attrId, Uint32 *outBuf,
                                        Uint32 maxWords) {
    /* attrId is a field of an aggregation program (kOpLoadCol, a GROUP
     * BY column) or of a JIT-compiled scan filter, which an API node
     * writes: refused with an error, not an ndbassert that stops a
     * debug data node. */
    if (unlikely((attrId & AttributeHeader::PSEUDO) ||
                 attrId >= req_struct->tablePtrP->m_no_of_attributes)) {
      thrjam(req_struct->jamBuffer);
      return -ZATTRIBUTE_ID_ERROR;
    }

    req_struct->out_buf_index = 0;
    req_struct->out_buf_bits = 0;
    req_struct->partial_size = 0;
    req_struct->max_read = 4 * maxWords;
    req_struct->xfrm_flag = false;

    const Uint32 *attr_descr = req_struct->attr_descr;
    const Uint32 descrIdx = attrId * ZAD_SIZE;
    const Uint32 attrDes1 = attr_descr[descrIdx];
    const Uint32 attrDes2 = attr_descr[descrIdx + 1];
    const Uint64 attrDes =
        (Uint64(attrDes2) << 32) | Uint64(attrDes1);

    AttributeHeader::init(outBuf, attrId, 0);
    AttributeHeader *ahOut = (AttributeHeader *)outBuf;
    req_struct->out_buf_index = 4;  // header consumed; read funcs add size

    Tablerec *const regTabPtr = req_struct->tablePtrP;
    ReadFunction f = regTabPtr->readFunctionArray[attrId];
    Uint8 *outBuffer = (Uint8 *)outBuf;

    if (likely((*f)(outBuffer, req_struct, ahOut, attrDes))) {
      return 1 + ahOut->getDataSize();
    }
    return -(int)req_struct->errorCode;
  }

  /* Walk req_struct->m_linked_attr_data, find the Nth entry, and
   * copy AttributeHeader + data into `dest` (typically
   * cheapMemory[0]). Linked-buffer format per entry:
   *   [tableId, schemaVersion, AttrHeader, data...]
   *
   * Defensive against malformed input: validates each entry's
   * header word and payload length is within `linked_len`, and
   * the destination copy is bounded by `dest_words`. On any
   * malformation (truncated entry, out-of-range position, oversized
   * payload, null buffer), writes a NULL AttributeHeader at dest[0]
   * and returns. dest_words must be ≥ 1 for the NULL-AH fallback
   * to be safe.
   *
   * Used by both the NDB interpreter's handleReadLinkedToMem and
   * the JIT helper ndb_jit_h_read_linked_to_mem so the two paths
   * share one source of truth. */
  static void readLinkedToMemBuffer(const Uint32 *linked,
                                     Uint32 linked_len,
                                     Uint32 position,
                                     Uint32 *dest,
                                     Uint32 dest_words);

  /* E-4: the type, declared size in bytes and charset of column attrId of
   * table tableId with schema version schemaVersion, with the checks of
   * the BRANCH_MEM_OP_ARG handler, for JoinAggInterpreter's evaluation
   * of a CASE condition on a NULL-extended row.  Returns 0, or the error
   * code the handler fails the program with. */
  Uint32 getBranchMemColumnType(Uint32 tableId, Uint32 schemaVersion,
                                Uint32 attrId, Uint32 &typeId,
                                Uint32 &sizeInBytes,
                                const CHARSET_INFO *&cs) const;

#ifdef ERROR_INSERT
  /* Wrapper around ERROR_INSERTED so external collaborators
   * (notably JoinAggInterpreter, which is friend but not a
   * block) can probe cerrorInsert without macro-scope tricks.
   * Only defined in ERROR_INSERT builds — release callers must
   * guard their use accordingly. */
  bool jit_error_inserted(Uint32 code) const {
    return ERROR_INSERTED(code);
  }

  Uint32 jit_error_insert_extra() const {
    return ERROR_INSERT_EXTRA;
  }
#endif

  /* Error insert 4046, see DbtupExecQuery.cpp. False in release builds. */
  bool pushdownInitErrorInserted() const;

  /* Error insert 4048, see DbtupExecQuery.cpp. False in release builds. */
  bool scanParamBlocksErrorInserted() const;

  // Read only PK attributes, without AttributeHeader.
  // Optinally xfrm'ing the key in preparation for hash
  int readKeyAttributes(KeyReqStruct *req_struct, const Uint32 *inBuffer,
                        Uint32 inBufLen, Uint32 *outBuffer, Uint32 TmaxRead,
                        bool xfrmFlag);

  int setInputParameters(KeyReqStruct *req_struct,
                         Uint32 *inBuffer,
                         Uint32 inBufLen);

  //------------------------------------------------------------------
  //------------------------------------------------------------------
  int updateAttributes(KeyReqStruct *req_struct, Uint32 *inBuffer,
                       Uint32 inBufLen);

  //------------------------------------------------------------------
  //------------------------------------------------------------------
  static bool readFixedSizeTHOneWordNotNULL(Uint8 *outBuffer,
                                            KeyReqStruct *req_struct,
                                            AttributeHeader *ahOut,
                                            Uint64 attrDes);

  //------------------------------------------------------------------
  //------------------------------------------------------------------
  static bool updateFixedSizeTHOneWordNotNULL(Uint32 *inBuffer,
                                              KeyReqStruct *req_struct,
                                              Uint64 attrDes);

  //------------------------------------------------------------------
  //------------------------------------------------------------------
  static bool readFixedSizeTHTwoWordNotNULL(Uint8 *outBuffer,
                                            KeyReqStruct *req_struct,
                                            AttributeHeader *ahOut,
                                            Uint64 attrDes);

  //------------------------------------------------------------------
  //------------------------------------------------------------------
  static bool updateFixedSizeTHTwoWordNotNULL(Uint32 *inBuffer,
                                              KeyReqStruct *req_struct,
                                              Uint64 attrDes);

  //------------------------------------------------------------------
  //------------------------------------------------------------------
  static bool readFixedSizeTHManyWordNotNULL(Uint8 *outBuffer,
                                             KeyReqStruct *req_struct,
                                             AttributeHeader *ahOut,
                                             Uint64 attrDes);

  //------------------------------------------------------------------
  //------------------------------------------------------------------
  static bool fixsize_updater(Uint32 *inBuffer, KeyReqStruct *req_struct,
                              Uint64 attrDes, Uint32 *dst_ptr,
                              Uint32 updateOffset, Uint32 checkOffset);
  static bool updateFixedSizeTHManyWordNotNULL(Uint32 *inBuffer,
                                               KeyReqStruct *req_struct,
                                               Uint64 attrDes);

  //------------------------------------------------------------------
  //------------------------------------------------------------------
  static bool readFixedSizeTHOneWordNULLable(Uint8 *outBuffer,
                                             KeyReqStruct *req_struct,
                                             AttributeHeader *ahOut,
                                             Uint64 attrDes);

  //------------------------------------------------------------------
  //------------------------------------------------------------------
  static bool updateFixedSizeTHOneWordNULLable(Uint32 *inBuffer,
                                               KeyReqStruct *req_struct,
                                               Uint64 attrDes);

  //------------------------------------------------------------------
  //------------------------------------------------------------------
  static bool readFixedSizeTHTwoWordNULLable(Uint8 *outBuffer,
                                             KeyReqStruct *req_struct,
                                             AttributeHeader *ahOut,
                                             Uint64 attrDes);

  //------------------------------------------------------------------
  //------------------------------------------------------------------
  static bool updateFixedSizeTHTwoWordNULLable(Uint32 *inBuffer,
                                               KeyReqStruct *req_struct,
                                               Uint64 attrDes);

  //------------------------------------------------------------------
  //------------------------------------------------------------------
  static bool readFixedSizeTHManyWordNULLable(Uint8 *outBuffer,
                                              KeyReqStruct *req_struct,
                                              AttributeHeader *ahOut,
                                              Uint64 attrDes);

  //------------------------------------------------------------------
  //------------------------------------------------------------------
  static bool readFixedSizeTHZeroWordNULLable(Uint8 *outBuffer,
                                              KeyReqStruct *req_struct,
                                              AttributeHeader *ahOut,
                                              Uint64 attrDes);
  //------------------------------------------------------------------
  //------------------------------------------------------------------
  static bool updateFixedSizeTHManyWordNULLable(Uint32 *inBuffer,
                                                KeyReqStruct *req_struct,
                                                Uint64 attrDes);

  //------------------------------------------------------------------
  //------------------------------------------------------------------
  static bool varsize_reader(Uint8 *out_buffer, KeyReqStruct *req_struct,
                             AttributeHeader *ah_out, Uint64 attr_des,
                             void *src_ptr, Uint32 vsize_in_bytes);

  static bool xfrm_reader(Uint8 *out_buffer, KeyReqStruct *req_struct,
                          AttributeHeader *ah_out, Uint64 attr_des,
                          void *src_ptr, Uint32 srcBytes);

  static bool bits_reader(Uint8 *out_buffer, KeyReqStruct *req_struct,
                          AttributeHeader *ah_out, const Uint32 *bm_ptr,
                          Uint32 bm_len, Uint32 bitPos, Uint32 bitCnt);

  static bool varsize_updater(Uint32 *in_buffer, KeyReqStruct *req_struct,
                              char *var_data_start, Uint32 var_attr_pos,
                              Uint16 *len_offset_ptr, Uint32 check_offset,
                              Uint64 attrDes);
  //------------------------------------------------------------------
  //------------------------------------------------------------------
  static bool readVarSizeNotNULL(Uint8 *outBuffer, KeyReqStruct *req_struct,
                                 AttributeHeader *ahOut, Uint64 attrDes);

  //------------------------------------------------------------------
  //------------------------------------------------------------------
  static bool updateVarSizeNotNULL(Uint32 *inBuffer, KeyReqStruct *req_struct,
                                   Uint64 attrDes);

  //------------------------------------------------------------------
  //------------------------------------------------------------------
  static bool readVarSizeNULLable(Uint8 *outBuffer, KeyReqStruct *req_struct,
                                  AttributeHeader *ahOut, Uint64 attrDes);

  //------------------------------------------------------------------
  //------------------------------------------------------------------
  static bool updateVarSizeNULLable(Uint32 *inBuffer, KeyReqStruct *req_struct,
                                    Uint64 attrDes);

  //------------------------------------------------------------------
  //------------------------------------------------------------------
  static bool readDynFixedSizeNotNULL(Uint8 *outBuffer,
                                      KeyReqStruct *req_struct,
                                      AttributeHeader *ahOut, Uint64 attrDes);
  static bool readDynFixedSizeNULLable(Uint8 *outBuffer,
                                       KeyReqStruct *req_struct,
                                       AttributeHeader *ahOut, Uint64 attrDes);
  static bool readDynFixedSizeExpandedNotNULL(Uint8 *outBuffer,
                                              KeyReqStruct *req_struct,
                                              AttributeHeader *ahOut,
                                              Uint64 attrDes);
  static bool readDynFixedSizeShrunkenNotNULL(Uint8 *outBuffer,
                                              KeyReqStruct *req_struct,
                                              AttributeHeader *ahOut,
                                              Uint64 attrDes);
  static bool readDynFixedSizeExpandedNULLable(Uint8 *outBuffer,
                                               KeyReqStruct *req_struct,
                                               AttributeHeader *ahOut,
                                               Uint64 attrDes);
  static bool readDynFixedSizeShrunkenNULLable(Uint8 *outBuffer,
                                               KeyReqStruct *req_struct,
                                               AttributeHeader *ahOut,
                                               Uint64 attrDes);

  //------------------------------------------------------------------
  //------------------------------------------------------------------
  static bool updateDynFixedSizeNotNULL(Uint32 *inBuffer,
                                        KeyReqStruct *req_struct,
                                        Uint64 attrDes);
  static bool updateDynFixedSizeNULLable(Uint32 *inBuffer,
                                         KeyReqStruct *req_struct,
                                         Uint64 attrDes);

  //------------------------------------------------------------------
  //------------------------------------------------------------------
  static bool readDynBigFixedSizeNotNULL(Uint8 *outBuffer,
                                         KeyReqStruct *req_struct,
                                         AttributeHeader *ahOut,
                                         Uint64 attrDes);
  static bool readDynBigFixedSizeNULLable(Uint8 *outBuffer,
                                          KeyReqStruct *req_struct,
                                          AttributeHeader *ahOut,
                                          Uint64 attrDes);
  static bool readDynBigFixedSizeExpandedNotNULL(Uint8 *outBuffer,
                                                 KeyReqStruct *req_struct,
                                                 AttributeHeader *ahOut,
                                                 Uint64 attrDes);
  static bool readDynBigFixedSizeShrunkenNotNULL(Uint8 *outBuffer,
                                                 KeyReqStruct *req_struct,
                                                 AttributeHeader *ahOut,
                                                 Uint64 attrDes);
  static bool readDynBigFixedSizeExpandedNULLable(Uint8 *outBuffer,
                                                  KeyReqStruct *req_struct,
                                                  AttributeHeader *ahOut,
                                                  Uint64 attrDes);
  static bool readDynBigFixedSizeShrunkenNULLable(Uint8 *outBuffer,
                                                  KeyReqStruct *req_struct,
                                                  AttributeHeader *ahOut,
                                                  Uint64 attrDes);
//------------------------------------------------------------------
//------------------------------------------------------------------
  static void handle_partial_read(KeyReqStruct*,
                                  Uint32 *srcBytes,
                                  Uint8 **srcPtr,
                                  Uint32 max_read);

  static bool handle_partial_write(KeyReqStruct *req_struct,
                                   Uint32 attrId,
                                   Uint64 attrDes,
                                   Uint32 arrayType,
                                   Uint32 max_var_size,
                                   Uint8 *col_ptr,
                                   const Uint8 *src,
                                   Uint32 *size_in_bytes,
                                   Uint32 length_bytes);

  static bool handle_append_write(KeyReqStruct *req_struct,
                                  Uint32 attrId,
                                  Uint64 attrDes,
                                  Uint32 arrayType,
                                  Uint32 dataLen,
                                  Uint32 max_var_size,
                                  Uint8 *col_ptr,
                                  const Uint8 *src,
                                  Uint32 *size_in_bytes);

  //------------------------------------------------------------------
  //------------------------------------------------------------------
  static bool updateDynBigFixedSizeNotNULL(Uint32 *inBuffer,
                                           KeyReqStruct *req_struct,
                                           Uint64 attrDes);
  static bool updateDynBigFixedSizeNULLable(Uint32 *inBuffer,
                                            KeyReqStruct *req_struct,
                                            Uint64 attrDes);

  //------------------------------------------------------------------
  //------------------------------------------------------------------
  static bool readDynBitsNotNULL(Uint8 *outBuffer, KeyReqStruct *req_struct,
                                 AttributeHeader *ahOut, Uint64 attrDes);
  static bool readDynBitsNULLable(Uint8 *outBuffer, KeyReqStruct *req_struct,
                                  AttributeHeader *ahOut, Uint64 attrDes);
  static bool readDynBitsExpandedNotNULL(Uint8 *outBuffer,
                                         KeyReqStruct *req_struct,
                                         AttributeHeader *ahOut,
                                         Uint64 attrDes);
  static bool readDynBitsShrunkenNotNULL(Uint8 *outBuffer,
                                         KeyReqStruct *req_struct,
                                         AttributeHeader *ahOut,
                                         Uint64 attrDes);
  static bool readDynBitsExpandedNULLable(Uint8 *outBuffer,
                                          KeyReqStruct *req_struct,
                                          AttributeHeader *ahOut,
                                          Uint64 attrDes);
  static bool readDynBitsShrunkenNULLable(Uint8 *outBuffer,
                                          KeyReqStruct *req_struct,
                                          AttributeHeader *ahOut,
                                          Uint64 attrDes);

  //------------------------------------------------------------------
  //------------------------------------------------------------------
  static bool updateDynBitsNotNULL(Uint32 *inBuffer, KeyReqStruct *req_struct,
                                   Uint64 attrDes);
  static bool updateDynBitsNULLable(Uint32 *inBuffer, KeyReqStruct *req_struct,
                                    Uint64 attrDes);

  //------------------------------------------------------------------
  //------------------------------------------------------------------
  static bool readDynVarSizeNotNULL(Uint8 *outBuffer, KeyReqStruct *req_struct,
                                    AttributeHeader *ahOut, Uint64 attrDes);
  static bool readDynVarSizeNULLable(Uint8 *outBuffer, KeyReqStruct *req_struct,
                                     AttributeHeader *ahOut, Uint64 attrDes);
  static bool readDynVarSizeExpandedNotNULL(Uint8 *outBuffer,
                                            KeyReqStruct *req_struct,
                                            AttributeHeader *ahOut,
                                            Uint64 attrDes);
  static bool readDynVarSizeShrunkenNotNULL(Uint8 *outBuffer,
                                            KeyReqStruct *req_struct,
                                            AttributeHeader *ahOut,
                                            Uint64 attrDes);
  static bool readDynVarSizeExpandedNULLable(Uint8 *outBuffer,
                                             KeyReqStruct *req_struct,
                                             AttributeHeader *ahOut,
                                             Uint64 attrDes);
  static bool readDynVarSizeShrunkenNULLable(Uint8 *outBuffer,
                                             KeyReqStruct *req_struct,
                                             AttributeHeader *ahOut,
                                             Uint64 attrDes);

  //------------------------------------------------------------------
  //------------------------------------------------------------------
  static bool updateDynVarSizeNotNULL(Uint32 *inBuffer,
                                      KeyReqStruct *req_struct, Uint64 attrDes);
  static bool updateDynVarSizeNULLable(Uint32 *inBuffer,
                                       KeyReqStruct *req_struct,
                                       Uint64 attrDes);

  static bool readCharNotNULL(Uint8 *outBuffer, KeyReqStruct *req_struct,
                              AttributeHeader *ahOut, Uint64 attrDes);

  static bool readCharNULLable(Uint8 *outBuffer, KeyReqStruct *req_struct,
                               AttributeHeader *ahOut, Uint64 attrDes);

  static bool readBitsNULLable(Uint8 *outBuffer, KeyReqStruct *req_struct,
                               AttributeHeader *, Uint64);
  static bool updateBitsNULLable(Uint32 *inBuffer, KeyReqStruct *req_struct,
                                 Uint64);
  static bool readBitsNotNULL(Uint8 *outBuffer, KeyReqStruct *req_struct,
                              AttributeHeader *, Uint64);
  static bool updateBitsNotNULL(Uint32 *inBuffer, KeyReqStruct *req_struct,
                                Uint64);

  static bool updateFixedNULLable(Uint32 *inBuffer, KeyReqStruct *req_struct,
                                  Uint64);
  static bool updateFixedNotNull(Uint32 *inBuffer, KeyReqStruct *req_struct,
                                 Uint64);

  static bool updateVarNULLable(Uint32 *inBuffer, KeyReqStruct *req_struct,
                                Uint64);
  static bool updateVarNotNull(Uint32 *inBuffer, KeyReqStruct *req_struct,
                               Uint64);

  static bool readDiskFixedSizeNotNULL(Uint8 *outBuffer,
                                       KeyReqStruct *req_struct,
                                       AttributeHeader *ahOut, Uint64 attrDes);

  static bool readDiskFixedSizeNULLable(Uint8 *outBuffer,
                                        KeyReqStruct *req_struct,
                                        AttributeHeader *ahOut, Uint64 attrDes);

  static bool readDiskVarAsFixedSizeNotNULL(Uint8 *outBuffer,
                                            KeyReqStruct *req_struct,
                                            AttributeHeader *ahOut,
                                            Uint64 attrDes);

  static bool readDiskVarAsFixedSizeNULLable(Uint8 *outBuffer,
                                             KeyReqStruct *req_struct,
                                             AttributeHeader *ahOut,
                                             Uint64 attrDes);
  static bool readDiskVarSizeNULLable(Uint8 *, KeyReqStruct *,
                                      AttributeHeader *, Uint64);
  static bool readDiskVarSizeNotNULL(Uint8 *, KeyReqStruct *, AttributeHeader *,
                                     Uint64);

  static bool updateDiskFixedSizeNULLable(Uint32 *, KeyReqStruct *, Uint64);
  static bool updateDiskFixedSizeNotNULL(Uint32 *, KeyReqStruct *, Uint64);

  static bool updateDiskVarAsFixedSizeNULLable(Uint32 *, KeyReqStruct *,
                                               Uint64);
  static bool updateDiskVarAsFixedSizeNotNULL(Uint32 *, KeyReqStruct *, Uint64);

  static bool updateDiskVarSizeNULLable(Uint32 *, KeyReqStruct *, Uint64);
  static bool updateDiskVarSizeNotNULL(Uint32 *, KeyReqStruct *, Uint64);

  static bool readDiskBitsNULLable(Uint8 *, KeyReqStruct *, AttributeHeader *,
                                   Uint64);
  static bool readDiskBitsNotNULL(Uint8 *, KeyReqStruct *, AttributeHeader *,
                                  Uint64);
  static bool updateDiskBitsNULLable(Uint32 *, KeyReqStruct *, Uint64);
  static bool updateDiskBitsNotNULL(Uint32 *, KeyReqStruct *, Uint64);

  /* Alter table methods. */
  void handleAlterTablePrepare(Signal *, const AlterTabReq *, const TablerecPtr);
  void handleAlterTableCommit(Signal *, const AlterTabReq *, TablerecPtr);
  void handleAlterTableComplete(Signal *, const AlterTabReq *, Uint32 tableId);
  void handleAlterTableAbort(Signal *, const AlterTabReq *, const Tablerec *);
  void sendAlterTabRef(Signal *signal, Uint32 errorCode);
  void sendAlterTabConf(Signal *, Uint32 clientData = RNIL);

  bool handleCharsetPos(Uint32 csNumber,
                        const CHARSET_INFO **charsetArray,
                        Uint32 noOfCharsets,
                        Uint32 &charsetIndex,
                        Uint32 &attrDes2);
  Uint32 computeTableMetaData(TablerecPtr regTabPtr, Uint32 line);

  //------------------------------------------------------------------
  //------------------------------------------------------------------
  static bool nullFlagCheck(KeyReqStruct *req_struct, Uint64 attrDes);
  static bool disk_nullFlagCheck(KeyReqStruct *req_struct, Uint64 attrDes);
  int read_pseudo(const Uint32 *, Uint32, KeyReqStruct *, Uint32 *,
                  Uint32* vec_max_rec_size = nullptr);
  Uint32 read_packed(const Uint32 *, Uint32, KeyReqStruct *, Uint32 *,
                  Uint32* vec_max_rec_size = nullptr);

  Uint32 read_lcp(const Uint32 *, Uint32, KeyReqStruct *, Uint32 *);
  void update_lcp(KeyReqStruct *req_struct, const Uint32 *src, Uint32 len);

  void flush_read_buffer(KeyReqStruct *, const Uint32 *outBuf, Uint32 resultRef,
                         Uint32 resultData, Uint32 routeRef);
public:
  /* Returns the length of the scan's attrinfo, 0 if it could not be
   * cached.  *scanError (if given) is set to the error to fail the scan
   * with when an interpreted program's header does not fit its section
   * or the parameter block of the current range does not lie within the
   * parameter area (ZTOTAL_LEN_ERROR), when the section does not fit
   * cinBuffer (ZSTORED_TOO_MUCH_ATTRINFO_ERROR), or when the interpreter
   * of a pushed aggregation or vector search cannot be created for
   * scan_rec (the scan record is then left without an interpreter). */
  Uint32 scanCopyAttrinfo(Uint32 storedProcId,
                          bool interpretedFlag,
                          bool first_call,
                          void* scan_rec = nullptr,
                          Uint32* scanError = nullptr);
  Uint32 keyCopyAttrinfo(Uint32 expectedLen, Uint32 attrInfoIVal);

  /* Called at each range after the first of an interpreted scan.
   * paramBlockPerRange is true for a scan from DBSPJ, whose parameter
   * area holds one parameter block per range: the scan moves on to the
   * block of its next range.  Any other scan's parameter area is the
   * subroutine region of its program, which every range runs whole, so
   * nothing moves.  Returns 0, or ZTOTAL_LEN_ERROR, the error to fail
   * the scan with, when the current block does not lie within the
   * parameter area or the program's header was refused. */
  Uint32 nextAttrInfoParam(Uint32 storedProcId, bool paramBlockPerRange);
  bool cacheFromCinBuffer(storedProc* sp, Uint32 len);

  /* Sets *errorCode (non-zero) when the result cannot be sent; the
   * caller then fails the scan with it. */
  bool SendAggResToAPI(Signal*, const void* lqhTcConnectrec, void* lqhScanRecord,
                       Uint32* errorCode);
  /**
   * Used by Restore...
   */
  Uint32 read_lcp_keys(Uint32, const Uint32 *src, Uint32 len, Uint32 *dst);
  Uint32 get_pages_allocated() const;

 private:
  //------------------------------------------------------------------
  //------------------------------------------------------------------
  void setUpQueryRoutines(Tablerec *regTabPtr);

  // *****************************************************************
  // Service methods.
  // *****************************************************************
  TransState get_trans_state(Operationrec *const);
  void set_trans_state(Operationrec *const, TransState);
  TupleState get_tuple_state(Operationrec *const);
  void set_tuple_state(Operationrec *const, TupleState);
  Uint32 get_fix_page_offset(Uint32 page_index, Uint32 tuple_size);

  Uint32 decr_tup_version(Uint32 tuple_version);
  void update_change_mask_info(const Tablerec *, ChangeMask *dst,
                               const Uint32 *src);
  void set_change_mask_info(const Tablerec *, ChangeMask *dst);
  void clear_change_mask_info(const Tablerec *, ChangeMask *dst);
  void copy_change_mask_info(const Tablerec *, ChangeMask *dst,
                             const ChangeMask *src);
  void set_commit_change_mask_info(const Tablerec *, KeyReqStruct *,
                                   const Operationrec *);

  //------------------------------------------------------------------
  //------------------------------------------------------------------
  void initOpConnection(Operationrec *regOperPtr);

  //------------------------------------------------------------------
  //------------------------------------------------------------------
  void initOperationrec(Signal *signal);

  //------------------------------------------------------------------
  //------------------------------------------------------------------
  bool prepareActiveOpList(OperationrecPtr, KeyReqStruct *req_struct);
  void insertActiveOpList(OperationrecPtr, KeyReqStruct *req_struct,
                          Tuple_header *tuple_header);

  //------------------------------------------------------------------
  //------------------------------------------------------------------

  int  store_default_record(const TablerecPtr& regTabPtr);
  bool receive_defvalue(Signal *signal, const TablerecPtr &regTabPtr);
  //------------------------------------------------------------------
  //------------------------------------------------------------------
  void bufferTRANSID_AI(Signal *signal, BlockReference aRef,
                        const Uint32 *dataBuf, Uint32 lenOfData);

  void sendAPI_TRANSID_AI(Signal *signal, BlockReference recBlockRef,
                          const Uint32 *dataBuf, Uint32 lenOfData,
                          KeyReqStruct* req_struct);

  //------------------------------------------------------------------
  // Trigger handling routines
  //------------------------------------------------------------------
  TupTriggerData_list *findTriggerList(Tablerec *table,
                                       TriggerType::Value ttype,
                                       TriggerActionTime::Value ttime,
                                       TriggerEvent::Value tevent);

  bool createTrigger(Tablerec *, const CreateTrigImplReq *,
                     const AttributeMask &);

  Uint32 dropTrigger(Tablerec *table, const DropTrigImplReq *req,
                     BlockNumber sender);

  Uint32 getOldTriggerId(const TupTriggerData *, Uint32 op);

  void checkImmediateTriggersAfterInsert(KeyReqStruct *req_struct,
                                         Operationrec *regOperPtr,
                                         Tablerec *tablePtr, bool disk);

  void checkImmediateTriggersAfterUpdate(KeyReqStruct *req_struct,
                                         Operationrec *regOperPtr,
                                         Tablerec *tablePtr, bool disk);

  void checkImmediateTriggersAfterDelete(KeyReqStruct *req_struct,
                                         Operationrec *regOperPtr,
                                         Tablerec *tablePtr, bool disk);

  void checkDeferredTriggers(KeyReqStruct *req_struct, Operationrec *regOperPtr,
                             Tablerec *regTablePtr, bool disk);

  void checkDetachedTriggers(KeyReqStruct *req_struct, Operationrec *regOperPtr,
                             Tablerec *regTablePtr, bool disk,
                             Uint32 diskPagePtrI);

  void fireImmediateTriggers(KeyReqStruct *req_struct,
                             TupTriggerData_list &triggerList,
                             Operationrec *regOperPtr, bool disk,
                             bool skip_index_fk = false);

  void checkDeferredTriggersDuringPrepare(KeyReqStruct *req_struct,
                                          TupTriggerData_list &triggerList,
                                          Operationrec *const regOperPtr,
                                          bool disk);
  void fireDeferredTriggers(KeyReqStruct *req_struct,
                            TupTriggerData_list &triggerList,
                            Operationrec *const regOperPtr, bool disk,
                            bool skip_index_fk = false);

  void fireDeferredConstraints(KeyReqStruct *req_struct,
                               TupTriggerData_list &triggerList,
                               Operationrec *const regOperPtr, bool disk,
                               bool skip_index_fk = false);

  void fireDetachedTriggers(KeyReqStruct *req_struct,
                            TupTriggerData_list &triggerList,
                            Operationrec *regOperPtr, bool disk,
                            Uint32 diskPagePtrI);

  void executeTrigger(KeyReqStruct *req_struct, TupTriggerData *trigPtr,
                      Operationrec *regOperPtr, bool disk);

  bool check_fire_trigger(const Fragrecord *, const TupTriggerData *,
                          const KeyReqStruct *, const Operationrec *) const;

  bool check_fire_reorg(const KeyReqStruct *, Fragrecord::FragState) const;
  bool check_fire_fully_replicated(const KeyReqStruct *,
                                   Fragrecord::FragState) const;
  bool check_fire_suma(const KeyReqStruct *, const Operationrec *,
                       const Fragrecord *) const;

  /* ttl_as_update: treat a ZINSERT_TTL (insert over an expired-but-unpurged
   * row, physically an in-place update) as ZUPDATE for before-value reading
   * and unchanged-value suppression -- used for SECONDARY_INDEX maintenance
   * so a changed unique value deletes its old index entry (see
   * executeTrigger's ttl_index_update). */
  bool readTriggerInfo(TupTriggerData *trigPtr, Operationrec *regOperPtr,
                       KeyReqStruct *req_struct, Fragrecord *regFragPtr,
                       Uint32 *keyBuffer, Uint32 &noPrimKey,
                       Uint32 *afterBuffer, Uint32 &noAfterWords,
                       Uint32 *beforeBuffer, Uint32 &noBeforeWords, bool disk,
                       bool ttl_as_update = false);

#ifdef DBTUP_HUGO_ROW_CHECK
  /* lqhOpPtrP is the Dblqh::TcConnectionrec of the operation */
  void hugo_row_check(KeyReqStruct *req_struct, Operationrec *regOperPtr,
                      Tablerec *regTabPtr, Fragrecord *regFragPtr, bool disk,
                      const void *lqhOpPtrP);
  /* Allocated at the first check in this instance */
  Uint32 *m_hugo_row_check_buf{nullptr};
#endif

  void sendTrigAttrInfo(Signal *signal, Uint32 *data, Uint32 dataLen,
                        bool executeDirect, BlockReference receiverReference);

  Uint32 setAttrIds(const AttributeMask &attributeMask, Uint32 noOfAttributes,
                    Uint32 *inBuffer);

  // these set terrorCode and return non-zero on error

  int executeTuxInsertTriggers(Signal *signal, Operationrec *regOperPtr,
                               Fragrecord *regFragPtr, Tablerec *regTabPtr);

  int executeTuxUpdateTriggers(Signal *signal, Operationrec *regOperPtr,
                               Fragrecord *regFragPtr, Tablerec *regTabPtr);

  int executeTuxDeleteTriggers(Signal *signal, Operationrec *regOperPtr,
                               Fragrecord *regFragPtr, Tablerec *regTabPtr);

  int addTuxEntries(Signal *signal, Operationrec *regOperPtr,
                    Tablerec *regTabPtr);

  // these crash the node on error

  void executeTuxCommitTriggers(Signal *signal, Operationrec *regOperPtr,
                                Fragrecord *regFragPtr, Tablerec *regTabPtr);

  void executeTuxAbortTriggers(Signal *signal, Operationrec *regOperPtr,
                               Fragrecord *regFragPtr, Tablerec *regTabPtr);

  void removeTuxEntries(Signal *signal, Tablerec *regTabPtr);

  void ndbmtd_buffer_suma_trigger(Signal *signal, Uint32 len,
                                  LinearSectionPtr ptr[3]);
  void flush_ndbmtd_suma_buffer(Signal *);

  struct SumaTriggerBuffer {
    SumaTriggerBuffer()
    : m_out_of_memory(0),
      m_pageId(RNIL),
      m_chunkId(RNIL),
      m_freeWords(0),
      m_usedWords(0) {}
    Uint32 m_out_of_memory;
    Uint32 m_pageId;
    Uint32 m_chunkId;
    Uint32 m_freeWords;
    Uint32 m_usedWords;
  } m_suma_trigger_buffer;

// *****************************************************************
// Error Handling routines.
// *****************************************************************
//------------------------------------------------------------------
//------------------------------------------------------------------
  int TUPKEY_abort(KeyReqStruct*, int error_type);

//------------------------------------------------------------------
//------------------------------------------------------------------
  void tupkeyErrorLab(KeyReqStruct*);
  void shrink_grown_var_part(Fragrecord *, Tablerec *, Operationrec *,
                             Tuple_header *, Uint32 &bits);
  void do_tup_abort_operation(Signal*,
                              Tuple_header *,
                              Operationrec*,
                              Fragrecord*,
                              Tablerec*,
                              bool);
  void handle_disk_reorg_flag(OperationrecPtr, Tablerec*);
  void handle_disk_row_resize(OperationrecPtr, Tablerec*);

//------------------------------------------------------------------
//------------------------------------------------------------------
// Methods to handle execution of TUP_COMMITREQ + TUP_ABORTREQ.
//
// Module Transaction Manager
//
// The Transaction Manager module is responsible for the commit
// and abort of operations started by the Execution Manager.
//
// Commit Operation:
// ----------------
//
// Failures in commit processing is not allowed since that would
// leave the database in an unreliable state. Thus the only way
// to handle failures in commit processing is to crash the node.
//
// TUP_COMMITREQ can only be received in the wait state after a
// successful TUPKEYREQ which was not a read operation.
// 
// Commit of Delete:
// -----------------
//
// This will actually perform the deletion of the record unless
// other operations also are connected to the record. In this case
// we will set the delete state on the record that becomes the ownerd
// of the record.
//
// Commit of Update:
// ----------------
//
// We will release the copy record where the original record was kept.
// Also here we will take special care if more operations are updating
// the record simultaneously.
//
// Commit of Insert:
// -----------------
//
// Will simply reset the state of the operation record.
//
// Signal Diagram:
// --->  TUP_COMMITREQ (from LQH)
// <---- TUP_COMMITCONF (to LQH)
//
//
// Abort Operation:
// ----------------
//
// Signal Diagram:
// --->  TUP_ABORTREQ (from LQH)
// <---- TUP_ABORTCONF (to LQH)
//
// Failures in abort processing is not allowed since that would
// leave the database in an unreliable state. Thus the only way
// to handle failures in abort processing is to crash the node.
//
// Abort messages can arrive at any time. It can arrive even before
// anything at all have arrived of the operation. It can arrive after
// receiving a number of ATTRINFO but before TUPKEYREQ has been received.
// It must arrive after that we sent TUPKEYREF in response to TUPKEYREQ
// and finally it can arrive after successfully performing the TUPKEYREQ
// in all cases including the read case.
//------------------------------------------------------------------
//------------------------------------------------------------------

#if 0 
  void checkPages(Fragrecord* regFragPtr);
#endif
  Uint32 convert_byte_to_word_size(Uint32 byte_size) {
    return ((byte_size + 3) >> 2);
  }
  Uint32 convert_bit_to_word_size(Uint32 bit_size) {
    return ((bit_size + 31) >> 5);
  }

  void prepare_initial_insert(KeyReqStruct *, Operationrec *, Tablerec *, bool);
  void fix_disk_insert_no_mem_insert(KeyReqStruct *, Operationrec *,
                                     Tablerec *);
  void setup_fixed_tuple_ref_opt(KeyReqStruct *req_struct);
  void setup_fixed_tuple_ref(KeyReqStruct *req_struct, Operationrec *regOperPtr,
                             Tablerec *regTabPtr);
  void setup_fixed_tuple_ref_simple_read(KeyReqStruct *req_struct,
                                         const Local_key *tuple_loc,
                                         Tablerec *regTabPtr);
  void setup_fixed_part(KeyReqStruct *req_struct, Operationrec *regOperPtr,
                        Tablerec *regTabPtr);
  void setup_fixed_part_simple_read(KeyReqStruct *req_struct,
                                    Tablerec *regTabPtr);

  void send_TUPKEYREF(const KeyReqStruct *req_struct);
  void early_tupkey_error(KeyReqStruct *);

  bool checkUpdateOfPrimaryKey(KeyReqStruct *req_struct,
                               Uint32* updateBuffer,
                               Tablerec* regTabPtr);

  void setNullBits(Uint32 *, Tablerec *regTabPtr);
  bool checkNullAttributes(KeyReqStruct *const, Tablerec *const,
                           bool is_refresh);
  bool find_savepoint(OperationrecPtr &loopOpPtr, Uint32 savepointId,
                      EmulatedJamBuffer *jamBuffer);
  bool setup_read(KeyReqStruct *req_struct, Operationrec *regOperPtr,
                  Tablerec *regTabPtr, bool disk);

  Uint32 calculateChecksum(Tuple_header *, const Tablerec *regTabPtr);
  void setChecksum(Tuple_header *, const Tablerec *regTabPtr);
  void setInvalidChecksum(Tuple_header *, const Tablerec *regTabPtr);
  void updateChecksum(Tuple_header *, const Tablerec *, Uint32 old_header,
                      Uint32 new_header);
  int corruptedTupleDetected(KeyReqStruct *, Tablerec *);

  void complexTrigger(Signal *signal, KeyReqStruct *req_struct,
                      Operationrec *regOperPtr, Fragrecord *regFragPtr,
                      Tablerec *regTabPtr);

  void setTupleStatesSetOpType(Operationrec *regOperPtr,
                               KeyReqStruct *req_struct, Page *pagePtr,
                               Uint32 &opType, OperationrecPtr &firstOpPtr);

  void findBeforeValueOperation(OperationrecPtr &befOpPtr,
                                OperationrecPtr firstOpPtr);

  void updateGcpId(KeyReqStruct *req_struct, Operationrec *regOperPtr,
                   Fragrecord *regFragPtr, Tablerec *regTabPtr);

  void setTupleStateOnPreviousOps(Uint32 prevOpIndex);
  void copyMem(Signal *signal, Uint32 sourceIndex, Uint32 destIndex);

  void removeActiveOpList(Operationrec *const regOperPtr, Tuple_header *);

  void updatePackedList(Uint16 ahostIndex);

  void setUpDescriptorReferences(Uint32* desc,
                                 Tablerec* const regTabPtr,
                                 const Uint32* offset);
  void setupDynDescriptorReferences(Uint32* desc,
                                    Tablerec* const regTabPtr,
                                    const Uint32* offset,
                                    Uint32 ind=0);
  void setUpKeyArray(Tablerec* regTabPtr);
  bool addfragtotab(Uint32 tableId, Uint32 fragId, Uint64 fragIndex);
  void remove_frag_from_tab(TablerecPtr tabPtr, Uint32 fragId);
  void abortAddFragOp(Signal* signal);
  void releaseTabDescr(Tablerec* regTabPtr);
  void getFragmentrec(FragrecordPtr& regFragPtr,
                      Uint32 fragId,
                      Uint32 tableId);
  bool get_fragment_record(TablerecPtr &tabPtr,
                           FragrecordPtr &fragPtr,
                           Uint32 tableId,
                           Uint32 fragId);

private:
  void initialiseRecordsLab(Signal* signal, Uint32 switchData, Uint32, Uint32);
  void initializeCheckpointInfoRec();
  void initializeDiskBufferSegmentRecord();
  void initializeFragoperrec();
  void initializeAlterTabOperation();
  void initializeHostBuffer();
  void initializeLocalLogInfo();
  void initializePendingFileOpenInfoRecord();
  void initializeRestartInfoRec();
  void initializeTablerec();
  void initializeUndoPage();
  void initializeDefaultValuesFrag();

  void initTab(Tablerec *regTabPtr);

  void fragrefuseLab(Signal *signal, FragoperrecPtr fragOperPtr);
  void fragrefuse1Lab(Signal *signal, FragoperrecPtr fragOperPtr);
  void fragrefuse2Lab(Signal *signal, FragoperrecPtr fragOperPtr,
                      FragrecordPtr regFragPtr);
  void fragrefuse3Lab(Signal *signal, FragoperrecPtr fragOperPtr,
                      FragrecordPtr regFragPtr, Tablerec *regTabPtr,
                      Uint32 fragId);
  void fragrefuse4Lab(Signal *signal, FragoperrecPtr fragOperPtr,
                      FragrecordPtr regFragPtr, Tablerec *regTabPtr,
                      Uint32 fragId);
  void addattrrefuseLab(Signal *signal, FragrecordPtr regFragPtr,
                        FragoperrecPtr fragOperPtr, Tablerec *regTabPtr,
                        Uint32 fragId);

  void releaseFragment(Signal*, Uint32, Uint32);
  void drop_fragment_free_var_pages(Signal*, TablerecPtr, FragrecordPtr);
  void drop_fragment_free_pages(Signal*, TablerecPtr, FragrecordPtr);
  void drop_fragment_free_extent(Signal*, TablerecPtr, FragrecordPtr, Uint32);
  void drop_fragment_free_extent_log_buffer_continue(Signal*,
                                                     TablerecPtr,
                                                     FragrecordPtr);
  void drop_fragment_unmap_pages(Signal*, TablerecPtr, FragrecordPtr, Uint32);
  void drop_fragment_unmap_page_callback(Signal* signal, Uint32, Uint32);
  void drop_fragment_fsremove_init(Signal*, TablerecPtr, FragrecordPtr);
  void lcp_open_ctl_file(Signal*, Uint32, Uint32, Uint32, Uint32);
  void lcp_read_ctl_file(Signal*, Uint32, Uint32, Uint32, Uint32, Uint32);
  void lcp_close_ctl_file(Signal*, Uint32, Uint32);
  bool handle_ctl_info(TablerecPtr, FragrecordPtr, Uint32);
  void lcp_read_completed(Signal *, TablerecPtr, FragrecordPtr);
  void drop_fragment_fsremove(Signal *, TablerecPtr, FragrecordPtr);
  void drop_fragment_fsremove_done(Signal *, TablerecPtr, FragrecordPtr);

  // Initialisation
  void initData();
  void initRecords(const ndb_mgm_configuration_iterator *mgm_cfg);

  // 2 words for optional GCI64 + AUTHOR info
#define EXTRA_COPY_PROC_WORDS 2
#define MAX_COPY_PROC_LEN (MAX_ATTRIBUTES_IN_TABLE + EXTRA_COPY_PROC_WORDS)

  void deleteScanProcedure(Signal *signal, Operationrec *regOperPtr);
  void allocCopyProcedure();
  void freeCopyProcedure();
  void releaseCopyProcedure(StoredProcPtr storedPtr);
  void copyProcedure(Signal* signal,
                     TablerecPtr regTabPtr,
                     Operationrec* regOperPtr);
  void scanProcedure(Signal* signal,
                     Operationrec* regOperPtr,
                     StoredProcPtr & storedPtr,
                     SectionHandle* handle,
                     bool isCopy);
  void storedProcBufferSeizeErrorLab(Signal* signal,
                                     Operationrec* regOperPtr,
                                     Uint32 storedProcPtr,
                                     Uint32 errorCode);

//-----------------------------------------------------------------------------
// Table Descriptor Memory Manager
//-----------------------------------------------------------------------------

// Public methods
  Uint32 getTabDescrOffsets(Uint32, Uint32, Uint32, Uint32, Uint32*);
  Uint32 getDynTabDescrOffsets(Uint32 MaskSize, Uint32* offset);
  Uint32* allocTabDescr(Uint32 allocSize, Uint32 tableId);
  void releaseTabDescr(Uint32* desc);

// Private methods
  void seizeOpRec(OperationrecPtr& regOperPtr);
  bool seizeFragrecord(FragrecordPtr& regFragPtr);
  void seizeFragoperrec(FragoperrecPtr& fragOperPtr);
  void seizeAlterTabOperation(AlterTabOperationPtr& alterTabOpPtr);
  void releaseFragoperrec(FragoperrecPtr fragOperPtr);
  void releaseFragrec(FragrecordPtr);
  void releaseAlterTabOpRec(AlterTabOperationPtr regAlterTabOpPtr);

//----------------------------------------------------------------------------
// Page Memory Manager
//----------------------------------------------------------------------------
  
// Public methods
  void allocConsPages(EmulatedJamBuffer* jamBuf,
                      Tablerec *regTabPtr,
                      Uint32 noOfPagesToAllocate,
                      Uint32& noOfPagesAllocated,
                      Uint32& allocPageRef);
  void returnCommonArea(Uint32 retPageRef, Uint32 retNo);
  void update_pages_allocated(int ret_num);
  void initializePage();

  Uint32 nextHigherTwoLog(Uint32 input);

  Uint32 m_pages_allocated;
  Uint32 m_pages_allocated_max;

public:
  Uint32 get_pages_allocated() { return m_pages_allocated; }
private:

//------------------------------------------------------------------------------------------------------
// Page Mapper, convert logical page id's to physical page id's
// The page mapper also handles the pages allocated to the fragment.
//------------------------------------------------------------------------------------------------------
//
// Public methods
  Uint32 getRealpid(Fragrecord* regFragPtr, Uint32 logicalPageId);
  Uint32 getRealpidCheck(Fragrecord* regFragPtr, Uint32 logicalPageId);
  Uint32 getRealpidScan(Fragrecord* regFragPtr,
                        Uint32 logicalPageId,
                        Uint32 **next_ptr,
                        Uint32 **prev_ptr);
  void set_last_lcp_state(Fragrecord*, Uint32, bool);
  void set_last_lcp_state(Uint32*, bool);
  bool get_last_lcp_state(Uint32 *prev_ptr);
  bool get_lcp_scanned_bit(Fragrecord *, Uint32);
  bool get_lcp_scanned_bit(Uint32 *next_ptr);
  // void reset_lcp_scanned_bit(Fragrecord*, Uint32);
  void reset_lcp_scanned_bit(Uint32 *next_ptr);
  Uint32 clear_leaked_lcp_scanned_bits(Fragrecord *fragPtrP, bool report);

  Uint32 getNoOfPages(Fragrecord* regFragPtr);
  Uint32 getEmptyPage(Fragrecord* regFragPtr);
  Uint32 allocFragPage(EmulatedJamBuffer* jamBuf,
                       Uint32 * err, 
                       Fragrecord* regFragPtr,
                       Tablerec *regTabPtr);
  Uint32 allocFragPage(Uint32 * err,
                       Tablerec*,
                       Fragrecord*,
                       Uint32 page_no);
  void releaseFragPage(Fragrecord* regFragPtr,
                       Uint32 logicalPageId,
                       PagePtr);
  void rebuild_page_free_list(Signal*);
  Uint32 get_empty_var_page(Fragrecord* frag_ptr, Tablerec*);
  void init_page(Fragrecord*, PagePtr, Uint32 page_no);
  
// Private methods
  void errorHandler(Uint32 errorCode);
  Uint32 insert_new_page_into_page_map(EmulatedJamBuffer *jamBuf,
                                       Fragrecord *fragPtrP, PagePtr pagePtr,
                                       Uint32 noOfPagesAllocated);
  Uint32 remove_first_free_from_page_map(EmulatedJamBuffer *jamBuf,
                                         Fragrecord *fragPtrP, PagePtr pagePtr);
  void remove_page_id_from_dll(Fragrecord *fragPtrP, Uint32 page_no,
                               Uint32 pagePtrI, Uint32 *ptr);
  void handle_lcp_skip_bit(EmulatedJamBuffer *jamBuf, Fragrecord *fragPtrP,
                           PagePtr pagePtr, Uint32 page_no);
  void handle_new_page(EmulatedJamBuffer *jamBuf,
                       Fragrecord *fragPtrP,
                       Tablerec *tabPtrP,
                       PagePtr pagePtr,
                       Uint32 page_no);

  void record_delete_by_pageid(Signal *signal, Uint32 tableId,
                               Uint32 fragmentId, ScanOp &scan, Uint32 page_no,
                               Uint32 record_size, bool set_scan_state);

  void record_delete_by_rowid(Signal *signal, Uint32 tableId, Uint32 fragmentId,
                              ScanOp &scan, Local_key &key, Uint32 foundGCI,
                              bool set_scan_state);

  //---------------------------------------------------------------
  // Variable Allocator
  // Allocates and deallocates tuples of fixed size on a fragment.
  //---------------------------------------------------------------
  //
  // Public methods

  void init_list_sizes(void);

  // Private methods

  Uint32 get_alloc_page(Fragrecord *const, Uint32);
  void update_free_page_list(Fragrecord *const, Ptr<Page>);

#if 0  
  Uint32 calc_free_list(const Tablerec* regTabPtr, Uint32 sz) const {
    return regTabPtr->m_disk_alloc_info.calc_page_free_bits(sz);
  }
#endif

  Uint32 calculate_free_list_impl(Uint32) const;
  Uint32 calculate_free_list_for_alloc(Uint32) const;
  Uint64 calculate_used_var_words(Fragrecord* fragPtr);
  void remove_free_page(Fragrecord*, Var_page*, Uint32);
  void insert_free_page(Fragrecord*, Var_page*, Uint32);

//---------------------------------------------------------------
// Fixed Allocator
// Allocates and deallocates tuples of fixed size on a fragment.
//---------------------------------------------------------------
//
// Public methods
  Uint32* alloc_var_row(Signal*,
                        Uint32 * err,
                        Fragrecord* const,
                        Tablerec* const,
                        Uint32,
                        Local_key*,
                        Uint32*,
                        bool);
  void free_var_rec(Fragrecord*, Tablerec*, Local_key*, Ptr<Page>);
  Uint32* alloc_var_part(Uint32*err,
                         Fragrecord*,
                         Tablerec*,
                         Uint32,
                         Local_key*,
                         Uint32,
                         bool);
  Uint32 *realloc_var_part(Uint32 * err, Fragrecord*, Tablerec*,
                           PagePtr, Var_part_ref*, Uint32, Uint32);
  
  void move_var_part(Fragrecord* fragPtr,
                     Tablerec* tabPtr,
                     PagePtr pagePtr,
                     Var_part_ref* refptr,
                     Uint32 size,
                     Tuple_header *org);

   void free_var_part(Fragrecord* fragPtr,
                      Tablerec* tabPtr,
                      Local_key* key);
  void free_var_part(Fragrecord* fragPtr,
                     PagePtr pagePtr,
                     Uint32 page_idx);

  void validate_page(TablerecPtr, Var_page* page);
  
  Uint32* alloc_fix_rec(EmulatedJamBuffer* jamBuf,
                        Uint32* err,
                        Fragrecord* const,
                        Tablerec* const,
                        Local_key*,
                        Uint32*);
  void free_fix_rec(Fragrecord*,
                    Tablerec*,
                    Local_key*,
                    Fix_page*);
  
  Uint32* alloc_fix_rowid(Uint32 * err,
                          Fragrecord* const,
                          Tablerec* const,
                          Local_key*,
                          Uint32 *);
// Private methods
  void convertThPage(Fix_page* regPagePtr,
		     Tablerec*,
		     Uint32 mm);

  /**
   * Return offset
   */
  Uint32 alloc_tuple_from_page(Fragrecord *regFragPtr, Fix_page *regPagePtr);

  //---------------------------------------------------------------
  // Temporary variables used for storing commonly used variables
  // in certain modules
  //---------------------------------------------------------------

  Uint32 c_lcp_scan_op;

  // readAttributes and updateAttributes module
  //------------------------------------------------------------------------------------------------------
  // Common stored variables. Variables that have a valid value always.
  //------------------------------------------------------------------------------------------------------
  bool m_immediate_flag;  // Temporary variable
  Fragoperrec *fragoperrec;
  Uint32 cfirstfreeFragopr;
  Uint32 cnoOfFragoprec;
  RSS_OP_COUNTER(cnoOfFreeFragoprec);
  RSS_OP_SNAPSHOT(cnoOfFreeFragoprec);

  /*
   * DefaultValuesFragment is a normal struct Fragrecord.
   * It is TUP block-variable.
   * There is only ONE DefaultValuesFragment shared
   * among all table fragments stored by this TUP block.
   */
  FragrecordPtr DefaultValuesFragment;
  RSS_OP_SNAPSHOT(defaultValueWordsHi);
  RSS_OP_SNAPSHOT(defaultValueWordsLo);

  AlterTabOperation *alterTabOperRec;
  Uint32 cfirstfreeAlterTabOp;
  Uint32 cnoOfAlterTabOps;

  HostBuffer *hostBuffer;

  NdbMutex c_page_map_pool_mutex;
  DynArr256Pool c_page_map_pool;
  Operationrec_pool c_operation_pool;

  bool c_restart_allow_use_spare;
  Page_pool c_page_pool;

  /* read ahead in pages during disk order scan */
  Uint32 m_max_page_read_ahead;
  Uint16 m_max_row_versions_per_transaction;

 public:
  Tablerec *tablerec;
  Uint32 cnoOfTablerec;

 private:
  RSS_OP_COUNTER(cnoOfFreeTabDescrRec);
  RSS_OP_SNAPSHOT(cnoOfFreeTabDescrRec);
  // c_page_map_pool_ptr, prepare_fragptr, prepare_tabptr are at the top of
  // this class for low-offset access on the PK-read hot path.

  /*
   * Per-instance scratch used by KeyReqStruct so the struct itself does not
   * have to carry these large arrays on the stack. TUP signal handling is
   * serialized within an Dbtup instance (one instance per LDM / query
   * thread), so these scratch buffers are not accessed reentrantly.
   */
  Uint16 m_var_pos_scratch[2][2 * MAX_ATTRIBUTES_IN_TABLE + 1];
  AttributeMask m_changeMask_scratch;

  TablerecPtr m_curr_tabptr;
  FragrecordPtr m_curr_fragptr;

  PagePtr prepare_pageptr;
  Uint32 *prepare_tuple_ptr;
#ifdef VM_TRACE
  Local_key prepare_orig_local_key;
#endif
  Uint32 prepare_page_no;
  Uint32 prepare_page_idx;
  Uint64 c_debug_count;

  Uint32 cdata[32];
  Uint32 cdataPages[16];
  Uint32 cpackedListIndex;
  Uint32 cpackedList[ABS_MAX_NODES];
  Uint32 cerrorPackedDelay;
  Uint32 cfreeTdList[16];
  Uint32 clastBitMask;
  Uint32 clblPageCounter;
  Uint32 clblPagesPerTick;
  Uint32 clblPagesPerTickAfterSr;
  BlockReference clqhBlockref;
  Uint32 clqhUserpointer;
  Uint32 cminusOne;
  BlockReference cndbcntrRef;
  BlockReference cownref;
  Uint32 cownNodeId;
  Uint32 czero;

  // Must be large enough to hold attrinfo for interpreted operations with
  // MAX_ATTRIBUTES_IN_TABLE (4096) columns: 5-word header + initialRead
  // (up to 4096) + finalUpdate (up to MAX_TUPLE_SIZE_IN_WORDS + 4096) +
  // finalRead (up to 4096) + program + subroutines. Also used for trigger
  // before/after value buffers requiring MAX_TUPLE_SIZE_IN_WORDS +
  // MAX_ATTRIBUTES_IN_TABLE (22096) words. Includes headroom for copy
  // algorithm overwrites.
#define ZATTR_BUFFER_SIZE 32768
  Uint32
    cCopyStoredProcedure[ZMAX_PARALLEL_COPY_FRAGMENT_OPS][MAX_ATTRIBUTES_IN_TABLE + EXTRA_COPY_PROC_WORDS];
  Uint32 clogMemBuffer[ZATTR_BUFFER_SIZE + 16];
  Uint32 coutBuffer[ZATTR_BUFFER_SIZE + 16];
  Uint32 cinBuffer[ZATTR_BUFFER_SIZE + 16];
  Uint32 cheapMemory[ZATTR_BUFFER_SIZE + 16];
  /*
   * Never cleared, a slot is only valid when its bit is set in
   * KeyReqStruct::m_interpreter_input_defined / m_interpreter_output_defined.
   */
  Uint32 c_interpreter_output[2 * AttributeHeader::MaxInterpreterOutputIndex];
  Uint64 m_interpreter_input[AttributeHeader::MaxInterpreterInputIndex];
  static_assert(AttributeHeader::MaxInterpreterOutputIndex <= 32,
                "KeyReqStruct::m_interpreter_output_defined is 32 bits");
  static_assert(AttributeHeader::MaxInterpreterInputIndex <= 32,
                "KeyReqStruct::m_interpreter_input_defined is 32 bits");

  /* Per-LDM-thread scratch buffer for AggInterpreter / JoinAggInterpreter
   * column reads.  Used as `m_attr_read_buf` by ProcessRec:
   *   - GROUP BY key assembly (prologue) concatenates all GB cols here
   *   - kOpLoadCol writes one column at a time here; string MIN/MAX
   *     captures keep a pointer into this buffer alive within a single
   *     ProcessRec call until kOpMax / kOpMin consumes it.
   * Liveness is per-ProcessRec-call; the buffer is reused (m_attr_read_pos
   * resets on each opcode loop iteration).  Since Dbtup is a per-LDM-thread
   * block instance, this is automatically per-thread without locking.
   * Sized to NDB_MAX_TUPLE_SIZE so any single-row projection that NDB can
   * construct fits.  See AggInterpreter::m_attr_read_buf for the contract. */
  Uint32 m_agg_attr_read_buf[MAX_TUPLE_SIZE_IN_WORDS];
 public:
  Uint32* getAggAttrReadBuf() { return m_agg_attr_read_buf; }
  static constexpr Uint32 AGG_ATTR_READ_BUF_WORD_SIZE =
      MAX_TUPLE_SIZE_IN_WORDS;

  /* D26: per-LDM-thread scratch buffer for the strnxfrm_hash computation in
   * AggHashTable::hashKeyFull on the CTE lookup/find path.  The CTE
   * JoinAggInterpreter (and its single AggHashTable) is shared across LDM
   * threads, so the interpreter's own m_xfrm_buf must NOT be used by the
   * mutex-free lookup path — concurrent strnxfrm_hash calls from different
   * threads would overwrite one scratch buffer mid-computation, corrupt the
   * hash, route to the wrong bucket and spuriously miss an existing group.
   * Dbtup is a per-LDM-thread block instance, so this buffer is automatically
   * per-thread without locking (the same rationale as m_agg_attr_read_buf and
   * Dbspj::cte_lookup_hash_key's m_buffer0).  Sized to the worst-case
   * strnxfrm_hash output of a single GROUP BY key column: a column is bounded
   * by MAX_KEY_SIZE_IN_WORDS words and strnxfrm_hash_len() expands by at most
   * strxfrm_multiply (<= 8), so 8 * MAX_KEY_SIZE_IN_WORDS words is always
   * large enough for any pushed-down GROUP BY key.  Accessed cross-block by
   * Dblqh via c_tup on the same thread. */
  Uint32 m_agg_xfrm_buf[8 * MAX_KEY_SIZE_IN_WORDS];
  static constexpr Uint32 AGG_XFRM_BUF_BYTE_SIZE =
      8 * MAX_KEY_SIZE_IN_WORDS * 4;
  uchar* getAggXfrmBuf() { return reinterpret_cast<uchar*>(m_agg_xfrm_buf); }
  Uint32 getAggXfrmBufLen() { return AGG_XFRM_BUF_BYTE_SIZE; }
 private:

  /*
   * In executeTrigger()
   *   - cinBuffer also used for key
   *   - coutBuffer also used for after values
   *   - clogMemBuffer also used for before values
   */
  static_assert(sizeof(clogMemBuffer) >=
                sizeof(Uint32) *
                    (MAX_TUPLE_SIZE_IN_WORDS + MAX_ATTRIBUTES_IN_TABLE));
  static_assert(sizeof(coutBuffer) >=
                sizeof(Uint32) *
                    (MAX_TUPLE_SIZE_IN_WORDS + MAX_ATTRIBUTES_IN_TABLE));
  static_assert(sizeof(cinBuffer) >=
                sizeof(Uint32) *
                    (MAX_KEY_SIZE_IN_WORDS + MAX_ATTRIBUTES_IN_INDEX));

  Uint32 ctemp_page[ZWORDS_ON_PAGE];
  Uint32 ctemp_var_record[ZWORDS_ON_PAGE];

  // Trigger variables
  Uint32 c_maxTriggersPerTable;
  Uint32 m_max_parallel_index_build;

  Uint32 c_errorInsert4000TableId;
  Uint32 c_min_list_size[MAX_FREE_LIST + 1];
  Uint32 c_max_list_size[MAX_FREE_LIST + 1];

  void initGlobalTemporaryVars();
  void reportMemoryUsage(Signal *signal, int incDec);

#ifdef VM_TRACE
  struct Th {
    Uint32 data[1];
  };
  friend class NdbOut &operator<<(NdbOut &, const Operationrec &);
  friend class NdbOut &operator<<(NdbOut &, const Th &);
#endif

  void expand_tuple(KeyReqStruct*,
                    Uint32 sizes[2],
                    Tuple_header *org, 
		    const Tablerec*,
                    bool disk,
                    bool from_lcp_keep = false);
  void shrink_tuple(KeyReqStruct*,
                    Uint32 sizes[2],
                    const Tablerec*,
		    bool disk);
  
  Uint32* get_ptr(Var_part_ref);
  Uint32* get_ptr(PagePtr*, Var_part_ref);
  Uint32* get_ptr(PagePtr*, const Local_key*, const Tablerec*);
  Uint32* get_dd_info(PagePtr*,
                      const Local_key,
                      const Tablerec*,
                      Uint32 &len);
  Uint32* get_default_ptr(const Tablerec*, Uint32&);
  Uint32 get_len(Ptr<Page>* pagePtr, Var_part_ref ref);

  static constexpr Uint32 COPY_TUPLE_HEADER32 = 4;

  Tuple_header* alloc_copy_tuple(const Tablerec* tabPtrP,
                                 Uint32 **ptr,
                                 bool init) {
    *ptr = (Uint32*)
      lc_ndbd_pool_malloc(tabPtrP->total_rec_size * 4,
                          RG_TRANSACTION_MEMORY,
                          getThreadId(),
                          false);
    Uint32 *dst = *ptr;
    if (unlikely(dst == 0))
      return nullptr;
#ifdef ERROR_INSERT
    m_copy_tuple_alloc_count++;
#endif
    if (init) {
      std::memset(dst, 0, tabPtrP->total_rec_size);
    } else {
#ifdef HAVE_VALGRIND
      std::memset(dst, 0, tabPtrP->total_rec_size);
#endif
    }
    Uint32 count = tabPtrP->m_no_of_attributes;
    ChangeMask *mask = (ChangeMask *)(dst + COPY_TUPLE_HEADER32);
    mask->m_cols = count;
    return (Tuple_header *)(mask->end_of_mask(count));
  }

  void free_copy_tuple(Uint32 **ptr) {
#ifdef ERROR_INSERT
    m_copy_tuple_alloc_count--;
#endif
    lc_ndbd_pool_free(*ptr);
    *ptr = nullptr;
  }

  Tuple_header *get_copy_tuple(Uint32 *rawptr) {
    return (Tuple_header *)(get_change_mask_ptr(rawptr)->end_of_mask());
  }

  ChangeMask *get_change_mask_ptr(Uint32 *rawptr) {
    return (ChangeMask *)(rawptr + COPY_TUPLE_HEADER32);
  }

  ChangeMask *get_change_mask_ptr(const Tablerec *tabP,
                                  Tuple_header *copytuple) {
    Uint32 *raw = (Uint32 *)copytuple;
    Uint32 *tmp = raw - (1 + ((tabP->m_no_of_attributes + 31) >> 5));
    ChangeMask *mask = (ChangeMask *)tmp;
    assert(mask->end_of_mask() == raw);
    assert(get_copy_tuple(tmp - COPY_TUPLE_HEADER32) == copytuple);
    return mask;
  }

  void deref_disk_page(Signal*, OperationrecPtr, Fragrecord*, Tablerec*);
  void deref_disk_page_callback(Signal*, Uint32, Uint32);
  void disk_page_dirty_header(Signal*,Fragrecord*,Local_key,PagePtr,Int32);
  void disk_page_dirty_header_callback(Signal*, Uint32, Uint32);
  /**
   * prealloc space from disk
   *   key.m_file_no  contains file no
   *   key.m_page_no  contains disk page
   *   key.m_page_idx contains byte preallocated
   */
  int disk_page_prealloc(Signal*,
                         FragrecordPtr,
                         Tablerec*,
                         Local_key*,
                         Uint32);
  void disk_page_prealloc_dirty_page(Disk_alloc_info&, 
				     Ptr<Page>,
                                     Uint32,
                                     Uint32,
                                     Fragrecord*);
  void disk_page_prealloc_transit_page(Fragrecord *fragPtrP,
				       Ptr<Page_request>,
                                       Uint32,
                                       Uint32);
  
  void disk_page_abort_prealloc(Signal*, Fragrecord*,Local_key*, Uint32);
  void disk_page_abort_prealloc_callback(Signal*, Uint32, Uint32);
  void disk_page_abort_prealloc_callback_1(Signal*, Fragrecord*,
					   PagePtr, Uint32, Int32);
  
  void disk_page_prealloc_callback(Signal*, Uint32, Uint32);
  void disk_page_prealloc_initial_callback(Signal*, Uint32, Uint32);
  void disk_page_prealloc_callback_common(Signal*, 
					  Ptr<Page_request>, 
					  FragrecordPtr,
					  Ptr<Page>);
  
  void disk_page_alloc(Signal*,
		       Tablerec*,
                       Fragrecord*,
                       Local_key*,
                       PagePtr,
                       Uint32,
                       const Local_key*,
                       Uint32 alloc_size,
                       Uint32 extra_alloc);
  void disk_page_free(Signal*,
		      Tablerec*,
                      Fragrecord*,
                      const Local_key&,
                      PagePtr,
                      Uint32,
                      const Local_key*,
                      Uint32 alloc_size);
  
  void disk_page_commit_callback(Signal*, Uint32 opPtrI, Uint32 page_id);  
  
  void disk_page_log_buffer_callback(Signal*, Uint32 opPtrI, Uint32); 

  void disk_page_alloc_extent_log_buffer_callback(Signal*, Uint32, Uint32);
  void disk_page_free_extent_log_buffer_callback(Signal*, Uint32, Uint32);
  
  Uint64 disk_page_undo_alloc(Signal *signal,
                              Page*,
                              const Local_key*,
                              Uint32 gci,
                              Uint32 logfile_group_id,
                              Uint32 alloc_size);

  Uint64 disk_page_undo_update(Signal *signal,
                               Page*,
                               const Local_key*,
			       const Uint32*,
                               Uint32 sz,
			       Uint32 gci,
                               Uint32 logfile_group_id,
                               Uint32 alloc_size,
                               bool var_disk);
  
  Uint64 disk_page_undo_free(Signal *signal,
                             Page*,
                             const Local_key&,
			     const Uint32*,
                             Uint32 sz,
			     Uint32 gci,
                             Uint32 logfile_group_id,
                             Uint32 alloc_size,
                             bool var_disk);

  void undo_createtable_logsync_callback(Signal* signal, Uint32, Uint32);

  void drop_table_logsync_callback(Signal*, Uint32, Uint32);
  void drop_table_log_buffer_callback(Signal*, Uint32, Uint32);

  void disk_page_set_dirty(Ptr<Page>, Fragrecord *fragPtrP);
  void restart_setup_page(Fragrecord *fragPtrP,
                          Disk_alloc_info&,
                          Ptr<Page>,
                          Int32 estimate);
  void update_extent_pos(EmulatedJamBuffer* jamBuf,
                         Fragrecord *fragPtrP,
                         Ptr<Extent_info>,
                         Uint32 before_bits,
                         Uint32 after_bits,
                         Int32 delta);

  void disk_page_move_page_request(Disk_alloc_info &alloc, Ptr<Extent_info>,
                                   Ptr<Page_request> req, Uint32 old_idx,
                                   Uint32 new_idx);

  void disk_page_move_dirty_page(Disk_alloc_info &alloc,
                                 Ptr<Extent_info> extentPtr, Ptr<Page> pagePtr,
                                 Uint32 old_idx, Uint32 new_idx, Fragrecord *);

  void disk_page_get_allocated(const Tablerec *, const Fragrecord *,
                               Uint64 res[2]);
  /**
   * Disk restart code
   */
 public:
  int disk_page_load_hook(Uint32 page_id);

  void disk_page_unmap_callback(Uint32 when, Uint32 page, Uint32 dirty_count,
                                Uint32 ptrI);
  
  int disk_restart_alloc_extent(EmulatedJamBuffer* jamBuf, 
                                Uint32 tableId,
                                Uint32 fragId,
                                Uint32 create_table_version,
				const Local_key* key,
                                Uint32 extent_no,
                                Uint32 pages);
  void disk_restart_page_bits(EmulatedJamBuffer* jamBuf,
                              Uint32 tableId,
                              Uint32 fragId,
                              Uint32 create_table_version,
			      const Local_key*,
                              Uint32 bits);
  void disk_restart_undo(Signal* signal,
                         Uint64 lsn,
			 Uint32 type,
                         const Uint32 * ptr,
                         Uint32 len);

  void verify_undo_log_execution();
  /**
   * One UNDO record executed during restart, the record itself is in
   * m_data. f_undo holds the record just received, a record that waits for
   * its page to be read is a copy of f_undo in c_apply_undo_pool. An RWPool
   * record must fit in one page, so this holds only what a waiting record
   * needs; disk_restart_undo_callback() finds the table, fragment and page
   * and passes them in an Apply_undo_target.
   */
  struct Apply_undo {
    Uint64 m_lsn;
    Local_key m_key;
    Uint32 m_type;
    Uint32 m_len;
    Uint32 m_offset;
    Uint32 m_tot_len;
    bool m_in_intermediate_log_record;
    Uint32 nextList;
    union {
      Uint32 nextPool;
      Uint32 prevList;
    };
    Uint32 m_magic;
    Uint32 m_data[MAX_UNDO_DATA];

    Apply_undo();
  };
  static_assert(sizeof(Apply_undo) <= RWPage::RWPAGE_WORDS * sizeof(Uint32),
                "An Apply_undo record must fit in one RWPool page");

  /* Table, fragment and page of the UNDO record being applied */
  struct Apply_undo_target {
    Ptr<Tablerec> m_table_ptr;
    FragrecordPtr m_fragment_ptr;
    PagePtr m_page_ptr;
  };
  typedef RecordPool<RWPool<Apply_undo>> Apply_undo_pool;
  typedef DLCFifoList<Apply_undo_pool> Apply_undo_list;
  typedef LocalDLCFifoList<Apply_undo_pool> LocalApply_undo_list;

  Apply_undo_pool c_apply_undo_pool;

  struct Pending_undo_page {
    Pending_undo_page() {}
    Pending_undo_page(Uint32 file_no, Uint32 page_no) {
      m_file_no = file_no;
      m_page_no = page_no;
    }

    Uint16 m_file_no;
    Uint32 m_page_no;
    Apply_undo_list::Head m_apply_undo_head;

    Uint32 nextHash;
    union {
      Uint32 prevHash;
      Uint32 nextPool;
    };
    Uint32 m_magic;

    Uint32 hashValue() const { return m_file_no << 16 | m_page_no; }

    bool equal(const Pending_undo_page &obj) const {
      return m_file_no == obj.m_file_no && m_page_no == obj.m_page_no;
    }
  };

  typedef RecordPool<RWPool<Pending_undo_page>> Pending_undo_page_pool;
  typedef DLCHashTable<Pending_undo_page_pool> Pending_undo_page_hash;

  void disk_restart_lcp_id(Uint32 table, Uint32 frag, Uint32 lcpId,
                           Uint32 localLcpId);

  bool is_disk_columns_in_table(Uint32 tableId);

 private:
  bool c_started;

  /**
   * Rate-limited production logging of ZROWID_ALLOCATED (899) raised by
   * alloc_fix_rowid, to both the node log and the cluster log
   * (warningEvent). Silent until the node is started (REDO replay raises
   * 899 on replayed inserts by design); thereafter at most two lines per
   * 10 s window per instance with a suppressed-occurrence count.
   */
  NDB_TICKS m_rowid_899_window_start;
  Uint32 m_rowid_899_window_count;
  Uint32 m_rowid_899_suppressed;
  void log_rowid_already_allocated(Fragrecord *fragPtrP, Uint32 page_no,
                                   Uint32 page_idx, bool page_full);

  Pending_undo_page_pool c_pending_undo_page_pool;
  Pending_undo_page_hash c_pending_undo_page_hash;

  // these 2 were file-static before mt-lqh
  bool f_undo_done;
  Dbtup::Apply_undo f_undo;

  Uint32 m_disk_reorg_keep_lcp_bufsize;
  Uint32 m_disk_reorg_keep_lcp_buffer[MAX_TUPLE_SIZE_IN_WORDS + 4];

  // Error code when bailing out of scan
  Uint32 m_scan_error_code;
  void disk_restart_undo_next(Signal *, Uint32 applied = 0,
                              Uint32 count_pending = 1);
  void disk_restart_undo_lcp(Uint32,
                             Uint32,
                             Uint32 flag,
                             Uint32 lcpId,
                             Uint32 localLcpId,
                             Uint64 lsn);
  void release_undo_record(Ptr<Apply_undo>&, bool);

  Uint32* prepare_undo_varpage(Var_page*, Uint32, Uint32);

  void disk_restart_undo_callback(Signal* signal, Uint32, Uint32);
  void disk_restart_undo_alloc(Apply_undo*, const Apply_undo_target&);
  void disk_restart_undo_update(Apply_undo*, const Apply_undo_target&);
  void disk_restart_undo_update_first_part(Apply_undo*,
                                           const Apply_undo_target&);
  void disk_restart_undo_update_part(Apply_undo*, const Apply_undo_target&);
  void disk_restart_undo_free(Apply_undo*, const Apply_undo_target&, bool,
                              bool);
  void disk_restart_undo_page_bits(Signal*, Apply_undo*,
                                   const Apply_undo_target&);

#ifdef VM_TRACE
  void verify_page_lists(Disk_alloc_info &);
#else
  void verify_page_lists(Disk_alloc_info &) {}
#endif
  
  void findFirstOp(OperationrecPtr&);
  void findLastOp(OperationrecPtr&);
  bool is_rowid_in_remaining_lcp_set(const Page* page,
		                     Fragrecord* regFragPtr, 
                                     const Local_key& key1,
                                     const Dbtup::ScanOp& op,
                           Uint32 check_lcp_scanned_state_reversed);
  void update_gci(Fragrecord*, Tablerec*, Tuple_header*, Uint32);
  void commit_operation(Signal*,
                        Uint32,
                        Uint32,
                        Tuple_header*,
                        PagePtr,
			Operationrec*,
                        Fragrecord*,
                        Tablerec*,
                        Ptr<GlobalPage> diskPagePtr,
                        KeyReqStruct*);

  void commit_refresh(Signal *, Uint32, Uint32, Tuple_header *, PagePtr,
                      KeyReqStruct *, Operationrec *, Fragrecord *, Tablerec *,
                      Ptr<GlobalPage> diskPagePtr);

  int retrieve_data_page(Signal*,
                         Page_cache_client::Request,
                         OperationrecPtr,
                         Ptr<GlobalPage> &diskPagePtr,
                         Fragrecord *fragPtrP);
  int retrieve_log_page(Signal*,
                        FragrecordPtr,
                        OperationrecPtr,
                        Ptr<GlobalPage>,
                        Uint32,
                        Tuple_header*,
                        Tablerec*);

  void dealloc_tuple(Signal* signal,
                     Uint32,
                     Uint32,
                     Page*,
                     Tuple_header*,
                     KeyReqStruct*,
                     Operationrec*,
                     Fragrecord*,
                     Tablerec*,
                     Ptr<GlobalPage> diskPagePtr);

  bool store_extra_row_bits(Uint32, const Tablerec *, Tuple_header *, Uint32,
                            bool);
  void read_extra_row_bits(Uint32, const Tablerec *, Tuple_header *, Uint32 *,
                           bool);

  int handle_size_change_after_update(Signal *signal,
                                      KeyReqStruct* req_struct,
				      Tuple_header* org,
				      Operationrec*,
				      Fragrecord* regFragPtr,
				      Tablerec* regTabPtr,
				      Uint32 sizes[4]);
  void undo_mm_grow(Tuple_header *org, Operationrec *regOperPtr,
                    Fragrecord *regFragPtr, Tablerec *regTabPtr);
  int optimize_var_part(KeyReqStruct* req_struct,
                        Tuple_header* org,
                        Operationrec* regOperPtr,
                        Fragrecord* regFragPtr,
                        Tablerec* regTabPtr);

  /**
   * Setup all pointer on keyreqstruct to prepare for read
   *   req_struct->m_tuple_ptr is set to tuple to read
   */
  void prepare_read(KeyReqStruct *, Tablerec *const, bool disk);

  /* For debugging, dump the contents of a tuple. */
  void dump_tuple(const KeyReqStruct *req_struct, const Tablerec *tabPtrP);

#ifdef VM_TRACE
  void check_page_map(Fragrecord *);
  bool find_page_id_in_list(Fragrecord *, Uint32 pid);
#endif
  Uint32 *init_page_map_entry(Fragrecord *, Uint32);
  const char *insert_free_page_id_list(Fragrecord *fragPtrP,
                                       Uint32 logicalPageId, Uint32 *next,
                                       Uint32 *prev, Uint32 lcp_scanned_bit,
                                       Uint32 last_lcp_state);
  void remove_top_from_lcp_keep_list(Fragrecord *, Uint32 *);
  void insert_lcp_keep_list(Fragrecord *, Uint32 *, const Local_key *);
  void handle_lcp_drop_change_page(Fragrecord*,
                                   Uint32,
                                   PagePtr,
                                   bool);
  void handle_lcp_keep(Signal *, FragrecordPtr, ScanOp *);
  void handle_lcp_keep_commit(const Local_key *,
                              KeyReqStruct *,
                              Operationrec *,
                              Fragrecord *,
                              Tablerec *);
  void handle_disk_reorg_lcp_keep(const Local_key *,
                                  const Local_key *,
                                  Operationrec *,
                                  Fragrecord *,
                                  Tablerec *);

  void setup_lcp_read_copy_tuple(KeyReqStruct *, Operationrec *, Tablerec *);

 private:
  void release_c_free_scan_lock();
  void checkPoolShrinkNeed(Uint32 pool_index,
                           const TransientFastSlotPool &pool);
  void sendPoolShrink(Uint32 pool_index);
  void shrinkTransientPools(Uint32 pool_index);

  static const Uint32 c_transient_pool_count = 4;
  TransientFastSlotPool *c_transient_pools[c_transient_pool_count];
  Bitmask<1> c_transient_pools_shrinking;

  void release_scan_lock(ScanLockPtr);

  bool is_ttl_table(Tablerec* tabptr) {
    ndbassert(tabptr != nullptr);
    return tabptr->m_is_ttl_table != 0;
  }

  /**
   * TTL-aware row filter for handleReadReq. Only called when the
   * table is a TTL table (caller checks is_ttl_table first). Returns
   * 0 if the caller should continue to the read path; returns -1 if
   * the row is expired / only_expired-filtered and the caller must
   * propagate -1 to its caller (terrorCode set, tupkeyErrorLab called).
   */
  int handleReadReqTtl(Signal *signal,
                       Operationrec *regOperPtr,
                       Tablerec *regTabPtr,
                       KeyReqStruct *req_struct);
  /**
   * Rare error path: client sent ttl_only_expired for a non-TTL
   * table. Always returns -1. Marked cold/noinline so its body does
   * not sit in handleReadReq's hot text.
   */
  int handleReadReqOnlyExpiredOnNonTtlTable(KeyReqStruct *req_struct)
      __attribute__((noinline, cold));

  bool is_ttl_table(Uint32 table_id) {
    TablerecPtr tablePtr;
    tablePtr.i = table_id;
    ptrCheckGuard(tablePtr, cnoOfTablerec, tablerec);
    return is_ttl_table(tablePtr.p);
  }

  void print_checksum(const Uint32* data,
                      const Uint32 ref,
                      const Uint32 len,
                      const Uint32 line);

  bool is_ring_buffer_table(Tablerec* tabptr) {
    ndbassert(tabptr != nullptr);
    return (tabptr->m_ring_buffer_size != RNIL);
  }

  bool is_ring_buffer_table(Uint32 table_id) {
    TablerecPtr tablePtr;
    tablePtr.i = table_id;
    ptrCheckGuard(tablePtr, cnoOfTablerec, tablerec);
    return is_ring_buffer_table(tablePtr.p);
  }

  /**
   * Check if a tuple is a ring buffer meta row (ring_idx == 0).
   * Reads ring_idx directly from the tuple via the attribute descriptor.
   * Caller must ensure is_ring_buffer_table(regTabPtr) is true.
   */
  bool isRingBufferMetaRow(Tablerec *regTabPtr, const Tuple_header *tuple_ptr) {
    ndbassert(is_ring_buffer_table(regTabPtr));
    Uint32 col_no = regTabPtr->m_ring_idx_col_no;
    Uint32 attrDes2 = regTabPtr->tabDescriptor[col_no * ZAD_SIZE + 1];
    Uint32 readOffset = AttributeOffset::getOffset(attrDes2);
    return (tuple_ptr->m_data[readOffset] == 0);
  }

  /**
   * Ring buffer write guard predicate (used by execTUPKEYREQ).
   * Returns true if this operation is a user-direct write to a ring-buffer
   * table that must be rejected with ZRING_BUFFER_DIRECT_WRITE_ERROR.
   * Writes via the internal ring-buffer writer (ring_buffer_op) and writes
   * from a replica applier (is_replica_applier) are allowed through.
   * Caller extracts is_replica_applier from the LQH flags mask — we don't
   * do it here because Dblqh::TcConnectionrec is defined in Dblqh.hpp,
   * which includes Dbtup.hpp; pulling that symbol in here would create a
   * circular header dependency.
   */
  /**
   * Invariant note: the replica-applier flag is only carried by the
   * primary-replica operation; LQH does not forward it to backup
   * replicas. Applier writes still pass the guard on backups because
   * ha_ndbcluster couples the applier bypass with OO_RING_BUFFER_OP
   * (ring_buffer_op below), which IS forwarded. Keep that coupling if
   * the handler's applier path is ever changed.
   */
  bool is_ring_buffer_write_blocked(Tablerec *regTabPtr,
                                    Uint32 Roptype,
                                    const Operationrec *regOperPtr,
                                    bool is_replica_applier) {
    if (!is_ring_buffer_table(regTabPtr)) return false;
    if (Roptype != ZINSERT && Roptype != ZWRITE &&
        Roptype != ZUPDATE && Roptype != ZDELETE &&
        Roptype != ZREFRESH) return false;
    if (regOperPtr->ring_buffer_op) return false;
    /*
     * An only-expired delete (the TTL purge reclaiming an expired row)
     * passes without ring_buffer_op. The flag is inherited from the
     * only-expired scan whose lock the delete takes over, and
     * handleDeleteReq rejects such a delete on a live row, so it can only
     * remove an expired data row; that never breaks a ring invariant
     * (Ring_meta.count is a span of occupied slots, not an exact count).
     * The NDB API rejects only-expired combined with ignore-TTL (4360), so
     * an only-expired delete cannot skip the expiry check.
     */
    if (Roptype == ZDELETE && regOperPtr->ttl_only_expired) return false;
    return !is_replica_applier;
  }

  /**
   * Ring buffer meta-row filter predicate (used by handleReadReq).
   * Returns true if the tuple at tuple_ptr is a meta row (ring_idx=0) that
   * must be hidden from this read. Reads via the internal ring-buffer
   * writer (ring_buffer_op) and diagnostic reads with
   * ndb_ring_buffer_show_meta set are allowed to see meta rows.
   */
  bool is_ring_buffer_meta_row_hidden(Tablerec *regTabPtr,
                                      const Operationrec *regOperPtr,
                                      const Tuple_header *tuple_ptr) {
    if (!is_ring_buffer_table(regTabPtr)) return false;
    if (regOperPtr->ring_buffer_op) return false;
    if (regOperPtr->ring_buffer_show_meta) return false;
    return isRingBufferMetaRow(regTabPtr, tuple_ptr);
  }

  /**
   * Pure tuple property: is this tuple a ring-buffer meta row (ring_idx=0)?
   * Safe to call on any table — first checks is_ring_buffer_table.
   * Used by trigger-fire paths to skip secondary-index and FK triggers:
   * meta-row user columns are zeroed and would collide on UNIQUE / violate
   * FK constraints. Deliberately does NOT consult Operationrec flags —
   * trigger skip is a tuple property, not an operation property (e.g.
   * SUMA triggers still need to fire on the meta row for replication).
   */
  bool is_ring_buffer_meta_tuple(Tablerec *regTabPtr,
                                 const Tuple_header *tuple_ptr) {
    return is_ring_buffer_table(regTabPtr) &&
           isRingBufferMetaRow(regTabPtr, tuple_ptr);
  }

public:
  Dbtup *m_curr_tup;
  Uint32 *m_copy_tuple_used;
  static Uint64 getTransactionMemoryNeed(
    const Uint32 ldm_instance_count,
    const ndb_mgm_configuration_iterator * mgm_cfg);
  bool seize_op_rec(Uint32 userptr,
                    BlockReference ref,
                    Uint32 &i_val,
                    Operationrec **opPtrP);
  Operationrec* get_operation_ptr(Uint32 i);
  void release_op_rec(Uint32 opPtrI,
                      Operationrec *opPtrP);
  Uint32 getDBACC()
  {
    return m_acc_block;
  }
  Uint32 getDBTUP()
  {
    return m_tup_block;
  }
  Uint32 getDBLQH()
  {
    return m_lqh_block;
  }
  Uint32 getDBTUX()
  {
    return m_tux_block;
  }
  Uint32 getBACKUP()
  {
    return m_backup_block;
  }
  Operationrec* getOperationPtrP(Uint32 opPtrI);

  static Uint32 sizeOfReadFunction()
  {
    Uint32 loc_tableDescriptor[1];
    ReadFunction* tmp= (ReadFunction*)&loc_tableDescriptor[0];
    Uint32* start= &loc_tableDescriptor[0];
    Uint32* end= (Uint32*)(tmp + 1);
    return (Uint32)(end - start);
  }
  static Uint32 getTabDescPerAttribute()
  {
    return
    sizeOfReadFunction() + // Read
    sizeOfReadFunction() + // UPDATE
    (sizeof(char*) >> 2) + // Charset
    ZAD_SIZE +             // Descriptor
    1 +                    // real order
    InternalMaxDynFix;     // Worst case dynamic
  }
  static Uint32 getTabDescPerTable()
  {
    return 0;
  }

  static size_t getTableRecordSize()
  {
    return sizeof(struct Tablerec) +
           (4 * getTabDescPerTable());
  }
  static size_t getFragmentRecordSize()
  {
    return sizeof(struct Fragrecord);
  }
  static size_t getTriggerRecordSize()
  {
    return sizeof(struct TupTriggerData);
  }
  static size_t getAttributeRecordSize()
  {
    return (4 * (getTabDescPerAttribute() + 1));
  }
};


inline void
Dbtup::prepare_op_pointer(Uint32 opPtrI,
                          Dbtup::Operationrec *opPtrP)
{
  /* Cannot use jam here, called from other thread */
  Uint32 *op_ptr = (Uint32*)opPtrP;
  NDB_PREFETCH_WRITE(op_ptr);
  NDB_PREFETCH_WRITE(op_ptr + 16);
  prepare_oper_ptr.i = opPtrI;
  prepare_oper_ptr.p = opPtrP;
  opPtrP->m_disk_callback_page = RNIL;
  opPtrP->m_disk_extra_callback_page = RNIL;
}

inline void
Dbtup::set_disk_callback_page(Uint32 page_id)
{
  prepare_oper_ptr.p->m_disk_callback_page = page_id;
}

inline void
Dbtup::release_op_rec(Uint32 opPtrI,
                      Dbtup::Operationrec *opPtrP)
{
  /* Cannot use jam here, called from other thread */
  OperationrecPtr opPtr;
  opPtr.i = opPtrI;
  opPtr.p = opPtrP;
  c_operation_pool.release(opPtr);
  checkPoolShrinkNeed(DBTUP_OPERATION_RECORD_TRANSIENT_POOL_INDEX,
                      c_operation_pool);
}

inline void Dbtup::checkPoolShrinkNeed(const Uint32 pool_index,
                                       const TransientFastSlotPool &pool) {
#if defined(VM_TRACE) || defined(ERROR_INSERT)
  ndbrequire(pool_index < c_transient_pool_count);
  ndbrequire(c_transient_pools[pool_index] == &pool);
#endif
  if (pool.may_shrink()) {
    sendPoolShrink(pool_index);
  }
}

inline Uint32 Dbtup::get_current_frag_page_id() {
  return prepare_pageptr.p->frag_page_id;
}

inline void Dbtup::setup_fixed_tuple_ref_opt(KeyReqStruct *req_struct) {
  req_struct->m_page_ptr = prepare_pageptr;
  req_struct->m_tuple_ptr = (Tuple_header *)prepare_tuple_ptr;
}

inline void Dbtup::setup_fixed_tuple_ref(KeyReqStruct *req_struct,
                                         Operationrec *regOperPtr,
                                         Tablerec *regTabPtr) {
  PagePtr page_ptr;
  Uint32 *ptr = get_ptr(&page_ptr, &regOperPtr->m_tuple_location, regTabPtr);
  /*
   * Prefetch the first two cache lines of the tuple. Most rows span at
   * least two lines, and even when they don't the second prfm is benign
   * (bandwidth-cheap, same 4KB page). These issue in parallel with the
   * subsequent prepare_read / readAttributes work so the first attribute
   * loads don't stall on DRAM.
   */
  NDB_PREFETCH_READ(ptr);
  NDB_PREFETCH_READ(ptr + 16);
  req_struct->m_page_ptr = page_ptr;
  req_struct->m_tuple_ptr = (Tuple_header *)ptr;
}

/*
 * Simple-read variant of setup_fixed_tuple_ref. Takes a Local_key
 * directly rather than fishing it out of an Operationrec, so callers on
 * the simple-read fast paths (tuxReadPk, tuxReadAttrsOpt) can skip
 * allocating a scratch Operationrec on the stack (sizeof ~0x70 + ~8
 * wasted init stores for m_magic / bitfield / op_type sentinel).
 * ALWAYS_INLINE so the bl disappears from the hot path.
 *
 * Kept logically adjacent to setup_fixed_tuple_ref so any future change
 * to one is visible to the other.
 */
ALWAYS_INLINE void Dbtup::setup_fixed_tuple_ref_simple_read(
    KeyReqStruct *req_struct, const Local_key *tuple_loc,
    Tablerec *regTabPtr) {
  PagePtr page_ptr;
  Uint32 *ptr = get_ptr(&page_ptr, tuple_loc, regTabPtr);
  NDB_PREFETCH_READ(ptr);
  NDB_PREFETCH_READ(ptr + 16);
  req_struct->m_page_ptr = page_ptr;
  req_struct->m_tuple_ptr = (Tuple_header *)ptr;
}

/*
 * Simple-read variant of setup_fixed_part. The only thing
 * setup_fixed_part reads out of its regOperPtr argument is an
 * ndbassert on op_type; in prod there is no reference to it at all.
 * Dropping the argument (and the bl) lets tuxReadAttrsOpt reach
 * readAttributes with no intervening call.
 *
 * Kept logically adjacent to the out-of-line setup_fixed_part (which
 * lives in DbtupExecQuery.cpp) — if that function's body changes, the
 * grep will land here too.
 */
ALWAYS_INLINE void Dbtup::setup_fixed_part_simple_read(
    KeyReqStruct *req_struct, Tablerec *regTabPtr) {
  Uint32 *tab_descr = regTabPtr->tabDescriptor;
  NDB_PREFETCH_READ((char *)tab_descr);
  req_struct->check_offset[MM] = regTabPtr->get_check_offset(MM);
  req_struct->check_offset[DD] = regTabPtr->get_check_offset(DD);
  req_struct->attr_descr = tab_descr;
}

inline Dbtup::TransState Dbtup::get_trans_state(Operationrec *regOperPtr) {
  return (Dbtup::TransState)regOperPtr->trans_state;
}

inline void Dbtup::set_trans_state(Operationrec *regOperPtr,
                                   Dbtup::TransState trans_state) {
  regOperPtr->trans_state = (Uint32)trans_state;
}

inline Dbtup::TupleState Dbtup::get_tuple_state(Operationrec *regOperPtr) {
  return (Dbtup::TupleState)regOperPtr->tuple_state;
}

inline void Dbtup::set_tuple_state(Operationrec *regOperPtr,
                                   Dbtup::TupleState tuple_state) {
  regOperPtr->tuple_state = (Uint32)tuple_state;
}

inline Uint32 Dbtup::decr_tup_version(Uint32 tup_version) {
  return (tup_version - 1) & ZTUP_VERSION_MASK;
}

inline Uint32 *Dbtup::get_ptr(Var_part_ref ref) {
  Ptr<Page> tmp;
  return get_ptr(&tmp, ref);
}

inline Uint32 *Dbtup::get_ptr(Ptr<Page> *pagePtr, Var_part_ref ref) {
  PagePtr tmp;
  Local_key key;
  ref.copyout(&key);
  tmp.i = key.m_page_no;

  c_page_pool.getPtr(tmp);
  memcpy(pagePtr, &tmp, sizeof(tmp));
  return ((Var_page *)tmp.p)->get_ptr(key.m_page_idx);
}

inline Uint32 *Dbtup::get_ptr(PagePtr *pagePtr, const Local_key *key,
                              const Tablerec *regTabPtr) {
  PagePtr tmp;
  tmp.i = key->m_page_no;
  c_page_pool.getPtr(tmp);
  memcpy(pagePtr, &tmp, sizeof(tmp));

  return ((Fix_page *)tmp.p)
      ->get_ptr(key->m_page_idx, regTabPtr->m_offsets[MM].m_fix_header_size);
}

inline Uint32 *Dbtup::get_default_ptr(const Tablerec *regTabPtr,
                                      Uint32 &default_len) {
  Var_part_ref ref;
  ref.assign(&regTabPtr->m_default_value_location);
  Ptr<Page> page;

  Uint32 *default_data = get_ptr(&page, ref);
  default_len = get_len(&page, ref);

  return default_data;
}

inline
Uint32*
Dbtup::get_dd_info(PagePtr* pagePtr, 
		  const Local_key key,
                  const Tablerec* regTabPtr,
                  Uint32 &len)
{
  PagePtr tmp;
  tmp.i= key.m_page_no;
  tmp.p= (Page*)m_global_page_pool.getPtr(tmp.i);
  memcpy(pagePtr, &tmp, sizeof(tmp));

  if ((regTabPtr->m_bits & Tablerec::TR_UseVarSizedDiskData) != 0)
  {
    jamDebug();
    jamDataDebug(((Var_page*)tmp.p)->get_high_index());
    len = ((Var_page*)tmp.p)->get_entry_len(key.m_page_idx);
    return ((Var_page*)tmp.p)->get_ptr(key.m_page_idx);
  }
  else
  {
    len = regTabPtr->m_offsets[DD].m_fix_header_size;
    return ((Fix_page*)tmp.p)->get_ptr(key.m_page_idx, len);
  }
}

/*
  This function assumes that get_ptr() has been called first to
  initialise the pagePtr argument.
*/
inline Uint32 Dbtup::get_len(Ptr<Page> *pagePtr, Var_part_ref ref) {
  Uint32 page_idx = ref.m_page_idx;
  return ((Var_page *)pagePtr->p)->get_entry_len(page_idx);
}

NdbOut &operator<<(NdbOut &, const Dbtup::Tablerec &);

/**
 * This method can be called from other thread, so if jam is needed
 * it needs to carry along its own jam buffer.
 */
inline bool Dbtup::find_savepoint(OperationrecPtr &loopOpPtr,
                                  Uint32 savepointId,
                                  EmulatedJamBuffer *jamBuf) {
  while (true) {
    thrjamDebug(jamBuf);
    if (savepointId > loopOpPtr.p->savepointId) {
      thrjamDebug(jamBuf);
      return true;
    }
    loopOpPtr.i = loopOpPtr.p->prevActiveOp;
    if (loopOpPtr.i == RNIL) {
      thrjamDebug(jamBuf);
      break;
    }
    ndbrequire(c_operation_pool.getValidPtr(loopOpPtr));
  }
  return false;
}

inline void Dbtup::update_change_mask_info(const Tablerec *tablePtrP,
                                           ChangeMask *dst, const Uint32 *src) {
  assert(dst->m_cols == tablePtrP->m_no_of_attributes);
  Uint32 *ptr = dst->m_mask;
  Uint32 len = (tablePtrP->m_no_of_attributes + 31) >> 5;
  for (Uint32 i = 0; i < len; i++) {
    *ptr |= *src;
    ptr++;
    src++;
  }
}

inline void Dbtup::set_change_mask_info(const Tablerec *tablePtrP,
                                        ChangeMask *dst) {
  assert(dst->m_cols == tablePtrP->m_no_of_attributes);
  Uint32 len = (tablePtrP->m_no_of_attributes + 31) >> 5;
  BitmaskImpl::set(len, dst->m_mask);
}

inline void Dbtup::clear_change_mask_info(const Tablerec *tablePtrP,
                                          ChangeMask *dst) {
  assert(dst->m_cols == tablePtrP->m_no_of_attributes);
  Uint32 len = (tablePtrP->m_no_of_attributes + 31) >> 5;
  BitmaskImpl::clear(len, dst->m_mask);
}

inline void Dbtup::copy_change_mask_info(const Tablerec *tablePtrP,
                                         ChangeMask *dst,
                                         const ChangeMask *src) {
  Uint32 dst_cols = tablePtrP->m_no_of_attributes;
  assert(dst->m_cols == dst_cols);
  Uint32 src_cols = src->m_cols;

  if (dst_cols == src_cols) {
    memcpy(dst->m_mask, src->m_mask, 4 * ((dst_cols + 31) >> 5));
  } else {
    ndbassert(dst_cols > src_cols);  // drop column not supported
    memcpy(dst->m_mask, src->m_mask, 4 * ((src_cols + 31) >> 5));
    BitmaskImpl::setRange((dst_cols + 31) >> 5, dst->m_mask, src_cols,
                          (dst_cols - src_cols));
  }
}

inline
void
Dbtup::get_all_tup_ptrs(Uint64 indexFragPtrI,
                        Uint64 tableFragPtrI,
                        Uint32 **index_fragptr,
                        Uint32 **index_tabptr,
                        Uint32 **real_fragptr,
                        Uint32 **real_tabptr,
                        Uint32 &attrDataOffset,
                        Uint32 &tuxFixHeaderSize)
{
  FragrecordPtr indexFragPtr;
  indexFragPtr.i= indexFragPtrI;
  ndbrequire(c_fragment_pool.getPtr(indexFragPtr));
  TablerecPtr indexTablePtr;
  indexTablePtr.i = indexFragPtr.p->fragTableId;
  ptrCheckGuard(indexTablePtr, cnoOfTablerec, tablerec);
  *index_fragptr = (Uint32 *)indexFragPtr.p;
  *index_tabptr = (Uint32 *)indexTablePtr.p;

  Uint32 attrDes2 = indexTablePtr.p->tabDescriptor[1];
  attrDataOffset = AttributeOffset::getOffset(attrDes2);
  tuxFixHeaderSize = indexTablePtr.p->m_offsets[MM].m_fix_header_size;

  FragrecordPtr realFragPtr;
  TablerecPtr realTablePtr;
  realFragPtr.i = tableFragPtrI;
  ndbrequire(c_fragment_pool.getPtr(realFragPtr));
  realTablePtr.i= realFragPtr.p->fragTableId;
  ptrCheckGuard(realTablePtr, cnoOfTablerec, tablerec);
  *real_fragptr = (Uint32 *)realFragPtr.p;
  *real_tabptr = (Uint32 *)realTablePtr.p;
}

// Dbtup_client provides proxying similar to Page_cache_client

class Dbtup_client {
  friend class DbtupProxy;
  // jam buffer of caller block.
  EmulatedJamBuffer *const m_jamBuf;
  class DbtupProxy *m_dbtup_proxy;  // set if we go via proxy
  Dbtup *m_dbtup;
  DEBUG_OUT_DEFINES(DBTUP);

 public:
  Dbtup_client(SimulatedBlock *block, SimulatedBlock *dbtup);

  // LGMAN

  void disk_restart_undo(Signal *signal, Uint64 lsn, Uint32 type,
                         const Uint32 *ptr, Uint32 len);

  // TSMAN

  int disk_restart_alloc_extent(Uint32 tableId,
                                Uint32 fragId,
                                Uint32 create_table_version,
				const Local_key* key,
                                Uint32 extent_no,
                                Uint32 pages);

  void disk_restart_page_bits(Uint32 tableId, Uint32 fragId,
                              Uint32 create_table_version, const Local_key *key,
                              Uint32 bits);
};

/**
 * Can be called from MT-build of ordered indexes.
 */
inline void Dbtup::tuxGetNode(Uint32 attrDataOffset, Uint32 tuxFixHeaderSize,
                              Uint32 pageId, Uint32 pageOffset, Uint32 *&node) {
  PagePtr pagePtr;
  ndbrequire(c_page_pool.getPtr(pagePtr, pageId));
  node = ((Fix_page *)pagePtr.p)->get_ptr(pageOffset, tuxFixHeaderSize) +
         attrDataOffset;
  NDB_PREFETCH_READ((void *)node);
}

inline
Dbtup::Operationrec*
Dbtup::getOperationPtrP(Uint32 opPtrI)
{
  /* Cannot use jam here, called from other thread */
  OperationrecPtr opPtr;
  opPtr.i = opPtrI;
  ndbrequire(c_operation_pool.getValidPtr(opPtr));
  return (Dbtup::Operationrec *)opPtr.p;
}

inline void
Dbtup::prepare_tab_pointers(Uint64 frag_id)
{
  /**
   * A real-time break occurred in scanning, we setup the
   * fragment and table pointers in preparation for calls to
   * execTUPKEYREQ.
   */
  jamDebug();
  FragrecordPtr fragptr;
  TablerecPtr tabptr;

  fragptr.i = frag_id;
  ndbrequire(c_fragment_pool.getPtr(fragptr));
  const Uint32 RnoOfTablerec= cnoOfTablerec;
  Tablerec * Rtablerec = tablerec;
  tabptr.i = fragptr.p->fragTableId;
  ndbrequire(tabptr.i < RnoOfTablerec);
  prepare_fragptr = fragptr;
  ptrAss(tabptr, Rtablerec);
  prepare_tabptr = tabptr;
}

inline Uint32 Dbtup::get_lastSeen(Uint32 scanPtrI) {
  ScanOpPtr scanPtr;
  scanPtr.i = scanPtrI;
  ndbrequire(c_scanOpPool.getValidPtr(scanPtr));
  return scanPtr.p->m_last_seen;
}

#undef JAM_FILE_ID

#endif
