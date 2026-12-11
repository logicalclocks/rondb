/*
   Copyright (c) 2025, 2025, Hopsworks and/or its affiliates.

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
   Foundation, Inc., 51 Franklin St, Fifth Floor, Boston, MA 02110-1301  USA */

#ifndef NDB_DBLQH_JOIN_AGGREGATION_STATE_HPP
#define NDB_DBLQH_JOIN_AGGREGATION_STATE_HPP

#include <atomic>
#include <ndb_types.h>
#include <kernel_types.h>
#include <kernel/NodeBitmask.hpp>
#include <kernel/ndb_limits.h>
#include <portlib/NdbTick.h>

#define JAM_FILE_ID 570

class JoinAggInterpreter;

/* Phase 4 RONDB-1056: forward-declare the JIT engine's program
 * handle and entry-pointer typedef so LeafProgram can carry them
 * without pulling jit1.h transitively. JoinAggInterpreter.cpp +
 * DblqhProxy.cpp pull jit1.h for the real definitions. */
struct Jit1Prog;
struct JitState;
typedef void (*JitEntry)(JitState *);

/**
 * LeafProgram
 *
 * Per-leaf aggregation program descriptor for multi-leaf star schema
 * aggregation. Each leaf in a fan-out query tree has its own aggregation
 * program that writes to its own accumulator slots within the shared
 * group rows. Allocated via lc_ndbd_pool_malloc as a dynamic array.
 */
/**
 * LeafProgram
 *
 * Per-leaf aggregation program descriptor for multi-leaf star schema
 * aggregation. Each leaf in a fan-out query tree has its own aggregation
 * program that writes to its own accumulator slots within the shared
 * group rows.
 *
 * m_agg_program points into the shared m_all_programs_buf allocation
 * in JoinAggregationState — it is NOT individually freed.
 */
struct LeafProgram {
  Uint32* m_agg_program;        // Points into m_all_programs_buf (NOT owned)
  Uint32  m_agg_program_len;    // Program length in words
  Uint32  m_acc_offset;         // First accumulator index for this leaf
  Uint32  m_n_agg_results;      // Number of accumulators for this leaf
  Uint32  m_agg_prog_start_pos; // Instruction start offset within program
  /* The program's instruction-start bitmap from
   * AggInterpreterBase::checkProgram, in m_all_programs_buf after the
   * programs (NOT owned).  The per-row leaf switch installs it with the
   * program, for the check of where an embedded program's skip lands. */
  const Uint32* m_insn_starts;

  /* RONDB-1056: per-leaf JIT compile result.
   *
   * On JOIN_AGG_SETUP_REQ, DblqhProxy compiles EVERY leaf's bytecode
   * (Phase 6-3) through the node-global agg reuse cache (Phase 6-4:
   * dbtup_jit_compile_agg — identical programs across setups and
   * leaves share one compiled blob; a hit counts programs_reused, a
   * miss translates + compiles inside the cache callback and counts
   * programs_compiled).
   *
   * Both fields are nullptr when:
   *   - The bridge rejects (unsupported opcode, malformed bytecode,
   *     out-of-range register, etc.).
   *   - jit1_compile rejects via the admission walk.
   *   - The code-memory manager is out of memory (cap reached / mmap
   *     failure on a hardened kernel) — the leaf falls back to the
   *     interpreter.
   *
   * When set, the per-row leaf switch installs m_jit_entry (and the
   * leaf's accumulator count) before dispatch. Workers hold borrowed
   * pointers; the proxy owns the cache handle and releases it with
   * dbtup_jit_release_agg() at JOIN_AGG teardown (an unpinned entry
   * at refcount 0 is destroyed; a pinned one — the program carried
   * AGG_PROG_FLAG_REUSABLE — stays cached for the next execution). */
  void     *m_jit_cache_handle;
  JitEntry  m_jit_entry;
};

/**
 * JoinAggregationState
 *
 * Holds aggregation state shared across multiple LQHKEYREQ/SCAN_FRAGREQ
 * operations that belong to the same SPJ join aggregation request.
 *
 * For multi-leaf star schema queries, all leaves share a single hash map
 * with combined accumulator layout. Each leaf has its own aggregation
 * program stored in the m_leaf_programs array.
 *
 * Lifecycle:
 *   - Created by DblqhProxy on JOIN_AGG_SETUP_REQ (single-threaded)
 *   - Accessed by Dblqh workers during operations (any thread, via pool key)
 *   - Finalized by a Dblqh worker on JOIN_AGG_COMPLETE_REQ (via V_QUERY)
 *   - Released by DblqhProxy on JOIN_AGG_RELEASE_REQ (single-threaded)
 *
 * Thread safety:
 *   - Immutable fields set at creation, no locking needed for reads
 *   - Atomic counters for operation tracking
 *   - MUTEX_BASED strategy: per-group locking in JoinAggInterpreter
 *   - MUTEX_FREE strategy: per-thread interpreters, no locking during ops
 *
 * Managed by a static ArrayPool in SimulatedBlock. The nextPool field
 * is required by ArrayPool for free-list management.
 *
 * aggStateKey encoding (multi-leaf):
 *   Bits 31..24: leaf index (0..255)
 *   Bits 23..0:  base state key (pool index)
 */
/* RONDB-1120 P2: Dblqh CONTINUEB tags for the waiter-queue parking
 * (joinagg_setup_overlap_plan.md 2.2).  Shared here because
 * DblqhProxy sends the flush tag to Dblqh instances while Dblqh.hpp's
 * Z-define region is DBLQH_C-guarded.  Values continue Dblqh.hpp's
 * ZCONTINUE_* numbering (53 = ZCONTINUE_CTE_LIMIT_FINALIZE). */
#define ZCONTINUE_JOIN_AGG_PARK_SWEEP 54
#define ZCONTINUE_JOIN_AGG_FLUSH_PARKED 55
/* How long a placeholder waits for its SETUP before the sweeper fails
 * every request parked on it (the temporary 1274).  A sweep fails the
 * query, so this must outlast a SETUP that is only late (a loaded LDM or
 * proxy, a JIT compile of the leaf programs); a lost SETUP still fails
 * the query within a fraction of a second.  Was 10 ms. */
#define JOIN_AGG_PARK_SWEEP_DELAY_MS 200

struct JoinAggregationState {
  //------------------------------------------------------------------
  // ArrayPool free-list link
  //------------------------------------------------------------------
  Uint32 nextPool;

  //------------------------------------------------------------------
  // Concurrency Strategy
  //------------------------------------------------------------------
  enum ConcurrencyStrategy : Uint32 {
    MUTEX_BASED = 0,    // One shared JoinAggInterpreter with per-group mutex
    MUTEX_FREE = 1      // One JoinAggInterpreter per thread, no mutexes
  };

  //------------------------------------------------------------------
  // State Machine
  //------------------------------------------------------------------
  enum State : Uint32 {
    IDLE = 0,
    SETUP_COMPLETE = 1,      // Ready to receive operations
    FINALIZING = 3,          // All ops done, preparing results
    SENDING_RESULTS = 4,     // Sending results to API
    COMPLETED = 5,           // All results sent
    ERROR = 6,
                             // 7 retired (ABORTING was never stored); value
                             // kept unused so numeric state dumps stay stable
    WAITING_SEND_CONF = 8,   // Paused at batch limit, waiting for SEND_CONF
    NODE_FAIL_ABORT = 9,     // DBTC node failed, scans closed, awaiting release
    CTE_REDISTRIBUTING = 10, // Sending groups to hash-owner nodes
    CTE_READY = 11           // Distributed hash table ready for CTE lookups
  };

  //------------------------------------------------------------------
  // Identification (immutable after creation)
  //------------------------------------------------------------------
  Uint32 m_transid[2];           // Transaction ID
  Uint32 m_senderData;           // SPJ request identifier (CONF routing)
  Uint32 m_queryTag;             // Identity tag (JoinAggSetupReq::queryTag)
                                 // — key for joinAggIdentity{Insert,
                                 // Lookup,Remove}, NOT m_senderData
  Uint32 m_requestId;            // Unique request ID for this aggregation
  BlockReference m_senderRef;    // DBTC block reference
  BlockReference m_apiRef;       // API block reference for results

  //------------------------------------------------------------------
  // Aggregation Programs (immutable after creation)
  //
  // Multi-leaf: m_leaf_programs is a dynamically allocated array of
  // LeafProgram structs, one per aggregate leaf. Each leaf has its own
  // program and accumulator offset. All leaves share the same GROUP BY.
  //
  // Single-leaf: m_num_leaves == 1, m_leaf_programs[0] holds the program.
  //
  // Allocated via lc_ndbd_pool_malloc, freed at release time.
  //------------------------------------------------------------------
  Uint32       m_num_leaves;        // Number of aggregate leaves (1 for single)
  LeafProgram* m_leaf_programs;     // Array of per-leaf descriptors [m_num_leaves]
  Uint32       m_total_agg_results; // Sum of all leaf m_n_agg_results
  Uint32*      m_all_programs_buf;  // Single allocation holding all leaf programs
                                    // LeafProgram::m_agg_program points into this
  Uint32*      m_column_meta_buf;   // Optional setup-time column metadata cache
  Uint32       m_column_meta_len;   // Length of m_column_meta_buf in words

  //------------------------------------------------------------------
  // Concurrency Strategy (immutable after creation)
  //------------------------------------------------------------------
  ConcurrencyStrategy m_strategy;
  Uint32 m_num_threads;          // Number of query threads on this node

  //------------------------------------------------------------------
  // Aggregation State
  //
  // MUTEX_BASED: single shared interpreter with per-group locking
  // MUTEX_FREE:  per-thread interpreters, no mutexes during operations
  //------------------------------------------------------------------
  JoinAggInterpreter* m_agg_interpreter;       // MUTEX_BASED: shared interpreter
  JoinAggInterpreter** m_per_thread_interpreters;
                                           // MUTEX_FREE: one per thread
                                           // Allocated via ndbd_malloc:
                                           //   m_num_threads * sizeof(ptr)

  //------------------------------------------------------------------
  // Operation Tracking (atomic — updated by any LDM thread)
  //------------------------------------------------------------------
  std::atomic<Uint32> m_outstanding_ops;   // Operations still in progress
  std::atomic<Uint32> m_failed_ops;        // Operations that failed
  Uint32 m_total_ops_expected;             // Total operations (0 = unknown)

  //------------------------------------------------------------------
  // Memory Budget (immutable after creation)
  // Budget in 32KB pages, determined at setup from global availability.
  //------------------------------------------------------------------
  Uint32 m_memory_budget_pages;

  //------------------------------------------------------------------
  // Result Tracking
  //------------------------------------------------------------------
  Uint32 m_agg_curr_batch_size_rows;       // Aggregated result rows (groups)
  Uint32 m_agg_curr_batch_size_bytes;      // Aggregated result bytes
  /* Rows already sent to the API.  Atomic: with MUTEX_FREE every LDM
   * thread evicts from its own interpreter (no common lock) and counts
   * the evicted group here; a lost increment makes the SCAN_TABCONF
   * report too few rows and the API drop the last TRANSID_AIs. */
  std::atomic<Uint32> m_rows_sent;
  Uint32 m_max_batch_rows;                 // Max rows per send batch (from COMPLETE_REQ)

  //------------------------------------------------------------------
  // Result Routing (immutable after creation)
  //------------------------------------------------------------------
  Uint32 m_resultRef;            // API reference for results
  Uint32 m_resultData;           // API data reference
  Uint32 m_routeRef;             // Route reference (TC block)

  //------------------------------------------------------------------
  // Receiver IDs for hash-partitioned aggregation results
  // Each group row is routed to receiverIds[hash(key) % numReceiverIds]
  //------------------------------------------------------------------
  Uint32 *m_receiverIds;         // Receiver IDs array (ndbd_malloc'd)
  Uint32 m_numReceiverIds;       // Count of receiver IDs

  Uint32 selectReceiverData(Uint64 hash) const {
    if (m_numReceiverIds <= 1) return m_receiverIds[0];
    return m_receiverIds[static_cast<Uint32>(hash) % m_numReceiverIds];
  }

  //------------------------------------------------------------------
  // Outer join scan aggregation flag.
  // Match tracking is now done per-ScanRecord in DBLQH (local bitmask
  // attached to SCAN_FRAGCONF on close). No shared state needed.
  //------------------------------------------------------------------
  bool m_outer_join_agg_scan;

  //------------------------------------------------------------------
  // CTE Materialization Mode
  // When m_cte_mode is true, COMPLETE skips the send-and-erase phase.
  // Instead, the hash table stays alive for point lookups via
  // CTE_LOOKUP_REQ, and group rows are redistributed across nodes
  // so each group lives on exactly one node (its hash-partition owner).
  //------------------------------------------------------------------
  bool m_cte_mode;                          // True if this is a CTE materialization
  bool m_cte_single_row;                    // Single-row CTE (cte_single_row_kernel_plan.md):
                                            // at most one row stored as a key-only
                                            // group record (zero aggregate slots);
                                            // redistribute ships it to the constant
                                            // DBTC-node owner instead of hashing;
                                            // CTE_LOOKUP compares a subset of the
                                            // projected columns and MISSES on an
                                            // empty state (no scalar always-emit)
  Uint32 m_cte_index;                       // CTE index from SETUP_REQ (RNIL for main agg)
  NdbNodeBitmask m_cte_nodes_finalized;     // Bitmask of nodes that sent FINAL_REP
                                            // (prevents duplicate FINAL from same node)
  bool m_cte_limit;                         // ORDER BY / LIMIT CTE
                                            // (cte_orderby_limit_plan.md):
                                            // constant-owner redistribute +
                                            // owner-side top-N truncation.
  bool m_cte_single_group;                  // Single-group CTE
                                            // (cte_single_group_plan.md):
                                            // every GROUP BY column
                                            // equality-bound to a constant, so
                                            // at most ONE group (with real
                                            // aggregate slots); constant-owner
                                            // redistribute; >1 group at any
                                            // merge point is a classification
                                            // violation and aborts the CTE.

  // CTE node distribution (set at SETUP, immutable after): DBTC's SETUP
  // target set (JoinAggSetupReq::setupNodes) in ascending node order,
  // the list DBSPJ also routes over; owner = hash % m_cte_num_nodes.
  Uint32 m_cte_node_list[MAX_DATA_NODE_ID];
  Uint32 m_cte_num_nodes;
  Uint32 m_cte_remote_aggKeys[ABS_MAX_NDB_NODES]; // Per-node aggStateKeys (indexed by nodeId)

  // Phase L (E.1): owning LDM instance on this node for every signal
  // that mutates this aggregation's COMPLETE / (CTE-only) REDISTRIBUTE
  // / FINAL_REP state.  Applies to both main-SELECT and CTE
  // aggregation: a stable owner per aggStateKey gives DBTC and remote
  // DBLQHs a single routing target and removes any need for cross-LDM
  // synchronisation on the aggregation state.  Computed at SETUP as
  // (aggStateKey % lqhWorkersOnNode) + 1 and echoed in SETUP_CONF.
  // Eliminates the multi-LDM race that motivates Phase L.  See
  // cte_filter_phase_l.md.
  Uint32 m_owner_instance;
  // Per-node owner instance for remote nodes — populated from
  // SETUP_CONFs collected by the originating DBSPJ-driver node and
  // distributed back via the COMPLETE_REQ aggKey-pairs section.  Zero
  // means "unknown / not applicable".  CTE-only — main aggregation
  // never sends to remote DBLQHs.
  Uint32 m_cte_remote_ownerInstances[ABS_MAX_NDB_NODES];

  // Owner-LDM counters: sent per destination, applied/expected per source.
  // Expected counts arrive in FINAL_REP; queued rows count only after merge.
  Uint64 m_cte_redist_sent[ABS_MAX_NDB_NODES];
  Uint64 m_cte_redist_applied[ABS_MAX_NDB_NODES];
  Uint64 m_cte_redist_expected[ABS_MAX_NDB_NODES];
  bool m_cte_redistribution_done;           // This node finished sending
  bool m_cte_scalar_shipped;                // Scalar (no GROUP BY) CTE: this
                                            // node shipped its local
                                            // accumulators to the DBTC-node
                                            // owner (I.17e).  Once shipped,
                                            // the local copy is a stale
                                            // partial and must not be fed or
                                            // emitted (single-feeder rule)
  bool m_cte_waiting_conf;                  // Paused waiting for REDISTRIBUTE_CONF
  Uint32 m_cte_redist_batch_bytes;          // Bytes sent in current batch (flow control)
  Uint32 m_cte_redist_bucket;               // Resume bucket of the send walk: every
                                            // group before it is local (remote ones
                                            // were sent and erased)
  Uint32 m_cte_node_fail_count;             // Snapshot of s_node_fail_count at SETUP

  // Global node failure counter — incremented by execNODE_FAILREP.
  // Each CTE state snapshots this at SETUP and checks it hasn't changed
  // before and during redistribution. If changed, the query is aborted.
  static std::atomic<Uint32> s_node_fail_count;

  //------------------------------------------------------------------
  // Page-based allocator for redistribution queue entries.
  // Allocates 32KB pages and bump-allocates entries within them,
  // avoiding per-entry malloc overhead. Pages are freed in bulk
  // when the queue is drained or the state is released.
  //------------------------------------------------------------------
  static constexpr Uint32 REDIST_PAGE_SIZE = 32768;
#if defined(VM_TRACE) || defined(ERROR_INSERT)
  // Node-wide count, including pages detached from released states.
  // Workers allocate/free pages; the proxy also frees them on teardown.
  static std::atomic<Uint32> s_redist_pages;
#endif
  struct RedistPage {
    RedistPage *next;    // Linked list of allocated pages
  };
  RedistPage *m_redist_page_head;   // First allocated page
  char *m_redist_page_ptr;          // Current allocation pointer within page
  Uint32 m_redist_page_remaining;   // Bytes remaining in current page
  /**
   * RONDB-1124: the requests the redistribution of this state is filling,
   * one for each other node of the CTE, kept here between two signals of
   * the redistribution (Dblqh::continueJoinAggRedistribute takes real-time
   * breaks, and a request is sent when it is full, not at each break).
   * One allocation of QueryMemory: this header, a RedistBatchSave for each
   * other node, then the words of each node's request.  nullptr when the
   * state is not redistributing.  Freed by the owner LDM when the
   * redistribution ends or is aborted, and by the proxy at teardown.
   */
  struct RedistBatchSave {
    Uint32 m_used;     // Words filled
    Uint32 m_groups;   // Groups filled
  };
  RedistPage *m_redist_batch_page;
#if defined(VM_TRACE) || defined(ERROR_INSERT)
  bool m_redist_test_hold;           // One identity-checked drain timer
  Uint32 m_redist_test_cookie;       // 5134 completion event cookie
#endif

  // Queue for REDISTRIBUTE_REQ groups arriving before local finalization.
  // Stored as a singly-linked list of variable-size entries allocated from
  // the page allocator above. Processed after local merge/finalize completes.
  struct RedistQueueEntry {
    RedistQueueEntry *next;
    Uint32 keyLen;        // Key length in bytes
    Uint32 valueLen;      // Accumulator data length in bytes
    Uint32 senderNodeId;  // Credit this source only after merging the entry
    // Variable: key_data followed by value_data, each padded to whole words.
    alignas(8) Uint32 data[1];
  };
  RedistQueueEntry *m_redist_queue_head;
  RedistQueueEntry *m_redist_queue_tail;
  Uint32 m_redist_queue_count;

  // Sender info saved from COMPLETE_REQ for sending COMPLETE_CONF after redistribution
  bool m_cte_complete_reply_sent;
  /* RONDB-1124: the COMPLETE_REQ asked for the result of this scalar CTE
   * in the COMPLETE_CONF (JoinAggCompleteReq::EXPORT_SCALAR_FLAG). */
  bool m_cte_export_scalar;
  Uint32 m_cte_complete_senderRef;
  Uint32 m_cte_complete_senderData;
  Uint32 m_cte_complete_requestId;
  Uint32 m_cte_complete_transid[2];
  Uint32 m_cte_complete_hb_scanFragPtrI;
  NDB_TICKS m_cte_complete_last_hb_time;

  //------------------------------------------------------------------
  // CTE Scan State (for CTE_SCAN_REQ iteration)
  // Tracks scan position so DBLQH can resume between batches.
  // DBSPJ guarantees only one CTE_SCAN_REQ per DBLQH per query (via
  // the rootFragId < numDataNodes skip in cte_scan_start), so no
  // sender-claim guard is needed here.
  //------------------------------------------------------------------
  Uint32 m_cteScan_transId[2];        // Transaction ID for TRANSID_AI
  Uint32 m_cteScan_groupsSent;        // Groups sent so far (for CORR_FACTOR ID)
  Uint32 m_cteScan_iterBucket;        // Saved iterator: bucket index
  char  *m_cteScan_iterRaw;           // Saved iterator: raw entry pointer

  //------------------------------------------------------------------
  // State Machine (atomic — checked by any thread, set single-threaded)
  //------------------------------------------------------------------
  std::atomic<State> m_state;
  Uint32 m_error_code;           // Error code if m_state == ERROR

  // DblqhProxy only: one teardown chain per allocated pool record.
  bool m_release_started;

  // Pending callbacks must not resume work after an abort or failure.
  bool isAborting() const {
    const State state = m_state.load();
    return state == ERROR || state == NODE_FAIL_ABORT;
  }

  //------------------------------------------------------------------
  // Key-based access — pool index assigned at seize time
  //------------------------------------------------------------------
  Uint32 m_key;

  //------------------------------------------------------------------
  // Timeout Management
  //------------------------------------------------------------------
  Uint32 m_creation_time;
  Uint32 m_last_activity_time;

  JoinAggregationState() :
    nextPool(RNIL),
    m_senderData(RNIL),
    m_queryTag(RNIL),
    m_requestId(0),
    m_senderRef(0),
    m_apiRef(0),
    m_num_leaves(0),
    m_leaf_programs(nullptr),
    m_total_agg_results(0),
    m_all_programs_buf(nullptr),
    m_column_meta_buf(nullptr),
    m_column_meta_len(0),
    m_strategy(MUTEX_BASED),
    m_num_threads(0),
    m_agg_interpreter(nullptr),
    m_per_thread_interpreters(nullptr),
    m_outstanding_ops(0),
    m_failed_ops(0),
    m_total_ops_expected(0),
    m_memory_budget_pages(0),
    m_agg_curr_batch_size_rows(0),
    m_agg_curr_batch_size_bytes(0),
    m_rows_sent(0),
    m_max_batch_rows(0),
    m_resultRef(0),
    m_resultData(0),
    m_routeRef(0),
    m_receiverIds(nullptr),
    m_numReceiverIds(0),
    m_outer_join_agg_scan(false),
    m_cte_mode(false),
    m_cte_num_nodes(0),
    m_owner_instance(0),
    m_cte_redistribution_done(false),
    m_cte_scalar_shipped(false),
    m_cte_waiting_conf(false),
    m_cte_redist_batch_bytes(0),
    m_cte_redist_bucket(0),
    m_cte_node_fail_count(0),
    m_redist_page_head(nullptr),
    m_redist_page_ptr(nullptr),
    m_redist_page_remaining(0),
    m_redist_batch_page(nullptr),
#if defined(VM_TRACE) || defined(ERROR_INSERT)
    m_redist_test_hold(false),
    m_redist_test_cookie(0),
#endif
    m_redist_queue_head(nullptr),
    m_redist_queue_tail(nullptr),
    m_redist_queue_count(0),
    m_cte_complete_reply_sent(false),
    m_cte_export_scalar(false),
    m_cte_complete_senderRef(0),
    m_cte_complete_senderData(0),
    m_cte_complete_requestId(0),
    m_cte_complete_hb_scanFragPtrI(RNIL),
    m_cte_complete_last_hb_time(),
    m_cteScan_groupsSent(0),
    m_cteScan_iterBucket(0),
    m_cteScan_iterRaw(nullptr),
    m_state(IDLE),
    m_error_code(0),
    m_release_started(false),
    m_key(RNIL),
    m_creation_time(0),
    m_last_activity_time(0)
  {
    m_transid[0] = 0;
    m_transid[1] = 0;
    m_cte_complete_transid[0] = 0;
    m_cte_complete_transid[1] = 0;
  }

  ~JoinAggregationState() {
  }

  //------------------------------------------------------------------
  // aggStateKey encoding: upper 8 bits = leaf index, lower 24 bits = base key.
  // A join can have at most 64 tables, so 256 leaf indexes is sufficient.
  //------------------------------------------------------------------
  static Uint32 encodeAggStateKey(Uint32 baseKey, Uint32 leafIndex) {
    return (leafIndex << 24) | (baseKey & 0x00FFFFFF);
  }
  /* RONDB-1120 P1: the consumer identity word — ONE variableData word
   * carrying everything the identity lookup needs beyond the transid
   * (which the signals already have):
   *   [0:15]  queryTag  (DBTC scan record index; the TC scan pool is
   *                      config-capped far below 64k)
   *   [16:22] cteId     (0x7F = main aggregation / RNIL)
   *   [23:30] leafIdx   (8 bits, same width as encodeAggStateKey's)
   *   [31]    spare
   */
  static constexpr Uint32 IDENT_CTE_MAIN = 0x7F;
  static Uint32 packIdentWord(Uint32 queryTag, Uint32 cteId,
                              Uint32 leafIdx) {
    const Uint32 cte7 = (cteId == RNIL) ? IDENT_CTE_MAIN : cteId;
    return (queryTag & 0xFFFF) | (cte7 << 16) | ((leafIdx & 0xFF) << 23);
  }
  static Uint32 identWordQueryTag(Uint32 w) { return w & 0xFFFF; }
  static Uint32 identWordCteId(Uint32 w) {
    const Uint32 c = (w >> 16) & 0x7F;
    return (c == IDENT_CTE_MAIN) ? RNIL : c;
  }
  static Uint32 identWordLeafIdx(Uint32 w) { return (w >> 23) & 0xFF; }
  static Uint32 decodeBaseKey(Uint32 aggStateKey) {
    return aggStateKey & 0x00FFFFFF;
  }
  static Uint32 decodeLeafIndex(Uint32 aggStateKey) {
    return aggStateKey >> 24;
  }
};

#undef JAM_FILE_ID

#endif
