/*
   Copyright (c) 2026, 2026, Hopsworks and/or its affiliates.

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

#ifndef JOIN_AGG_HPP
#define JOIN_AGG_HPP

#include "SignalData.hpp"
#include <NodeBitmask.hpp>

#define JAM_FILE_ID 571

struct JoinAggSetupReq {
  /* Length before setupNodes was added (RONDB-1120).  A request of this
   * length carries no node set and the receiver falls back to its own
   * view of the connected data nodes; only block unit tests that drive
   * DBLQH directly, with no DBTC to decide the set, still send it. */
  static constexpr Uint32 SignalLength_v1 = 13;
  static constexpr Uint32 SignalLength = 13 + NdbNodeBitmask::Size;
  static constexpr Uint32 AggProgramSectionNum = 0;
  static constexpr Uint32 ReceiverIdsSectionNum = 1;
  static constexpr Uint32 ColumnMetaSectionNum = 2;
  static constexpr Uint32 STRATEGY_MUTEX_BASED = 0;
  static constexpr Uint32 STRATEGY_MUTEX_FREE = 1;
  static constexpr Uint32 CTE_MODE_FLAG = 0x80000000;  // OR into concurrencyStrategy
  // Single-row CTE materialization (cte_single_row_kernel_plan.md):
  // the state stores at most one row as a key-only group record
  // (zero-aggregate projection program), redistribute ships it to the
  // constant DBTC-node owner instead of hashing, and CTE_LOOKUP probes
  // compare a subset of the projected columns.  Only valid together
  // with CTE_MODE_FLAG.  ORed into concurrencyStrategy like
  // CTE_MODE_FLAG; decoders must mask it out of the strategy compare.
  static constexpr Uint32 CTE_SINGLE_ROW_FLAG = 0x40000000;
  /* cte_orderby_limit_plan.md: constant-owner redistribution + owner-side
   * top-N truncation (spec rides the aggregation program trailer). */
  static constexpr Uint32 CTE_LIMIT_FLAG = 0x20000000;
  /* cte_single_group_plan.md: every GROUP BY column is equality-bound to
   * a constant in the body WHERE, so at most ONE group exists (with real
   * aggregate slots, unlike CTE_SINGLE_ROW).  Constant-owner
   * redistribution; more than one group at any merge point is a
   * classification violation and aborts the CTE. */
  static constexpr Uint32 CTE_SINGLE_GROUP_FLAG = 0x10000000;

  Uint32 senderRef;
  Uint32 senderData;
  Uint32 requestId;
  Uint32 transid[2];
  Uint32 tableId;
  Uint32 expectedOpCount;
  Uint32 concurrencyStrategy;
  Uint32 resultRef;
  Uint32 resultData;
  Uint32 routeRef;
  Uint32 cteIndex;  // CTE index (0..MAX_CTES-1) or RNIL for main aggregation.
                     // Echoed back in SETUP_CONF/REF so DBTC can route the response.
  Uint32 queryTag;  // RONDB-1120 P2c hardening: the identity queryTag —
                     // a per-DBTC-instance sequence (16-bit wrapping),
                     // NOT the recyclable scanPtr.i.  With fire-and-forget
                     // RELEASE, back-to-back scans in one transaction
                     // reuse scanPtr.i while the previous query's identity
                     // entry may still await its RELEASE processing; a
                     // sequence tag makes (transid, queryTag) collisions
                     // impossible within any realistic window.  senderData
                     // stays scanPtr.i for CONF/REF routing.  Direct-DBLQH
                     // block tests mirror their senderData here.
  /* RONDB-1120: the data nodes DBTC set this query up on, one SETUP_REQ
   * each - its snapshot of connected data nodes.  In CTE mode
   * every node builds its owner list from this set in ascending node
   * order, so CTE group ownership (owner = hash % count) is decided
   * once, by DBTC, instead of by each node's view of which peers were
   * connected when its SETUP arrived.  DBSPJ takes the same set per CTE
   * from the aggKeys section DBTC attaches to the root SCAN_FRAGREQ. */
  Uint32 setupNodes[NdbNodeBitmask::Size];
  // Long section 0: Aggregation program
  // Long section 1: Receiver IDs for hash-partitioned aggregation results
};

struct JoinAggSetupConf {
  static constexpr Uint32 SignalLength = 6;
  Uint32 senderRef;
  Uint32 senderData;
  Uint32 requestId;
  Uint32 aggStateKey;     // Pool index for O(1) lookup
  Uint32 cteIndex;        // Echoed from SETUP_REQ
  Uint32 ownerInstance;   // Phase L (E.1): single LDM thread on this node
                          // that owns every signal mutating this
                          // aggregation's COMPLETE state — and, for CTE
                          // mode, REDISTRIBUTE / FINAL_REP too.  Applies
                          // to both main-SELECT and CTE aggregation:
                          // DBTC must address every JOIN_AGG_COMPLETE_REQ
                          // to numberToRef(DBLQH, ownerInstance, ownNode)
                          // so concurrent multi-LDM access is impossible
                          // by construction.  See cte_filter_phase_l.md.
};

struct JoinAggSetupRef {
  static constexpr Uint32 SignalLength = 6;
  Uint32 senderRef;
  Uint32 senderData;
  Uint32 requestId;
  Uint32 errorCode;
  Uint32 errorLine;
  Uint32 cteIndex;        // Echoed from SETUP_REQ
};

struct JoinAggCompleteReq {
  static constexpr Uint32 SignalLength = 9;
  Uint32 senderRef;
  Uint32 senderData;
  Uint32 requestId;
  Uint32 transid[2];
  Uint32 aggStateKey;     // RNIL = identity-addressed (RONDB-1120 P4):
                          // that node's SETUP_CONF had not arrived at
                          // send time; DBLQH resolves identWord +
                          // transid node-locally (parking until the
                          // local SETUP processes) and self-routes to
                          // the owner LDM.
  Uint32 maxBatchRows;
  Uint32 heartbeatScanFragPtrI;
  Uint32 identWord;       // packIdentWord(queryTag, cteId, 0) — always
                          // set by 26.x DBTC; consumed when
                          // aggStateKey == RNIL.
  /* RONDB-1124: an optional word of flags, present when the signal is
   * SignalLengthWithFlags long.  DBTC sends it only to the DBLQH of its
   * own node, which is the same version. */
  Uint32 flags;
  static constexpr Uint32 SignalLengthWithFlags = 10;
  /* The CTE has no GROUP BY and a CTE scan's filter takes its result as
   * linked columns: the owner returns the result in its
   * JOIN_AGG_COMPLETE_CONF (ScalarValuesSectionNum). */
  static constexpr Uint32 EXPORT_SCALAR_FLAG = 0x1;

  // Optional section: per-node aggStateKeys for CTE lookup forwarding.
  // Format: [nodeId1, aggKey1, ownerInstance1, ...] triples.
  // Sent only for CTE COMPLETE (cte_mode), not for main agg COMPLETE.
  enum { AggKeysSectionNum = 0 };
};

struct JoinAggCompleteConf {
  static constexpr Uint32 SignalLength = 5;
#ifdef ERROR_INSERT
  // 5152/5153 -> 8132: local redistribution done, FINAL_REP withheld.
  static constexpr Uint32 TestCteBarrier = 0x43544557;
#endif
  Uint32 senderRef;
  Uint32 senderData;
  Uint32 requestId;
  Uint32 numResultRows;   // every group the state sent
  Uint32 resultBytes;     // bytes of the last batch

  /* RONDB-1124: an optional section, sent only by the DBLQH of the DBTC
   * node for a CTE whose JOIN_AGG_COMPLETE_REQ had EXPORT_SCALAR_FLAG: the
   * visible aggregates of the scalar CTE as linked entries (CteLinkedAttr:
   * two marker words, an AttributeHeader with the output's position as
   * its id, the value; a NULL has no value), ready to stand in the
   * subroutine region of a CTE_SCAN_REQ's AttrInfo. */
  enum { ScalarValuesSectionNum = 0 };
};

struct JoinAggCompleteRef {
  static constexpr Uint32 SignalLength = 5;
  Uint32 senderRef;
  Uint32 senderData;
  Uint32 requestId;
  Uint32 errorCode;
  Uint32 errorLine;
};

/* Stop a pending CTE COMPLETE after a peer failed. Sent by the same
 * coordinator to the same owner LDM after COMPLETE_REQ. A pending
 * completion replies with COMPLETE_REF; an already completed or failed
 * state has sent its reply and must not send another one.
 * No sections. Correlation fields identify the original COMPLETE_REQ. */
struct JoinAggCancelReq {
  static constexpr Uint32 SignalLength = 8;
  Uint32 senderRef;
  Uint32 senderData;
  Uint32 requestId;
  Uint32 transid[2];
  Uint32 aggStateKey;
  Uint32 errorCode;
  Uint32 identWord;  // Resolve an unknown key and validate a known key.
};

struct JoinAggReleaseReq {
  static constexpr Uint32 SignalLength = 7;
  Uint32 senderRef;
  Uint32 senderData;
  Uint32 requestId;  // Original JOIN_AGG_SETUP_REQ requestId
  Uint32 transid[2]; // Zero for stale-SETUP reclaim; requestId still checked
  Uint32 aggStateKey;
  Uint32 noReply;  // If set, DBLQH will not send RELEASE_CONF
};

struct JoinAggReleaseConf {
  static constexpr Uint32 SignalLength = 3;
  Uint32 senderRef;
  Uint32 senderData;
  Uint32 requestId;
};

// DBLQH → DBSPJ: "I've sent a batch of group rows, pausing."
struct JoinAggSendReq {
  static constexpr Uint32 SignalLength = 6;
  Uint32 senderRef;       // DBLQH worker block ref (DBSPJ needs this to reply)
  Uint32 senderData;
  Uint32 requestId;
  Uint32 aggStateKey;
  Uint32 numRowsSent;     // cumulative rows sent so far
  Uint32 resultBytes;     // bytes of the batch this SEND_REQ ends
};

// DBSPJ → DBLQH: "API is ready, continue sending group rows."
struct JoinAggSendConf {
  static constexpr Uint32 SignalLength = 5;
  Uint32 senderRef;
  Uint32 senderData;
  Uint32 requestId;
  Uint32 aggStateKey;
  Uint32 maxBatchRows;    // next batch limit
};

// DBDIH → DblqhProxy: "All blocks completed node failure handling for this
// node. Release all join aggregation states in NODE_FAIL_ABORT state owned
// by the failed node."
struct JoinAggNodeFailRep {
  static constexpr Uint32 SignalLength = 1;
  Uint32 failedNodeId;
};

// DBSPJ → DblqhProxy: inject a null-extended row for outer join aggregation
// when DBSPJ skips LQHKEYREQ because the key is NULL.
//
// RONDB-1124: two forms, told apart by the signal length.
// - SignalLength (8): section 0 is one row.
// - BatchSignalLength (9): section 0 holds rowCount entries, each
//   [length in words][that many words of one row].  DBSPJ sends this
//   form for the unmatched parent rows of an aggregate scan leaf
//   (Dbspj::handleAggLeafScanComplete), at most MaxBatchRows rows; it
//   closes a batch at the row that takes it to MaxBatchWords words or
//   more.  rowCount 0 is the one-row form.
// One CONF or REF answers the signal in either form.  DBSPJ sends it to
// LQH instances of its own node only, so the two blocks always run the
// same version.
struct JoinAggNullRowReq {
  static constexpr Uint32 SignalLength = 8;
  static constexpr Uint32 BatchSignalLength = 9;
  static constexpr Uint32 MaxBatchRows = 32;
  static constexpr Uint32 MaxBatchWords = 4096;
  Uint32 senderRef;
  Uint32 aggStateKey;
  Uint32 transId[2];
  Uint32 requestPtrI;   // DBSPJ request pointer (for routing CONF back)
  Uint32 treeNodePtrI;  // DBSPJ tree node pointer
  Uint32 identWord;     // RONDB-1120 P2c: packIdentWord(queryTag, RNIL, 0)
                        // or RNIL.  Under the un-gated SETUP round the
                        // wire aggStateKey can be RNIL (non-CTE queries
                        // never learn keys in DBSPJ) — DBLQH resolves
                        // the local main-agg state by identity
                        // (transId + identWord) and parks until the
                        // local SETUP processes.
  Uint32 coordinatorRef; // DBTC reference, retained across parked replay
  Uint32 rowCount;      // BatchSignalLength only: rows in section 0
  // Long section 0: linked_attr_data (parent column values with table
  // metadata), one row or rowCount [length][row] entries
};

// DblqhProxy → DBSPJ: null-extended row has been processed
struct JoinAggNullRowConf {
  static constexpr Uint32 SignalLength = 4;
  Uint32 senderRef;
  Uint32 aggStateKey;
  Uint32 requestPtrI;
  Uint32 treeNodePtrI;
};

// DblqhProxy → DBSPJ: null-extended row processing failed
struct JoinAggNullRowRef {
  static constexpr Uint32 SignalLength = 6;
  Uint32 senderRef;
  Uint32 aggStateKey;
  Uint32 requestPtrI;
  Uint32 treeNodePtrI;
  Uint32 errorCode;
  Uint32 errorLine;
};

/**
 * JOIN_AGG_REDISTRIBUTE_REQ — send a group row to its hash-owner node
 * during CTE materialization with flow control.
 * The receiving node merges the incoming accumulators with its local state
 * (or inserts a new group if the key doesn't exist locally).
 * If RI_NEED_CONF is set, receiver sends REDISTRIBUTE_CONF when processed.
 *
 * Long section 0: key_data (GROUP BY key, AttributeHeader-encoded)
 * Long section 1: accumulator_data (AggResItem array)
 *
 * With RI_BATCH the request carries several groups for the same
 * destination in one section: keyLen holds the number of groups and
 * valueLen the section length in words.  Each group is two header words
 * (key bytes, value bytes) followed by the key and the value, each padded
 * to whole words; an empty value takes no words.  The RI_NEED_CONF CONF
 * covers the whole request.
 */
struct JoinAggRedistributeReq {
  static constexpr Uint32 SignalLength = 9;
  static constexpr Uint32 BatchRecordHeaderWords = 2;
  Uint32 aggStateKey;     // Destination JoinAggregationState on receiving node
                          // — RNIL = identity-addressed (RONDB-1120 P4:
                          // the destination's key was unknown when DBTC
                          // built the COMPLETE keys section); receiver
                          // resolves identWord + transid locally and
                          // self-routes to its owner LDM.
  Uint32 senderAggStateKey; // Sender's own state, echoed in CONF/REF so the
                            // sender resumes the correct state (D25 fix).
  Uint32 keyLen;          // Group key length in bytes (RI_BATCH: groups)
  Uint32 valueLen;        // Accumulator data length in bytes (RI_BATCH:
                          // words in BatchSectionNum)
  Uint32 requestInfo;     // Flags (RI_NEED_CONF, RI_BATCH)
  Uint32 identWord;       // packIdentWord(queryTag, cteId, 0)
  Uint32 transid[2];      // For the identity resolution above (the
                          // redistribute signals carried no transid
                          // before P4)
  Uint32 senderRef;       // Reply-to for CONF/REF.  RONDB-1120 P4: an
                          // identity-addressed REQ may be
                          // owner-FORWARDED on the target node, which
                          // makes the signal-header sender the
                          // forwarding instance — replies must go to
                          // this explicit ref instead.

  enum { KeySectionNum = 0, ValueSectionNum = 1, BatchSectionNum = 0 };
  enum RequestInfoBits { RI_NEED_CONF = 0x1, RI_BATCH = 0x2 };
};

/**
 * JOIN_AGG_REDISTRIBUTE_CONF — receiver acknowledges a batch of
 * redistributed groups. Sent when RI_NEED_CONF was set in the last
 * REDISTRIBUTE_REQ of the batch, providing flow control.
 */
struct JoinAggRedistributeConf {
  static constexpr Uint32 SignalLength = 6;
  Uint32 aggStateKey;
  Uint32 senderNodeId;    // Node that processed the group(s)
  Uint32 senderAggStateKey; // Echoed from the REQ; the redistributing sender's
                            // own state to resume (D25 fix).
  Uint32 identWord;         // Echoed from the REQ: validate the state behind
  Uint32 transid[2];        // senderAggStateKey before resuming redistribution.
};

/**
 * JOIN_AGG_REDISTRIBUTE_REF — receiver failed to process a group
 * (e.g., memory allocation failure). Tells the sender to abort
 * redistribution and send COMPLETE_REF.
 */
struct JoinAggRedistributeRef {
  static constexpr Uint32 SignalLength = 7;
  Uint32 aggStateKey;
  Uint32 senderNodeId;
  Uint32 errorCode;
  Uint32 senderAggStateKey; // Echoed from the REQ; the redistributing sender's
                            // own state to resume/abort (D25 fix).
  Uint32 identWord;         // Echoed from the REQ: the sender validates the
  Uint32 transid[2];        // state behind senderAggStateKey against these
                            // before aborting it (the slot may be recycled).
};

/**
 * JOIN_AGG_FINAL_REP — fire-and-forget report that a node has finished
 * sending all its REDISTRIBUTE_REQ messages for a CTE materialization.
 * Each destination waits for FINAL_REP from every peer AND merges all
 * REDISTRIBUTE_REQs declared by those reports before becoming CTE_READY.
 * Parking and owner forwarding may deliver FINAL_REP before earlier rows.
 * A nonzero errorCode aborts the peer's redistribution instead of waiting
 * for rows or FINALs that the failing node will never send.
 */
struct JoinAggFinalRep {
  static constexpr Uint32 SignalLength = 8;
  Uint32 aggStateKey;     // JoinAggregationState pool index — RNIL =
                          // identity-addressed (RONDB-1120 P4), see
                          // JoinAggRedistributeReq::aggStateKey
  Uint32 senderNodeId;    // Which node finished redistribution
  Uint32 identWord;       // packIdentWord(queryTag, cteId, 0)
  Uint32 transid[2];
  Uint32 redistributeCountLo; // Number of logical REDISTRIBUTE_REQs sent
  Uint32 redistributeCountHi; // to THIS destination, low/high 32 bits
  Uint32 errorCode;           // Zero on success; counts ignored on failure
};

#undef JAM_FILE_ID

#endif
