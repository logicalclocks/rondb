/*
   Copyright (c) 2026, 2026, Hopsworks and/or its affiliates.

   This program is free software; you can redistribute it and/or modify
   it under the terms of the GNU General Public License, version 2.0,
   as published by the Free Software Foundation.

   This program is also distributed with certain software (including
   but not limited to OpenSSL) that is licensed under separate terms,
   as designated in a particular file or component or in included license
   documentation.  The authors of MySQL hereby grant you an additional
   permission to link the program and your derivative works with the
   separately licensed software that they have included with MySQL.

   This program is distributed in the hope that it will be useful,
   but WITHOUT ANY WARRANTY; without even the implied warranty of
   MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
   GNU General Public License, version 2.0, for more details.

   You should have received a copy of the GNU General Public License
   along with this program; if not, write to the Free Software
   Foundation, Inc., 51 Franklin St, Fifth Floor, Boston, MA 02110-1301  USA
*/

#ifndef NDB_CTE_LOOKUP_HPP
#define NDB_CTE_LOOKUP_HPP

#include <ndb_types.h>

/**
 * CTE_LOOKUP_REQ — look up a single group in a materialized CTE hash table.
 *
 * Sent from DBSPJ to DBLQH. Behaves like LQHKEYREQ: if found, the result
 * row is sent as TRANSID_AI via flushAI, then CTE_LOOKUP_CONF follows.
 * If not found, CTE_LOOKUP_REF is sent (LEFT JOIN produces NULL row in DBSPJ).
 *
 * Long section 0: lookup key (AttributeHeader-encoded GROUP BY columns)
 */
struct CteLookupReq {
  Uint32 senderRef;       // DBSPJ block reference
  Uint32 senderData;      // TreeNode pointer (echoed in CONF/REF)
  Uint32 aggStateKey;     // JoinAggregationState pool index (hash table handle)
  Uint32 keyLen;          // Key length in bytes
  Uint32 resultRef;       // FLUSH_AI target: API block reference
  Uint32 resultData;      // FLUSH_AI connect ptr: API receiver ID
  Uint32 routeRef;        // DBTC coordinator for DBSPJ requests; also used
                          // for TRANSID_AI_R routing
  Uint32 correlation;     // Parent-child correlation (root receiverId + tuple corr)
  Uint32 joinAggStateKey; // RNIL = send to API via FLUSH_AI;
                          // else = encoded aggStateKey for target JoinAggInterpreter
                          // (CTE_LOOKUP feeds result into aggregation instead of API)
  Uint32 flags;           // CTE_LOOKUP_ROUTE_FLAG: debug fallback for DBLQH routing

  static constexpr Uint32 SignalLength = 10;
  enum { KeySectionNum = 0, AttrInfoSectionNum = 1, LinkedSectionNum = 2 };

  // Flags
  static constexpr Uint32 CTE_LOOKUP_ROUTE_FLAG = 0x1;
  // Anti-join: when set, on a found-match the agg-feed step is
  // suppressed and DBLQH responds with bare CONF.  Used by the
  // LEFT-anti-join idiom (`LEFT JOIN cte WHERE cte.col IS NULL`)
  // to deliver only NULL-injected unmatched parents into the
  // aggregator.  See cte_filter_phase_k.md.
  static constexpr Uint32 CTE_LOOKUP_ANTI_JOIN_FLAG = 0x2;
  // Outer-joined (incl. anti) CTE_LOOKUP that is an intermediate node
  // of an aggregating main query (set by DBSPJ cte_lookup_send).  The
  // exec plan chains the next op behind this node and drives it from
  // this node's result rows, so DBLQH must answer row-shaped: on a
  // miss (or filter reject) emit a NULL-extended result row + CONF
  // instead of REF(GROUP_NOT_FOUND), so the unmatched parent row still
  // continues down the chain (LEFT JOIN semantics).  Combined with
  // CTE_LOOKUP_ANTI_JOIN_FLAG, a found match instead answers
  // REF(GROUP_NOT_FOUND) so the matched parent row is dropped
  // (anti-join semantics).  Not set for pass-through (non-aggregate)
  // requests — those keep REF-on-miss and the API's NULL-fill.
  static constexpr Uint32 CTE_LOOKUP_OUTER_CHAIN_FLAG = 0x4;
  // G2b probe-result cache (cte_single_group_plan.md): DBSPJ sets this
  // on the FIRST eligible probe of a single-row / single-group CTE
  // whose result rows go to the API (row-delivery leaf).  DBLQH then
  // DUAL-SHIPS the API-bound payload: the normal FLUSH_AI to the API
  // plus a copy attached as section 0 of CTE_LOOKUP_CONF, prefixed
  // with the flush destination ([fRef, fData, payload words...]), so
  // DBSPJ can serve later byte-identical-key probes from its cache by
  // impersonating the API delivery with a patched correlation.
  static constexpr Uint32 CTE_LOOKUP_CACHE_FILL_FLAG = 0x8;
};

/**
 * CTE_LOOKUP_CONF — lookup succeeded, result row already sent as TRANSID_AI.
 *
 * Optional section 0 (G2b, only when CTE_LOOKUP_CACHE_FILL_FLAG was set
 * on the request and the result went to the API): the API-bound payload
 * prefixed with its flush destination — [fRef, fData, payload words...].
 *
 * The CONF of a CTE_LOOKUP_BATCH_REQ with ROWS_TO_SENDER_FLAG
 * (correlation == CteLookupBatchReq::BatchCorrelation) always carries
 * section 0, the rows of the batch: [numRows] and then, per row,
 * [rowWords][row].  A row is exactly the data that a CTE_LOOKUP_REQ's
 * TRANSID_AI carries after its header for the same key (the residual
 * output of the final read, ending with the key's CORR_FACTOR32).
 * numRows is at most CteLookupBatchReq::MaxKeys.  The CONF is sent as a
 * batched fragmented signal: the receiver assembles the fragments.
 */
struct CteLookupConf {
  Uint32 senderRef;       // DBLQH block reference
  Uint32 senderData;      // TreeNode pointer (echo back)
  Uint32 correlation;     // Echo of CteLookupReq::correlation — lets DBSPJ
                          // attribute the CONF to a specific probe (the
                          // G2a/G2b cache fill; REF always carried it).

  static constexpr Uint32 SignalLength = 3;
  enum { RowSectionNum = 0 };
};

/**
 * CTE_LOOKUP_REF — lookup failed (group not found, or internal error).
 */
struct CteLookupRef {
  Uint32 senderRef;       // DBLQH block reference
  Uint32 senderData;      // TreeNode pointer (echo back)
  Uint32 errorCode;       // Error code (0 = not found, >0 = internal error)
  Uint32 correlation;     // Echo of CteLookupReq::correlation — lets DBSPJ
                          // locate the parent row on outer-join NULL-row
                          // synthesis, since m_send.m_correlation gets
                          // overwritten by later parent rows.

  static constexpr Uint32 SignalLength = 4;

  // Error codes (mirrors ZCTE_LOOKUP_* in Dblqh.hpp / ndberror.cpp)
  static constexpr Uint32 GROUP_NOT_FOUND = 1263;
  static constexpr Uint32 STATE_NOT_READY = 1264;
  static constexpr Uint32 AGG_FEED_SELF_REFERENCE = 1269;
};

/**
 * CTE_LOOKUP_BATCH_REQ — probe a grouped CTE for several keys at once
 * and feed the results into an aggregation (cte_lookup_batch_plan.md).
 *
 * Sent from DBSPJ to the DBLQH / DBQLQH of the node that owns the
 * groups of all the keys (owner = key hash % CTE owner count), for a
 * CTE lookup that is an aggregation leaf (joinAggStateKey != RNIL),
 * INNER or LEFT, on a grouped CTE, or one in the middle of an
 * aggregation chain (ROWS_TO_SENDER_FLAG below).  Only to data nodes
 * that support it (ndbd_support_cte_lookup_batch).
 *
 * For every key the owner probes the CTE as a CTE_LOOKUP_REQ does and
 * feeds a hit into the target aggregation.  For a LEFT JOIN a miss, or
 * a group the filter rejects, feeds the NULL-extended row instead: the
 * parent linked columns of the key's AttrInfo followed by numResultCols
 * NULL entries typed by the NULL-row type section, the row DBSPJ sends
 * in a JOIN_AGG_NULL_ROW_REQ for a CTE_LOOKUP_REF(GROUP_NOT_FOUND).
 *
 * Reply: one CTE_LOOKUP_CONF for the whole batch, or one
 * CTE_LOOKUP_REF on the first error (the rest of the batch is
 * skipped).  Both carry correlation == BatchCorrelation; a batch never
 * answers GROUP_NOT_FOUND.
 *
 * ROWS_TO_SENDER_FLAG (cte_lookup_batch_intermediate_plan.md): a CTE
 * lookup in the middle of an aggregation chain, whose rows go back to
 * DBSPJ to drive the next tree node (joinAggStateKey == RNIL).  For a
 * hit the owner builds the row a CTE_LOOKUP_REQ sends to DBSPJ in a
 * TRANSID_AI (the final read of the key's AttrInfo, with the key's
 * correlation), and with OUTER_CHAIN_FLAG (a LEFT JOIN) a miss, or a
 * group the filter rejects, gives the NULL-extended row of the
 * CTE_LOOKUP_OUTER_CHAIN_FLAG protocol; an INNER JOIN miss gives no
 * row.  The rows go in the batch's CTE_LOOKUP_CONF (see CteLookupConf).
 * Each key entry starts with the key's correlation, and the request
 * always has an AttrInfo (shared or per key).  A FLUSH_AI or a
 * CORR_FACTOR64 in a final read (rows for the API) is refused.
 * LEFT_JOIN_FLAG and the NULL-row type section are for aggregation
 * leaves only, and are refused with ROWS_TO_SENDER_FLAG.
 *
 * Sections:
 *   KeySectionNum (0): numKeys entries [keyLenBytes][key words], with
 *     ROWS_TO_SENDER_FLAG [correlation][keyLenBytes][key words].
 *   AttrInfoSectionNum (1), present with SHARED_ATTRINFO_FLAG or
 *     PER_KEY_ATTRINFO_FLAG:
 *       SHARED_ATTRINFO_FLAG: one AttrInfo (5-word interpreted header)
 *         that every key uses;
 *       PER_KEY_ATTRINFO_FLAG: numKeys entries [lenWords][AttrInfo],
 *         each with the key's parent linked columns in its subroutine
 *         region.
 *   nullTypeSectionNum(flags), LEFT_JOIN_FLAG with numResultCols > 0
 *     only: 2 * numResultCols type words, one CteLinkedAttr pair per
 *     CTE result column.  It follows the AttrInfo section, or the key
 *     section when the batch has no AttrInfo.
 */
struct CteLookupBatchReq {
  Uint32 senderRef;       // DBSPJ block reference
  Uint32 senderData;      // TreeNode pointer (echoed in CONF/REF)
  Uint32 aggStateKey;     // Source CTE state on the receiving node
  Uint32 joinAggStateKey; // Encoded target state and leaf index; RNIL
                          // with ROWS_TO_SENDER_FLAG
  Uint32 routeRef;        // DBTC coordinator of the DBSPJ request
  Uint32 flags;
  Uint32 numKeys;
  Uint32 numResultCols;   // CTE result columns (NULL row width)

  static constexpr Uint32 SignalLength = 8;
  enum { KeySectionNum = 0, AttrInfoSectionNum = 1 };

  static constexpr Uint32 LEFT_JOIN_FLAG = 0x1;
  static constexpr Uint32 SHARED_ATTRINFO_FLAG = 0x2;
  static constexpr Uint32 PER_KEY_ATTRINFO_FLAG = 0x4;
  /* The rows go back to the sender in the CONF (a CTE lookup in the
   * middle of an aggregation chain). */
  static constexpr Uint32 ROWS_TO_SENDER_FLAG = 0x8;
  /* With ROWS_TO_SENDER_FLAG: a LEFT JOIN, whose misses give the
   * NULL-extended row (CteLookupReq::CTE_LOOKUP_OUTER_CHAIN_FLAG). */
  static constexpr Uint32 OUTER_CHAIN_FLAG = 0x10;
  static constexpr Uint32 KNOWN_FLAGS =
      LEFT_JOIN_FLAG | SHARED_ATTRINFO_FLAG | PER_KEY_ATTRINFO_FLAG |
      ROWS_TO_SENDER_FLAG | OUTER_CHAIN_FLAG;

  /* Words before the key length in a key entry: the correlation of a
   * ROWS_TO_SENDER_FLAG key. */
  static Uint32 keyEntryCorrWords(Uint32 flags) {
    return (flags & ROWS_TO_SENDER_FLAG) != 0 ? 1 : 0;
  }

  static Uint32 nullTypeSectionNum(Uint32 flags) {
    return (flags & (SHARED_ATTRINFO_FLAG | PER_KEY_ATTRINFO_FLAG)) != 0
               ? 2
               : 1;
  }

  /* At most MaxKeys keys and MaxSectionWords words in all sections of
   * one request.  The request is sent as one signal (not fragmented,
   * also to V_QUERY): 7400 words is the single-signal limit
   * (MAX_SIZE_SINGLE_SIGNAL), well under the 32 KB message limit.
   *
   * MaxKeys is the rows of a batch of the parent (RONDB-1124; it was 64),
   * so the keys a parent batch has for one owner go in one request when
   * their words fit.  Neither end handles a request or its reply in one
   * signal: DBLQH probes about 23 keys and goes on from a CONTINUEB
   * (Dblqh::cteLookupBatchExec), and DBSPJ runs the rows of a reply 20 at
   * a time (Dbspj::cte_lookup_batch_runRows). */
  static constexpr Uint32 MaxKeys = 990;
  static constexpr Uint32 MaxSectionWords = 7000;

  /* The correlation of the CONF and REF of a batch.  Its halves differ,
   * while a probe's correlation repeats the parent row id in both
   * halves, so a batch reply cannot be taken for a probe's. */
  static constexpr Uint32 BatchCorrelation = 0xFFFF0000;
};

#endif  // NDB_CTE_LOOKUP_HPP
