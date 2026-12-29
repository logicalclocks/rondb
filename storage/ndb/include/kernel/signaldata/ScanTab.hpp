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

#ifndef SCAN_TAB_H
#define SCAN_TAB_H

#include "SignalData.hpp"

#define JAM_FILE_ID 56

/**
 *
 * SENDER:  API
 * RECIVER: Dbtc
 */
class ScanTabReq {
  /**
   * Reciver(s)
   */
  friend class Dbtc;  // Reciver

  /**
   * Sender(s)
   */
  friend class NdbTransaction;
  friend class NdbScanOperation;
  friend class NdbIndexScanOperation;
  friend class NdbQueryImpl;
  friend class NdbScanFilterImpl;

  /**
   * Test programs
   */
  friend Uint32 buildScanTabReqInfo();
  friend struct SpjMalformedSignals;  // testSpjMalformed

  /**
   * For printing
   */
  friend bool printSCANTABREQ(FILE *output, const Uint32 *theData, Uint32 len,
                              Uint16 receiverBlockNo);

 public:
  /**
   * Length of signal
   */
  static constexpr Uint32 StaticLength = 11;
  static constexpr Uint32 MaxTotalAttrInfo = 0x3FFFF;

  /**
   * Long section nums
   */
  static constexpr Uint32 ReceiverIdSectionNum = 0;
  static constexpr Uint32 AttrInfoSectionNum = 1; /* Long SCANTABREQ only */
  static constexpr Uint32 KeyInfoSectionNum = 2;  /* Long SCANTABREQ only */

 private:
  // Type definitions

  /**
   * DATA VARIABLES
   */
  UintR apiConnectPtr;  // DATA 0
  union {
    UintR attrLenKeyLen;  // DATA 1 : Short SCANTABREQ (Versions < 6.4.0)
    UintR spare;          // DATA 1 : Long SCANTABREQ
  };
  UintR requestInfo;  // DATA 2
  /*
    Table ID. Note that for a range scan of a table using an ordered index,
    tableID is the ID of the index, not of the underlying table.
  */
  UintR tableId;             // DATA 3
  UintR tableSchemaVersion;  // DATA 4
  /*
    All 32 bits of requestInfo are used. storedProcId, batch_byte_size and
    first_batch_size only carry values below 65536, so their high 16 bits
    are guaranteed zero from older API versions and can carry extended
    request-info bits without upgrade issues, allocated downwards from bit
    31. Readers check the high half for non-zero before retrieving the 16
    least significant bits.

    storedProcId bit 31 carries the distribution key interval flag:
    distributionKey is a grouped partition-hash base hash and the scan
    covers the fanout interval of fragments starting at it. Only valid
    together with the distribution key flag on tables with partition hash
    fanout.

    storedProcId bit 30 carries the distribution key partition id flag:
    distributionKey is a distinct fragment id and the scan covers exactly
    that fragment. Used by explicit scan partitioning (SO_PARTITION_ID,
    setPartitionId()), which also makes TTL purge scans work on tables
    with partition hash fanout. Only valid together with the distribution
    key flag, and never together with the interval flag.

    storedProcId bit 29 carries the parallel scans flag: a pushed query
    asks for parallel scans and the parallel scans word follows the
    optional words in use (see getParallelScansPos()).

    storedProcId bit 28 carries the replica applier flag: the scan is sent
    by a replica applier and must not be stopped by a rate limit.
  */
  UintR storedProcId;        // DATA 5
  UintR transId1;            // DATA 6
  UintR transId2;            // DATA 7
  UintR buddyConPtr;         // DATA 8
  UintR batch_byte_size;     // DATA 9
  UintR first_batch_size;    // DATA 10

  /**
   * Optional
   */
  Uint32 distributionKey;
  UintR ttlPurgeWindowSize;
  Uint32 userId;
  Uint32 userIdVersion;
  Uint32 scanParallelism;   // Optional: when JoinAgg flag is set
  /* The parallel scans word, when its flag is set, follows the optional
   * words above that are in use: see getParallelScansPos(). */

  /**
   * Get:ers for requestInfo
   */
  static Uint8 getParallelism(const UintR &requestInfo);
  static Uint8 getPassQueueingFlag(const UintR &requestInfo);
  static Uint8 getAggregation(const UintR & requestInfo);
  static Uint8 getLockMode(const UintR &requestInfo);
  static Uint8 getHoldLockFlag(const UintR &requestInfo);
  static Uint8 getReadCommittedFlag(const UintR &requestInfo);
  static Uint8 getRangeScanFlag(const UintR &requestInfo);
  static Uint8 getDescendingFlag(const UintR &requestInfo);
  static Uint8 getTupScanFlag(const UintR &requestInfo);
  static Uint8 getKeyinfoFlag(const UintR &requestInfo);
  static Uint16 getScanBatch(const UintR &requestInfo);
  static Uint8 getDistributionKeyFlag(const UintR &requestInfo);
  static Uint8 getDistributionKeyIntervalFlag(const UintR &storedProcId);
  static Uint8 getDistributionKeyPartIdFlag(const UintR &storedProcId);
  static Uint8 getReplicaApplierFlag(const UintR &storedProcId);
  static Uint16 getStoredProcId(const UintR &storedProcId);
  static UintR getNoDiskFlag(const UintR &requestInfo);
  static Uint32 getViaSPJFlag(const Uint32 &requestInfo);
  static Uint32 getPassAllConfsFlag(const Uint32 &requestInfo);
  static Uint32 getExtendedConf(const Uint32 &);
  static Uint8 getReadCommittedBaseFlag(const UintR &requestInfo);
  static Uint32 getMultiFragFlag(const Uint32 &requestInfo);
  static Uint32 getTTLIgnoreFlag(const Uint32 &requestInfo);
  static Uint32 getTTLOnlyExpiredFlag(const Uint32 &requestInfo);
  static Uint32 getParallelOrderedScanFlag(const Uint32 &requestInfo);
  static Uint32 getUserIdFlag(const Uint32 &requestInfo);
  static Uint32 getRingBufferShowMetaFlag(const Uint32 &requestInfo);

  /**
   * Set:ers for requestInfo
   */
  static void clearRequestInfo(UintR &requestInfo);
  static void setParallelism(UintR &requestInfo, Uint32 flag);
  static void setAggregation(UintR &requestInfo, Uint32 flag);
  static void setPassQueueingFlag(UintR &requestInfo, Uint32 flag);
  static void setLockMode(UintR &requestInfo, Uint32 flag);
  static void setHoldLockFlag(UintR &requestInfo, Uint32 flag);
  static void setReadCommittedFlag(UintR &requestInfo, Uint32 flag);
  static void setRangeScanFlag(UintR &requestInfo, Uint32 flag);
  static void setDescendingFlag(UintR &requestInfo, Uint32 flag);
  static void setTupScanFlag(UintR &requestInfo, Uint32 flag);
  static void setKeyinfoFlag(UintR &requestInfo, Uint32 flag);
  static void setScanBatch(Uint32 &requestInfo, Uint32 sz);
  static void setDistributionKeyFlag(Uint32 &requestInfo, Uint32 flag);
  static void setDistributionKeyIntervalFlag(Uint32 &storedProcId, Uint32 flag);
  static void setDistributionKeyPartIdFlag(Uint32 &storedProcId, Uint32 flag);
  static void setReplicaApplierFlag(Uint32 &storedProcId, Uint32 flag);
  static void setNoDiskFlag(UintR &requestInfo, UintR val);
  static void setViaSPJFlag(Uint32 &requestInfo, Uint32 val);
  static void setPassAllConfsFlag(Uint32 &requestInfo, Uint32 val);
  static void setExtendedConf(Uint32 &requestInfo, Uint32 val);
  static void setReadCommittedBaseFlag(Uint32 &requestInfo, Uint32 val);
  static void setMultiFragFlag(Uint32 &requestInfo, Uint32 val);
  static void setTTLIgnoreFlag(Uint32 &requestInfo, Uint32 val);
  static void setTTLOnlyExpiredFlag(Uint32 &requestInfo, Uint32 val);
  static void setParallelOrderedScanFlag(Uint32 &requestInfo, Uint32 val);
  static void setRingBufferShowMetaFlag(Uint32 &requestInfo, Uint32 val);
  static void setUserIdFlag(Uint32 &requestInfo, Uint32 val);
  static Uint8 getJoinAggFlag(const UintR &requestInfo);
  static void setJoinAggFlag(UintR &requestInfo, Uint32 val);

  /**
   * Extended flags carried in the upper 16 bits of storedProcId
   * (requestInfo is full).  Long SCAN_TABREQ senders set
   * storedProcId = 0xFFFF, so the upper half is unused on the wire
   * and reads as zero from old-version senders.
   *
   * Bits 16-17: log2 of fragsPerWorker — the number of root fragments
   * bundled per SPJ worker (0 => 1, 1 => 2, 2 => 4, 3 => 8).  Valid
   * only when the JoinAgg flag is set; senders must gate values > 1
   * on ndbd_support_joinagg_frags_per_worker().
   */
  static Uint32 getFragsPerWorker(const UintR &storedProcId);
  static void setFragsPerWorker(UintR &storedProcId, Uint32 frags);

  /**
   * Parallel scans of a pushed query (ViaSPJ), RONDB-1124.
   *
   * storedProcId bit 29 (SCAN_PARALLEL_SCANS_FLAG_SHIFT) is the flag:
   * the query asks for parallel scans, and the signal carries the
   * parallel scans word.  The flags of storedProcId are allocated
   * downwards from bit 31 (see the member), and bits 31 and 30 are
   * taken.  A query that does not ask sends neither the flag nor the
   * word, and its signal is what it always was.  An older DBTC ignores
   * both.
   *
   * The word is in the optional part of the signal, after the optional
   * words that are in use, so its place depends on the other flags and
   * the signal is one word longer than it is without it
   * (getParallelScansPos()).  The optional words before it keep their
   * places as members above, where a word that is not in use is padding
   * when a later one is; the last one in use decides:
   *   JoinAgg flag (scanParallelism)          StaticLength + 5
   *   else UserId flag (userId, version)      StaticLength + 4
   *   else TTLOnlyExpired flag                StaticLength + 2
   *   else DistributionKey flag               StaticLength + 1
   *   else                                    StaticLength
   *
   * The word, allocated from bit 0 upwards:
   *   bits 0-15 (SCAN_PARALLEL_SCANS_NUMBER_MASK): the fragment scans
   *     the query may run at once, counted over all its DBSPJ requests.
   *     0: the data nodes' own number.
   *   bit 16 (SCAN_PARALLEL_SCANS_REQUESTS_FIXED_SHIFT): the DBSPJ
   *     requests of the query are fixed.  DBTC must not put the root
   *     fragments into fewer requests than the API prepared (a sorted
   *     root scan is merged from one stream per fragment; a query that
   *     scans a CTE has one request per CTE partition).  The requests
   *     still get their share.
   *   bits 17-31: not used, sent as zero.
   *
   * When asked, DBTC decides how many DBSPJ requests the query gets, no
   * more than the number and no more than the API prepared, and gives
   * each its share (ScanFragReq::setParallelScansShare).
   */
  static constexpr Uint32 MaxParallelScans = 0xFFFF;

  /* The place of the parallel scans word in the signal, from the flags
   * of the optional words before it.  The signal is one word longer. */
  static Uint32 getParallelScansPos(const UintR &requestInfo);
  static Uint32 getParallelScansFlag(const UintR &storedProcId);
  static void setParallelScansFlag(UintR &storedProcId, Uint32 flag);
  static Uint32 makeParallelScans(Uint32 scans, bool requestsFixed);
  static Uint32 getParallelScansNumber(Uint32 parallelScans);
  static bool getParallelScansRequestsFixed(Uint32 parallelScans);
};

/**
 * Request Info
 *
 p = Parallelism           - 8  Bits -> Max 255 (Bit 0-7).
                                        Note: these bits are ignored since
                                        7.0.34, 7.1.23, 7.2.7 and should be
                                        zero-filled until future reuse.
 J = JoinAgg flag          - 1  Bit 1   Pushdown join aggregation query
 g = Aggregation           - 1  Bit 7   reuse the highest bit of Parallelism
 P = Pass queue flag       - 1  Bit 6   Signal sent from DBTC, queued request

 l = Lock mode             - 1  Bit 8
 h = Hold lock mode        - 1  Bit 10
 c = Read Committed        - 1  Bit 11
 k = Keyinfo               - 1  Bit 12  If set, LQH will send back a KEYINFO20
                                        signal for each scanned row,
                                        containing information needed to
                                        identify the row for subsequent
                                        TCKEYREQ signal(s).
 t = Tup scan              - 1  Bit 13
 z = Descending (TUX)      - 1  Bit 14
 x = Range Scan (TUX)      - 1  Bit 15
 b = Scan batch            - 10 Bit 16-25 (max 1023)
 d = Distribution key flag - 1  Bit 26
 n = No disk flag          - 1  Bit 9
 j = Via SPJ flag          - 1  Bit 27
 a = Pass all confs flag   - 1  Bit 28
 f = 4 word conf           - 1  Bit 29
 R = Read Committed base   - 1  Bit 30
 I = IgnoreTTL             - 1  Bit 3
 e = TTL only expired      - 1  Bit 4
 r = Four receiver/part    - 1  Bit 2
 M = Ring Buffer Show Meta - 1  Bit 0
 u = User Id flag          - 1  Bit 5

           1111111111222222222233
 01234567890123456789012345678901
 MJrIeuPglnhcktzxbbbbbbbbbbdjafR
*/

#define PARALLEL_SHIFT (0)
#define PARALLEL_MASK (255)

#define SCAN_AGGREGATION_SHIFT (7)
#define SCAN_AGGREGATION_MASK  (1)

#define PAR_ORDER_SCAN_SHIFT     (2)
#define PAR_ORDER_SCAN_MASK      (1)

#define PASS_QUEUE_SHIFT     (6)
#define PASS_QUEUE_MASK      (1)

#define LOCK_MODE_SHIFT (8)
#define LOCK_MODE_MASK (1)

#define HOLD_LOCK_SHIFT (10)
#define HOLD_LOCK_MASK (1)

#define KEYINFO_SHIFT (12)
#define KEYINFO_MASK (1)

#define READ_COMMITTED_SHIFT (11)
#define READ_COMMITTED_MASK (1)

#define RANGE_SCAN_SHIFT (15)
#define RANGE_SCAN_MASK (1)

#define DESCENDING_SHIFT (14)
#define DESCENDING_MASK (1)

#define TUP_SCAN_SHIFT (13)
#define TUP_SCAN_MASK (1)

#define SCAN_BATCH_SHIFT (16)
#define SCAN_BATCH_MASK (1023)

#define SCAN_DISTR_KEY_SHIFT (26)
#define SCAN_DISTR_KEY_MASK (1)

/* In storedProcId, not requestInfo. See storedProcId member comment. */
#define SCAN_DISTR_KEY_INTERVAL_SHIFT (31)
#define SCAN_DISTR_KEY_INTERVAL_MASK (1)
#define SCAN_DISTR_KEY_PART_ID_SHIFT (30)
#define SCAN_DISTR_KEY_PART_ID_MASK (1)
#define SCAN_REPLICA_APPLIER_SHIFT (28)
#define SCAN_REPLICA_APPLIER_MASK (1)
#define SCAN_STORED_PROC_ID_MASK (0xFFFF)

#define SCAN_NODISK_SHIFT (9)
#define SCAN_NODISK_MASK (1)

#define SCAN_SPJ_SHIFT (27)
#define SCAN_PASS_CONF_SHIFT (28)
#define SCAN_EXTENDED_CONF_SHIFT (29)
#define SCAN_READ_COMMITTED_BASE_SHIFT (30)
#define SCAN_MULTI_FRAG_SHIFT (31)

#define SCAN_TTL_IGNORE_SHIFT (3)
#define SCAN_TTL_ONLY_EXPIRED_SHIFT (4)
/* Show Meta moved to bit 0: bit 5 is taken by the 26.02 UserId flag and
   on a bit conflict the lower version always wins */
#define SCAN_RING_BUFFER_SHOW_META_SHIFT (0)

#define SCAN_USER_ID_SHIFT     (5)

#define SCAN_JOIN_AGG_SHIFT    (1)

/* storedProcId extended flags (see class comment on setFragsPerWorker) */
#define SCAN_FRAGS_PER_WORKER_SHIFT (16)
#define SCAN_FRAGS_PER_WORKER_MASK (3)
/* In storedProcId: the optional word parallelScans is present */
#define SCAN_PARALLEL_SCANS_FLAG_SHIFT (29)
/* In the optional word parallelScans */
#define SCAN_PARALLEL_SCANS_NUMBER_MASK (0xFFFF)
#define SCAN_PARALLEL_SCANS_REQUESTS_FIXED_SHIFT (16)

inline Uint8 ScanTabReq::getReadCommittedBaseFlag(const UintR &requestInfo) {
  return (Uint8)((requestInfo >> SCAN_READ_COMMITTED_BASE_SHIFT) & 1);
}

inline Uint32 ScanTabReq::getParallelOrderedScanFlag(const UintR &requestInfo) {
  return (Uint32)((requestInfo >> PAR_ORDER_SCAN_SHIFT) & PAR_ORDER_SCAN_MASK);
}

inline void ScanTabReq::setParallelOrderedScanFlag(UintR & requestInfo, Uint32 mode) {
  ASSERT_MAX(mode, PAR_ORDER_SCAN_MASK,  "ScanTabReq::setParallelOrderedScanFlag");
  requestInfo= (requestInfo & ~(PAR_ORDER_SCAN_MASK << PAR_ORDER_SCAN_SHIFT)) |
               ((mode & PAR_ORDER_SCAN_MASK) << PAR_ORDER_SCAN_SHIFT);
}

inline Uint8 ScanTabReq::getParallelism(const UintR &requestInfo) {
  return (Uint8)((requestInfo >> PARALLEL_SHIFT) & PARALLEL_MASK);
}

inline Uint8 ScanTabReq::getAggregation(const UintR & requestInfo) {
  return ((Uint8)((requestInfo >> SCAN_AGGREGATION_SHIFT) &
                  SCAN_AGGREGATION_MASK));
}

inline Uint8 ScanTabReq::getPassQueueingFlag(const UintR & requestInfo) {
  return (Uint8)((requestInfo >> PASS_QUEUE_SHIFT) & PASS_QUEUE_MASK);
}

inline Uint8 ScanTabReq::getLockMode(const UintR &requestInfo) {
  return (Uint8)((requestInfo >> LOCK_MODE_SHIFT) & LOCK_MODE_MASK);
}

inline Uint8 ScanTabReq::getHoldLockFlag(const UintR &requestInfo) {
  return (Uint8)((requestInfo >> HOLD_LOCK_SHIFT) & HOLD_LOCK_MASK);
}

inline Uint8 ScanTabReq::getReadCommittedFlag(const UintR &requestInfo) {
  return (Uint8)((requestInfo >> READ_COMMITTED_SHIFT) & READ_COMMITTED_MASK);
}

inline Uint8 ScanTabReq::getRangeScanFlag(const UintR &requestInfo) {
  return (Uint8)((requestInfo >> RANGE_SCAN_SHIFT) & RANGE_SCAN_MASK);
}

inline Uint8 ScanTabReq::getDescendingFlag(const UintR &requestInfo) {
  return (Uint8)((requestInfo >> DESCENDING_SHIFT) & DESCENDING_MASK);
}

inline Uint8 ScanTabReq::getTupScanFlag(const UintR &requestInfo) {
  return (Uint8)((requestInfo >> TUP_SCAN_SHIFT) & TUP_SCAN_MASK);
}

inline Uint16 ScanTabReq::getScanBatch(const Uint32 &requestInfo) {
  return (Uint16)((requestInfo >> SCAN_BATCH_SHIFT) & SCAN_BATCH_MASK);
}

inline void ScanTabReq::clearRequestInfo(UintR &requestInfo) {
  requestInfo = 0;
}

inline void ScanTabReq::setReadCommittedBaseFlag(UintR &requestInfo,
                                                 Uint32 type) {
  ASSERT_MAX(type, 1, "ScanTabReq::setReadCommittedBaseFlag");
  requestInfo = (requestInfo & ~(1 << SCAN_READ_COMMITTED_BASE_SHIFT)) |
                ((type & 1) << SCAN_READ_COMMITTED_BASE_SHIFT);
}

inline void ScanTabReq::setParallelism(UintR &requestInfo, Uint32 type) {
  ASSERT_MAX(type, PARALLEL_MASK, "ScanTabReq::setParallelism");
  requestInfo = (requestInfo & ~(PARALLEL_MASK << PARALLEL_SHIFT)) |
                ((type & PARALLEL_MASK) << PARALLEL_SHIFT);
}

inline void ScanTabReq::setAggregation(UintR & requestInfo, Uint32 flag) {
  ASSERT_BOOL(flag, "ScanTabReq::setAggregation");
  requestInfo &= ~(Uint32(SCAN_AGGREGATION_MASK) << SCAN_AGGREGATION_SHIFT);
  requestInfo |= (flag << SCAN_AGGREGATION_SHIFT);
}

inline void ScanTabReq::setPassQueueingFlag(UintR & requestInfo, Uint32 mode) {
  ASSERT_MAX(mode, PASS_QUEUE_MASK,  "ScanTabReq::setPassQueueingFlag");
  requestInfo= (requestInfo & ~(PASS_QUEUE_MASK << PASS_QUEUE_SHIFT)) |
               ((mode & PASS_QUEUE_MASK) << PASS_QUEUE_SHIFT);
}

inline
void 
ScanTabReq::setLockMode(UintR & requestInfo, Uint32 mode){
  ASSERT_MAX(mode, LOCK_MODE_MASK,  "ScanTabReq::setLockMode");
  requestInfo= (requestInfo & ~(LOCK_MODE_MASK << LOCK_MODE_SHIFT)) |
               ((mode & LOCK_MODE_MASK) << LOCK_MODE_SHIFT);
}

inline void ScanTabReq::setHoldLockFlag(UintR &requestInfo, Uint32 flag) {
  ASSERT_BOOL(flag, "ScanTabReq::setHoldLockFlag");
  requestInfo = (requestInfo & ~(HOLD_LOCK_MASK << HOLD_LOCK_SHIFT)) |
                ((flag & HOLD_LOCK_MASK) << HOLD_LOCK_SHIFT);
}

inline void ScanTabReq::setReadCommittedFlag(UintR &requestInfo, Uint32 flag) {
  ASSERT_BOOL(flag, "ScanTabReq::setReadCommittedFlag");
  requestInfo = (requestInfo & ~(READ_COMMITTED_MASK << READ_COMMITTED_SHIFT)) |
                ((flag & READ_COMMITTED_MASK) << READ_COMMITTED_SHIFT);
}

inline void ScanTabReq::setRangeScanFlag(UintR &requestInfo, Uint32 flag) {
  ASSERT_BOOL(flag, "ScanTabReq::setRangeScanFlag");
  requestInfo = (requestInfo & ~(RANGE_SCAN_MASK << RANGE_SCAN_SHIFT)) |
                ((flag & RANGE_SCAN_MASK) << RANGE_SCAN_SHIFT);
}

inline void ScanTabReq::setDescendingFlag(UintR &requestInfo, Uint32 flag) {
  ASSERT_BOOL(flag, "ScanTabReq::setDescendingFlag");
  requestInfo = (requestInfo & ~(DESCENDING_MASK << DESCENDING_SHIFT)) |
                ((flag & DESCENDING_MASK) << DESCENDING_SHIFT);
}

inline void ScanTabReq::setTupScanFlag(UintR &requestInfo, Uint32 flag) {
  ASSERT_BOOL(flag, "ScanTabReq::setTupScanFlag");
  requestInfo = (requestInfo & ~(TUP_SCAN_MASK << TUP_SCAN_SHIFT)) |
                ((flag & TUP_SCAN_MASK) << TUP_SCAN_SHIFT);
}

inline void ScanTabReq::setScanBatch(Uint32 &requestInfo, Uint32 flag) {
  ASSERT_MAX(flag, SCAN_BATCH_MASK, "ScanTabReq::setScanBatch");
  requestInfo = (requestInfo & ~(SCAN_BATCH_MASK << SCAN_BATCH_SHIFT)) |
                ((flag & SCAN_BATCH_MASK) << SCAN_BATCH_SHIFT);
}

inline Uint8 ScanTabReq::getKeyinfoFlag(const UintR &requestInfo) {
  return (Uint8)((requestInfo >> KEYINFO_SHIFT) & KEYINFO_MASK);
}

inline void ScanTabReq::setKeyinfoFlag(UintR &requestInfo, Uint32 flag) {
  ASSERT_BOOL(flag, "ScanTabReq::setKeyinfoFlag");
  requestInfo = (requestInfo & ~(KEYINFO_MASK << KEYINFO_SHIFT)) |
                ((flag & KEYINFO_MASK) << KEYINFO_SHIFT);
}

inline Uint8 ScanTabReq::getDistributionKeyFlag(const UintR &requestInfo) {
  return (Uint8)((requestInfo >> SCAN_DISTR_KEY_SHIFT) & SCAN_DISTR_KEY_MASK);
}

inline void ScanTabReq::setDistributionKeyFlag(UintR &requestInfo,
                                               Uint32 flag) {
  ASSERT_BOOL(flag, "ScanTabReq::setDistributionKeyFlag");
  requestInfo = (requestInfo & ~(SCAN_DISTR_KEY_MASK << SCAN_DISTR_KEY_SHIFT)) |
                ((flag & SCAN_DISTR_KEY_MASK) << SCAN_DISTR_KEY_SHIFT);
}

inline Uint8 ScanTabReq::getDistributionKeyIntervalFlag(
    const UintR &storedProcId) {
  /* High half is zero unless the sender uses extended request-info bits. */
  if ((storedProcId >> 16) == 0) {
    return 0;
  }
  return (Uint8)((storedProcId >> SCAN_DISTR_KEY_INTERVAL_SHIFT) &
                 SCAN_DISTR_KEY_INTERVAL_MASK);
}

inline Uint8 ScanTabReq::getDistributionKeyPartIdFlag(
    const UintR &storedProcId) {
  /* High half is zero unless the sender uses extended request-info bits. */
  if ((storedProcId >> 16) == 0) {
    return 0;
  }
  return (Uint8)((storedProcId >> SCAN_DISTR_KEY_PART_ID_SHIFT) &
                 SCAN_DISTR_KEY_PART_ID_MASK);
}

inline void ScanTabReq::setDistributionKeyPartIdFlag(UintR &storedProcId,
                                                     Uint32 flag) {
  ASSERT_BOOL(flag, "ScanTabReq::setDistributionKeyPartIdFlag");
  storedProcId =
      (storedProcId &
       ~((UintR)SCAN_DISTR_KEY_PART_ID_MASK
         << SCAN_DISTR_KEY_PART_ID_SHIFT)) |
      ((flag & SCAN_DISTR_KEY_PART_ID_MASK)
       << SCAN_DISTR_KEY_PART_ID_SHIFT);
}

inline Uint8 ScanTabReq::getReplicaApplierFlag(const UintR &storedProcId) {
  /* High half is zero unless the sender uses extended request-info bits. */
  if ((storedProcId >> 16) == 0) {
    return 0;
  }
  return (Uint8)((storedProcId >> SCAN_REPLICA_APPLIER_SHIFT) &
                 SCAN_REPLICA_APPLIER_MASK);
}

inline void ScanTabReq::setReplicaApplierFlag(UintR &storedProcId,
                                              Uint32 flag) {
  ASSERT_BOOL(flag, "ScanTabReq::setReplicaApplierFlag");
  storedProcId =
      (storedProcId &
       ~((UintR)SCAN_REPLICA_APPLIER_MASK << SCAN_REPLICA_APPLIER_SHIFT)) |
      ((flag & SCAN_REPLICA_APPLIER_MASK) << SCAN_REPLICA_APPLIER_SHIFT);
}

inline Uint16 ScanTabReq::getStoredProcId(const UintR &storedProcId) {
  return (Uint16)(storedProcId & SCAN_STORED_PROC_ID_MASK);
}

inline void ScanTabReq::setDistributionKeyIntervalFlag(UintR &storedProcId,
                                                       Uint32 flag) {
  ASSERT_BOOL(flag, "ScanTabReq::setDistributionKeyIntervalFlag");
  storedProcId =
      (storedProcId &
       ~((UintR)SCAN_DISTR_KEY_INTERVAL_MASK
         << SCAN_DISTR_KEY_INTERVAL_SHIFT)) |
      ((flag & SCAN_DISTR_KEY_INTERVAL_MASK)
       << SCAN_DISTR_KEY_INTERVAL_SHIFT);
}

inline UintR ScanTabReq::getNoDiskFlag(const UintR &requestInfo) {
  return (requestInfo >> SCAN_NODISK_SHIFT) & SCAN_NODISK_MASK;
}

inline void ScanTabReq::setNoDiskFlag(UintR &requestInfo, Uint32 flag) {
  ASSERT_BOOL(flag, "ScanTabReq::setNoDiskFlag");
  requestInfo = (requestInfo & ~(SCAN_NODISK_MASK << SCAN_NODISK_SHIFT)) |
                ((flag & SCAN_NODISK_MASK) << SCAN_NODISK_SHIFT);
}

inline UintR ScanTabReq::getViaSPJFlag(const UintR &requestInfo) {
  return (requestInfo >> SCAN_SPJ_SHIFT) & 1;
}

inline void ScanTabReq::setViaSPJFlag(UintR &requestInfo, Uint32 flag) {
  ASSERT_BOOL(flag, "ScanTabReq::setViaSPJFlag");
  requestInfo &= ~(Uint32(1) << SCAN_SPJ_SHIFT);
  requestInfo |= (flag << SCAN_SPJ_SHIFT);
}

inline UintR ScanTabReq::getPassAllConfsFlag(const UintR &requestInfo) {
  return (requestInfo >> SCAN_PASS_CONF_SHIFT) & 1;
}

inline void ScanTabReq::setPassAllConfsFlag(UintR &requestInfo, Uint32 flag) {
  ASSERT_BOOL(flag, "ScanTabReq::setPassAllConfsFlag");
  requestInfo &= ~(Uint32(1) << SCAN_PASS_CONF_SHIFT);
  requestInfo |= (flag << SCAN_PASS_CONF_SHIFT);
}

inline UintR ScanTabReq::getExtendedConf(const UintR &requestInfo) {
  return (requestInfo >> SCAN_EXTENDED_CONF_SHIFT) & 1;
}

inline void ScanTabReq::setExtendedConf(UintR &requestInfo, Uint32 flag) {
  ASSERT_BOOL(flag, "ScanTabReq::setExtendedConf");
  requestInfo &= ~(Uint32(1) << SCAN_EXTENDED_CONF_SHIFT);
  requestInfo |= (flag << SCAN_EXTENDED_CONF_SHIFT);
}

/**
 * MULTI_FRAG flag can currently only be used together
 * with ViaSPJ flag.
 */
inline UintR ScanTabReq::getMultiFragFlag(const UintR &requestInfo) {
  return (requestInfo >> SCAN_MULTI_FRAG_SHIFT) & 1;
}

inline void ScanTabReq::setMultiFragFlag(UintR &requestInfo, Uint32 flag) {
  ASSERT_BOOL(flag, "ScanTabReq::setMultiFragFlag");
  requestInfo = (requestInfo & ~(1 << SCAN_MULTI_FRAG_SHIFT)) |
                (flag << SCAN_MULTI_FRAG_SHIFT);
}

/*
 * TTL related
 */
inline
UintR
ScanTabReq::getTTLIgnoreFlag(const UintR & requestInfo) {
  return (requestInfo >> SCAN_TTL_IGNORE_SHIFT) & 1;
}

inline
void
ScanTabReq::setTTLIgnoreFlag(UintR & requestInfo, Uint32 flag) {
  ASSERT_BOOL(flag, "ScanTabReq::setTTLIgnoreFlag");
  requestInfo= (requestInfo & ~(1 << SCAN_TTL_IGNORE_SHIFT)) |
               (flag << SCAN_TTL_IGNORE_SHIFT);
}
inline
UintR
ScanTabReq::getTTLOnlyExpiredFlag(const UintR & requestInfo) {
  return (requestInfo >> SCAN_TTL_ONLY_EXPIRED_SHIFT) & 1;
}

inline
void
ScanTabReq::setTTLOnlyExpiredFlag(UintR & requestInfo, Uint32 flag) {
  ASSERT_BOOL(flag, "ScanTabReq::setTTLOnlyExpiredFlag");
  requestInfo= (requestInfo & ~(1 << SCAN_TTL_ONLY_EXPIRED_SHIFT)) |
               (flag << SCAN_TTL_ONLY_EXPIRED_SHIFT);
}

inline
Uint32
ScanTabReq::getUserIdFlag(const UintR & requestInfo) {
  return (requestInfo >> SCAN_USER_ID_SHIFT) & 1;
}

inline
UintR
ScanTabReq::getRingBufferShowMetaFlag(const UintR & requestInfo) {
  return (requestInfo >> SCAN_RING_BUFFER_SHOW_META_SHIFT) & 1;
}

inline
void
ScanTabReq::setUserIdFlag(UintR & requestInfo, Uint32 flag) {
  ASSERT_BOOL(flag, "ScanTabReq::setUserIdFlag");
  requestInfo= (requestInfo & ~(1 << SCAN_USER_ID_SHIFT)) |
               (flag << SCAN_USER_ID_SHIFT);
}

inline Uint8 ScanTabReq::getJoinAggFlag(const UintR &requestInfo) {
  return (Uint8)((requestInfo >> SCAN_JOIN_AGG_SHIFT) & 1);
}

inline void ScanTabReq::setJoinAggFlag(UintR &requestInfo, Uint32 val) {
  ASSERT_BOOL(val, "ScanTabReq::setJoinAggFlag");
  requestInfo = (requestInfo & ~(Uint32(1) << SCAN_JOIN_AGG_SHIFT)) |
                (val << SCAN_JOIN_AGG_SHIFT);
}

inline Uint32 ScanTabReq::getFragsPerWorker(const UintR &storedProcId) {
  return Uint32(1) << ((storedProcId >> SCAN_FRAGS_PER_WORKER_SHIFT) &
                       SCAN_FRAGS_PER_WORKER_MASK);
}

inline void ScanTabReq::setFragsPerWorker(UintR &storedProcId, Uint32 frags) {
  assert(frags > 0 && (frags & (frags - 1)) == 0);  // power of two
  Uint32 log2frags = 0;
  while ((Uint32(1) << log2frags) < frags) log2frags++;
  ASSERT_MAX(log2frags, SCAN_FRAGS_PER_WORKER_MASK,
             "ScanTabReq::setFragsPerWorker");
  storedProcId =
      (storedProcId &
       ~(Uint32(SCAN_FRAGS_PER_WORKER_MASK) << SCAN_FRAGS_PER_WORKER_SHIFT)) |
      (log2frags << SCAN_FRAGS_PER_WORKER_SHIFT);
}

inline Uint32 ScanTabReq::getParallelScansFlag(const UintR &storedProcId) {
  return (storedProcId >> SCAN_PARALLEL_SCANS_FLAG_SHIFT) & 1;
}

inline void ScanTabReq::setParallelScansFlag(UintR &storedProcId,
                                             Uint32 flag) {
  ASSERT_BOOL(flag, "ScanTabReq::setParallelScansFlag");
  storedProcId =
      (storedProcId & ~(Uint32(1) << SCAN_PARALLEL_SCANS_FLAG_SHIFT)) |
      (flag << SCAN_PARALLEL_SCANS_FLAG_SHIFT);
}

inline Uint32 ScanTabReq::getParallelScansPos(const UintR &requestInfo) {
  if (getJoinAggFlag(requestInfo)) {
    return StaticLength + 5;  // after scanParallelism
  }
  if (getUserIdFlag(requestInfo)) {
    return StaticLength + 4;  // after userId and userIdVersion
  }
  if (getTTLOnlyExpiredFlag(requestInfo)) {
    return StaticLength + 2;  // after ttlPurgeWindowSize
  }
  if (getDistributionKeyFlag(requestInfo)) {
    return StaticLength + 1;  // after distributionKey
  }
  return StaticLength;
}

inline Uint32 ScanTabReq::makeParallelScans(Uint32 scans, bool requestsFixed) {
  if (scans > MaxParallelScans) {
    scans = MaxParallelScans;
  }
  return (scans & SCAN_PARALLEL_SCANS_NUMBER_MASK) |
         ((requestsFixed ? Uint32(1) : Uint32(0))
          << SCAN_PARALLEL_SCANS_REQUESTS_FIXED_SHIFT);
}

inline Uint32 ScanTabReq::getParallelScansNumber(Uint32 parallelScans) {
  return parallelScans & SCAN_PARALLEL_SCANS_NUMBER_MASK;
}

inline bool ScanTabReq::getParallelScansRequestsFixed(Uint32 parallelScans) {
  return ((parallelScans >> SCAN_PARALLEL_SCANS_REQUESTS_FIXED_SHIFT) & 1) !=
         0;
}

inline void
ScanTabReq::setRingBufferShowMetaFlag(UintR & requestInfo, Uint32 flag) {
  ASSERT_BOOL(flag, "ScanTabReq::setRingBufferShowMetaFlag");
  requestInfo= (requestInfo & ~(1 << SCAN_RING_BUFFER_SHOW_META_SHIFT)) |
               (flag << SCAN_RING_BUFFER_SHOW_META_SHIFT);
}

/**
 *
 * SENDER:  Dbtc
 * RECIVER: API
 */
class ScanTabConf {
  /**
   * Reciver(s)
   */
  friend class NdbTransaction;  // Reciver

  /**
   * Sender(s)
   */
  friend class Dbtc;

  /**
   * For printing
   */
  friend bool printSCANTABCONF(FILE *output, const Uint32 *theData, Uint32 len,
                               Uint16 receiverBlockNo);

 public:
  /**
   * Length of signal
   */
  static constexpr Uint32 SignalLength = 4;
  static constexpr Uint32 EndOfData = (1 << 31);

 private:
  // Type definitions

  /**
   * DATA VARIABLES
   */
  UintR apiConnectPtr;  // DATA 0
  UintR requestInfo;    // DATA 1
  UintR transId1;       // DATA 2
  UintR transId2;       // DATA 3

  struct OpData {
    Uint32 apiPtrI;
    /*
      tcPtrI is the scan fragment record pointer, used in SCAN_NEXTREQ to
      acknowledge the reception of the batch of rows from a fragment scan.
      If RNIL, this means that this particular fragment is done scanning.
    */
    Uint32 tcPtrI;

    Uint32 rows;
    Uint32 len;
  };

  /** for 3 word conf */
  static Uint32 getLength(Uint32 opDataInfo) { return opDataInfo >> 10; }
  static Uint32 getRows(Uint32 opDataInfo) { return opDataInfo & 1023; }

  static const Uint32 OLD_MAX_BATCH_SIZE = 1023;
};

/**
 * request info
 *
 o = received operations        - 8  Bits -> Max 255 (Bit 0-7)
 e = end of data                - 1  bit (31)

           1111111111222222222233
 01234567890123456789012345678901
 oooooooo                       e
*/

#define OPERATIONS_SHIFT (0)
#define OPERATIONS_MASK (0xFF)

#define STATUS_SHIFT (8)
#define STATUS_MASK (0xFF)

/**
 *
 * SENDER:  Dbtc
 * RECIVER: API
 */
class ScanTabRef {
  /**
   * Reciver(s)
   */
  friend class NdbTransaction;  // Reciver

  /**
   * Sender(s)
   */
  friend class Dbtc;

  /**
   * For printing
   */
  friend bool printSCANTABREF(FILE *output, const Uint32 *theData, Uint32 len,
                              Uint16 receiverBlockNo);

 public:
  /**
   * Length of signal
   */
  static constexpr Uint32 SignalLength = 5;

 private:
  // Type definitions

  /**
   * DATA VARIABLES
   */
  UintR apiConnectPtr;  // DATA 0
  UintR transId1;       // DATA 1
  UintR transId2;       // DATA 2
  UintR errorCode;      // DATA 3
  UintR closeNeeded;    // DATA 4
};

/*
  SENDER:  API
  RECIVER: Dbtc

  This signal is sent by API to acknowledge the reception of batches of rows
  from one or more fragment scans, and to request the fetching of the next
  batches of rows.

  Any locks held by the transaction on rows in the previously fetched batches
  are released (unless explicitly transferred to this or another transaction in
  a TCKEYREQ signal with TakeOverScanFlag set).

  The fragment scan batches to acknowledge are identified by the tcPtrI words
  in the list of struct OpData received in ScanTabConf (scan fragment record
  pointer).

  The list of scan fragment record pointers is sent as an array of words,
  inline in the signal if <= 21 words, else as the first section in a long
  signal.
 */
class ScanNextReq {
  /**
   * Reciver(s)
   */
  friend class Dbtc;  // Reciver

  /**
   * Sender(s)
   */
  friend class NdbScanOperation;
  friend class NdbQueryImpl;

  /**
   * For printing
   */
  friend bool printSCANNEXTREQ(FILE *output, const Uint32 *theData, Uint32 len,
                               Uint16 receiverBlockNo);

 public:
  /**
   * Length of signal
   */
  static constexpr Uint32 SignalLength = 4;

  /**
   * Section carrying receiverIds if num receivers > 21
   */
  static constexpr Uint32 ReceiverIdsSectionNum = 0;

 private:
  // Type definitions

  /**
   * DATA VARIABLES
   */
  UintR apiConnectPtr;  // DATA 0
  UintR stopScan;       // DATA 1
  UintR transId1;       // DATA 2
  UintR transId2;       // DATA 3

  // stopScan = 1, stop this scan
  // stopScan bit 1 = 1, sent from queue

  /*
    After this data comes the list of scan fragment record pointers for the
    fragment scans to acknowledge, if they fit within the 25 words available
    in the signal (else they are sent in the first long signal section).
  */
};

#undef JAM_FILE_ID

#endif
