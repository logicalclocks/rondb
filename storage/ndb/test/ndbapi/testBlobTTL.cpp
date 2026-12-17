/*
 * Copyright (c) 2026, 2026, Hopsworks and/or its affiliates.
 * This program is free software; you can redistribute it and/or modify
 * it under the terms of the GNU General Public License, version 2.0,
 * as published by the Free Software Foundation.

 * This program is also distributed with certain software (including
 * but not limited to OpenSSL) that is licensed under separate terms,
 * as designated in a particular file or component or in included license
 * documentation.  The authors of MySQL hereby grant you an additional
 * permission to link the program and your derivative works with the
 * separately licensed software that they have included with MySQL.

 * This program is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 * GNU General Public License, version 2.0, for more details.

 * You should have received a copy of the GNU General Public License
 * along with this program; if not, write to the Free Software
 * Foundation, Inc., 51 Franklin St, Fifth Floor, Boston, MA 02110-1301  USA
 */

/*
 * Blob tests on TTL tables through the NDB API.
 *
 * RecAttrInsertOverExpired: an insert on a TTL table can land on an
 * expired row that is not purged yet; the kernel then runs it as an update
 * and keeps the columns the insert does not set. An NdbRecAttr insert that
 * takes a blob handle but sets no value must leave the blob NULL, with no
 * part rows: its head must not keep the expired value's length while the
 * part probe deletes the parts behind it.
 *
 * RollbackUnsentInsert: a rollback sends nothing more. An insert that was
 * defined and never executed is dropped by execute(Rollback), with its blob
 * work. Sent NoCommit first, it would fail on the live row with the same
 * key, and the rollback would fail with it.
 *
 * RecordInsertNoBlobColumn, RecordInsertBlobMaskedOut: an NdbRecord insert
 * that leaves the blob column out, of the record or of the mask, over an
 * expired multi-part row, must leave the blob NULL with no part rows. The
 * new row must not read back the expired value.
 *
 * AlterTtlWaitLcp...: not a blob test, but one that needs the NDB API. An
 * alterTable() that adds a column and changes the TTL in one request must
 * change the TTL in DBLQH too when its commit has to wait for an LCP of the
 * table (Dblqh::handleLCPSurfacing). mysqld never sends such a request: it
 * adds a column in place only when the statement changes nothing else. The
 * steps are test cases of their own, since the MTR test
 * ndb_ttl.ttl_alter_wait_lcp holds the LCP at the table between them and
 * checks that the commit waited.
 */

#include <NDBT.hpp>
#include <NDBT_Test.hpp>
#include <NdbRestarter.hpp>
#include <NdbSleep.h>
#include <ndb_limits.h>
#include <time.h>

static const char *const TabName = "T_BLOB_TTL";
static const Uint32 TtlSec = 2;
static const Uint32 TtlColNo = 1;
static const Uint32 InlineSize = 256;
static const Uint32 PartSize = 2000;
static const Uint32 NumParts = 5;
static const Uint32 BlobLen = InlineSize + NumParts * PartSize;
static const Uint32 Key = 1;
/* Expiry wait: 40 polls of 500 ms, well past TtlSec. */
static const int ExpiryPolls = 40;

#define CHK(b)                                                         \
  if (!(b)) {                                                          \
    g_err << "ERR: " << #b << " failed at line " << __LINE__ << endl; \
    return NDBT_FAILED;                                                \
  }

#define CHK_NDB(b, obj)                                                 \
  if (!(b)) {                                                           \
    g_err << "ERR: " << #b << " failed at line " << __LINE__ << ": "    \
          << (obj)->getNdbError() << endl;                              \
    return NDBT_FAILED;                                                 \
  }

/*
 * Close the transaction, and release the record, on every way out of a
 * function: CHK and CHK_NDB return from the middle of it.
 */
class TransGuard {
 public:
  TransGuard(Ndb *ndb, NdbTransaction *trans) : m_ndb(ndb), m_trans(trans) {}
  ~TransGuard() {
    if (m_trans != nullptr) m_ndb->closeTransaction(m_trans);
  }
  TransGuard(const TransGuard &) = delete;
  TransGuard &operator=(const TransGuard &) = delete;

 private:
  Ndb *m_ndb;
  NdbTransaction *m_trans;
};

class RecordGuard {
 public:
  RecordGuard(NdbDictionary::Dictionary *dict, NdbRecord *rec)
      : m_dict(dict), m_rec(rec) {}
  ~RecordGuard() {
    if (m_rec != nullptr) m_dict->releaseRecord(m_rec);
  }
  RecordGuard(const RecordGuard &) = delete;
  RecordGuard &operator=(const RecordGuard &) = delete;

 private:
  NdbDictionary::Dictionary *m_dict;
  NdbRecord *m_rec;
};

/* TIMESTAMP2 with precision 0: UTC epoch seconds, 4 bytes, big-endian. */
static void packTimestamp2(unsigned char *buf, Uint32 sec) {
  buf[0] = (unsigned char)(sec >> 24);
  buf[1] = (unsigned char)(sec >> 16);
  buf[2] = (unsigned char)(sec >> 8);
  buf[3] = (unsigned char)sec;
}

int runCreateTable(NDBT_Context *ctx, NDBT_Step *step) {
  Ndb *ndb = GETNDB(step);
  NdbDictionary::Dictionary *dict = ndb->getDictionary();
  if (dict->getTable(TabName) != nullptr) {
    CHK_NDB(dict->dropTable(TabName) == 0, dict);
  }

  NdbDictionary::Table tab(TabName);
  {
    NdbDictionary::Column col("id");
    col.setType(NdbDictionary::Column::Unsigned);
    col.setPrimaryKey(true);
    tab.addColumn(col);
  }
  {
    NdbDictionary::Column col("ttl");
    col.setType(NdbDictionary::Column::Timestamp2);
    col.setPrecision(0);
    col.setNullable(false);
    tab.addColumn(col);
  }
  {
    NdbDictionary::Column col("v");
    col.setType(NdbDictionary::Column::Text);
    col.setNullable(true);
    col.setInlineSize(InlineSize);
    col.setPartSize(PartSize);
    col.setStripeSize(0);
    tab.addColumn(col);
  }
  tab.setTTLSec(TtlSec);
  tab.setTTLColumnNo(TtlColNo);
  CHK_NDB(dict->createTable(tab) == 0, dict);
  return NDBT_OK;
}

int runDropTable(NDBT_Context *ctx, NDBT_Step *step) {
  NdbDictionary::Dictionary *dict = GETNDB(step)->getDictionary();
  if (dict->getTable(TabName) != nullptr) {
    CHK_NDB(dict->dropTable(TabName) == 0, dict);
  }
  return NDBT_OK;
}

/* Insert the key with a value of BlobLen bytes through NdbRecord. */
static int insertNdbRecord(Ndb *ndb, const NdbDictionary::Table *tab,
                           const char *value) {
  NdbDictionary::Dictionary *dict = ndb->getDictionary();
  const Uint32 idOffset = 0;
  const Uint32 ttlOffset = 4;
  const Uint32 blobOffset = 8;
  const Uint32 blobNullOffset = blobOffset + sizeof(NdbBlob *);

  NdbDictionary::RecordSpecification spec[3];
  memset(spec, 0, sizeof(spec));
  spec[0].column = tab->getColumn("id");
  spec[0].offset = idOffset;
  spec[1].column = tab->getColumn("ttl");
  spec[1].offset = ttlOffset;
  spec[2].column = tab->getColumn("v");
  spec[2].offset = blobOffset;
  spec[2].nullbit_byte_offset = blobNullOffset;
  spec[2].nullbit_bit_in_byte = 0;
  NdbRecord *rec = dict->createRecord(tab, spec, 3, sizeof(spec[0]));
  CHK_NDB(rec != nullptr, dict);
  /* Declared before the transaction guard: released after the close */
  RecordGuard recGuard(dict, rec);

  Uint64 rowBuf[4];
  char *row = reinterpret_cast<char *>(rowBuf);
  memset(rowBuf, 0, sizeof(rowBuf));
  memcpy(row + idOffset, &Key, sizeof(Key));
  packTimestamp2(reinterpret_cast<unsigned char *>(row + ttlOffset),
                 Uint32(time(nullptr)));

  NdbTransaction *trans = ndb->startTransaction();
  CHK_NDB(trans != nullptr, ndb);
  TransGuard transGuard(ndb, trans);
  const NdbOperation *op = trans->insertTuple(rec, row);
  CHK_NDB(op != nullptr, trans);
  NdbBlob *bh = op->getBlobHandle("v");
  CHK_NDB(bh != nullptr, op);
  CHK_NDB(bh->setValue(value, BlobLen) == 0, bh);
  CHK_NDB(trans->execute(NdbTransaction::Commit) == 0, trans);
  return NDBT_OK;
}

/*
 * Define an insert of the key through NdbRecAttr, without executing it:
 * take the blob handle, set no value.
 */
static int defineRecAttrInsertNoBlobValue(NdbTransaction *trans,
                                          const NdbDictionary::Table *tab) {
  /*
   * An hour ahead: written with the current second, the row would expire
   * again 1-2 s later and the read-back after this insert could get 626.
   */
  unsigned char ttl[4];
  packTimestamp2(ttl, Uint32(time(nullptr)) + 3600);

  NdbOperation *op = trans->getNdbOperation(tab);
  CHK_NDB(op != nullptr, trans);
  CHK_NDB(op->insertTuple() == 0, op);
  CHK_NDB(op->equal("id", Key) == 0, op);
  CHK_NDB(op->setValue("ttl", reinterpret_cast<const char *>(ttl)) == 0, op);
  NdbBlob *bh = op->getBlobHandle("v");
  CHK_NDB(bh != nullptr, op);
  return NDBT_OK;
}

/* Insert the key through NdbRecAttr: take the blob handle, set no value. */
static int insertRecAttrNoBlobValue(Ndb *ndb,
                                    const NdbDictionary::Table *tab) {
  NdbTransaction *trans = ndb->startTransaction();
  CHK_NDB(trans != nullptr, ndb);
  TransGuard transGuard(ndb, trans);
  CHK(defineRecAttrInsertNoBlobValue(trans, tab) == NDBT_OK);
  CHK_NDB(trans->execute(NdbTransaction::Commit) == 0, trans);
  return NDBT_OK;
}

/* Read the key without TTL bypass: error code 0 (live) or 626 (expired). */
static int readKeyError(Ndb *ndb, const NdbDictionary::Table *tab,
                        int &errCode) {
  NdbTransaction *trans = ndb->startTransaction();
  CHK_NDB(trans != nullptr, ndb);
  TransGuard transGuard(ndb, trans);
  NdbOperation *op = trans->getNdbOperation(tab);
  CHK_NDB(op != nullptr, trans);
  CHK_NDB(op->readTuple(NdbOperation::LM_CommittedRead) == 0, op);
  CHK_NDB(op->equal("id", Key) == 0, op);
  CHK_NDB(op->getValue("id") != nullptr, op);
  trans->execute(NdbTransaction::Commit);
  errCode = trans->getNdbError().code;
  return NDBT_OK;
}

/* Count the rows in the part table of column v. Parts carry no TTL. */
static int countParts(Ndb *ndb, const NdbDictionary::Table *tab,
                      Uint32 &count) {
  NdbDictionary::Dictionary *dict = ndb->getDictionary();
  const NdbDictionary::Table *partTab = dict->getBlobTable(tab, "v");
  CHK_NDB(partTab != nullptr, dict);

  NdbTransaction *trans = ndb->startTransaction();
  CHK_NDB(trans != nullptr, ndb);
  TransGuard transGuard(ndb, trans);
  NdbScanOperation *sop = trans->getNdbScanOperation(partTab);
  CHK_NDB(sop != nullptr, trans);
  CHK_NDB(sop->readTuples(NdbOperation::LM_CommittedRead) == 0, sop);
  CHK_NDB(sop->getValue("NDB$PART") != nullptr, sop);
  CHK_NDB(trans->execute(NdbTransaction::NoCommit) == 0, trans);
  count = 0;
  int rc;
  while ((rc = sop->nextResult(true)) == 0) count++;
  CHK_NDB(rc == 1, sop);
  return NDBT_OK;
}

/*
 * Read the key with its blob handle and fail unless the blob is NULL. what
 * names the insert that wrote the row.
 */
static int checkBlobIsNull(Ndb *ndb, const NdbDictionary::Table *tab,
                           const char *what) {
  NdbTransaction *trans = ndb->startTransaction();
  CHK_NDB(trans != nullptr, ndb);
  TransGuard transGuard(ndb, trans);
  NdbOperation *op = trans->getNdbOperation(tab);
  CHK_NDB(op != nullptr, trans);
  CHK_NDB(op->readTuple(NdbOperation::LM_Read) == 0, op);
  CHK_NDB(op->equal("id", Key) == 0, op);
  NdbBlob *bh = op->getBlobHandle("v");
  CHK_NDB(bh != nullptr, op);
  CHK_NDB(trans->execute(NdbTransaction::NoCommit) == 0, trans);
  int isNull = -1;
  CHK_NDB(bh->getNull(isNull) == 0, bh);
  if (isNull != 1) {
    Uint64 len = 0;
    CHK_NDB(bh->getLength(len) == 0, bh);
    g_err << "Blob not NULL after " << what << ", length " << len << endl;
    char *buf = new char[len + 1];
    Uint32 bytes = Uint32(len);
    const int readRes = bh->readData(buf, bytes);
    delete[] buf;
    if (readRes != 0) {
      g_err << "Reading it fails: " << bh->getNdbError() << endl;
    }
    return NDBT_FAILED;
  }
  CHK_NDB(trans->execute(NdbTransaction::Commit) == 0, trans);
  return NDBT_OK;
}

/*
 * Insert the key with a 5-part value and wait until the row is expired
 * while its parts remain: the row an insert of the same key then lands on.
 */
static int insertAndWaitExpired(Ndb *ndb, const NdbDictionary::Table *tab) {
  char *value = new char[BlobLen];
  memset(value, 'a', BlobLen);
  const int insertRes = insertNdbRecord(ndb, tab, value);
  delete[] value;
  CHK(insertRes == NDBT_OK);

  Uint32 parts = 0;
  CHK(countParts(ndb, tab, parts) == NDBT_OK);
  g_info << "Part rows after the NdbRecord insert: " << parts << endl;
  CHK(parts == NumParts);

  int errCode = 0;
  int poll = 0;
  for (; poll < ExpiryPolls; poll++) {
    CHK(readKeyError(ndb, tab, errCode) == NDBT_OK);
    if (errCode == 626) break;
    CHK(errCode == 0);
    NdbSleep_MilliSleep(500);
  }
  CHK(poll < ExpiryPolls);

  /* The expired row must still be there for the insert to land on it. */
  CHK(countParts(ndb, tab, parts) == NDBT_OK);
  if (parts != NumParts) {
    g_err << "Expired row purged before the insert (" << parts
          << " part rows): nothing to check" << endl;
    return NDBT_FAILED;
  }
  return NDBT_OK;
}

int runRecAttrInsertOverExpired(NDBT_Context *ctx, NDBT_Step *step) {
  Ndb *ndb = GETNDB(step);
  const NdbDictionary::Table *tab = ndb->getDictionary()->getTable(TabName);
  CHK_NDB(tab != nullptr, ndb->getDictionary());
  CHK(tab->isTTLEnabled());

  CHK(insertAndWaitExpired(ndb, tab) == NDBT_OK);

  CHK(insertRecAttrNoBlobValue(ndb, tab) == NDBT_OK);
  CHK(checkBlobIsNull(ndb, tab, "an insert that set no value") == NDBT_OK);

  Uint32 parts = 0;
  CHK(countParts(ndb, tab, parts) == NDBT_OK);
  g_info << "Part rows after the NdbRecAttr insert: " << parts << endl;
  CHK(parts == 0);
  return NDBT_OK;
}

/*
 * Insert the key through NdbRecord and leave the blob column out: out of
 * the record, or in the record and out of the mask.
 */
static int insertNdbRecordBlobLeftOut(Ndb *ndb,
                                      const NdbDictionary::Table *tab,
                                      bool blobInRecord) {
  NdbDictionary::Dictionary *dict = ndb->getDictionary();
  const Uint32 idOffset = 0;
  const Uint32 ttlOffset = 4;
  const Uint32 blobOffset = 8;
  const Uint32 blobNullOffset = blobOffset + sizeof(NdbBlob *);

  NdbDictionary::RecordSpecification spec[3];
  memset(spec, 0, sizeof(spec));
  spec[0].column = tab->getColumn("id");
  spec[0].offset = idOffset;
  spec[1].column = tab->getColumn("ttl");
  spec[1].offset = ttlOffset;
  spec[2].column = tab->getColumn("v");
  spec[2].offset = blobOffset;
  spec[2].nullbit_byte_offset = blobNullOffset;
  spec[2].nullbit_bit_in_byte = 0;
  NdbRecord *rec =
      dict->createRecord(tab, spec, blobInRecord ? 3 : 2, sizeof(spec[0]));
  CHK_NDB(rec != nullptr, dict);
  /* Declared before the transaction guard: released after the close */
  RecordGuard recGuard(dict, rec);

  Uint64 rowBuf[4];
  char *row = reinterpret_cast<char *>(rowBuf);
  memset(rowBuf, 0, sizeof(rowBuf));
  memcpy(row + idOffset, &Key, sizeof(Key));
  /* An hour ahead, so that the read-back cannot find the row expired. */
  packTimestamp2(reinterpret_cast<unsigned char *>(row + ttlOffset),
                 Uint32(time(nullptr)) + 3600);

  /* One bit per column id: id is 0, ttl is 1, v is 2 and stays out. */
  const unsigned char mask[1] = {0x03};

  NdbTransaction *trans = ndb->startTransaction();
  CHK_NDB(trans != nullptr, ndb);
  TransGuard transGuard(ndb, trans);
  const NdbOperation *op = trans->insertTuple(rec, row, mask);
  CHK_NDB(op != nullptr, trans);
  CHK_NDB(trans->execute(NdbTransaction::Commit) == 0, trans);
  return NDBT_OK;
}

int runRecordInsertBlobLeftOut(NDBT_Context *ctx, NDBT_Step *step) {
  Ndb *ndb = GETNDB(step);
  const NdbDictionary::Table *tab = ndb->getDictionary()->getTable(TabName);
  CHK_NDB(tab != nullptr, ndb->getDictionary());
  CHK(tab->isTTLEnabled());
  const bool blobInRecord = (ctx->getProperty("BlobInRecord", Uint32(0)) != 0);

  CHK(insertAndWaitExpired(ndb, tab) == NDBT_OK);

  CHK(insertNdbRecordBlobLeftOut(ndb, tab, blobInRecord) == NDBT_OK);
  CHK(checkBlobIsNull(ndb, tab,
                      "an NdbRecord insert that left the blob column out") ==
      NDBT_OK);

  Uint32 parts = 0;
  CHK(countParts(ndb, tab, parts) == NDBT_OK);
  g_info << "Part rows after the NdbRecord insert without the blob column: "
         << parts << endl;
  CHK(parts == 0);
  return NDBT_OK;
}

int runRollbackUnsentInsert(NDBT_Context *ctx, NDBT_Step *step) {
  Ndb *ndb = GETNDB(step);
  const NdbDictionary::Table *tab = ndb->getDictionary()->getTable(TabName);
  CHK_NDB(tab != nullptr, ndb->getDictionary());
  CHK(tab->isTTLEnabled());

  /* A live row with the key: its ttl is an hour ahead. */
  CHK(insertRecAttrNoBlobValue(ndb, tab) == NDBT_OK);

  /*
   * Once on a transaction the data nodes have not seen, once on one that a
   * locking read has started there.
   */
  for (int started = 0; started < 2; started++) {
    NdbTransaction *trans = ndb->startTransaction();
    CHK_NDB(trans != nullptr, ndb);
    TransGuard transGuard(ndb, trans);
    if (started == 1) {
      NdbOperation *rop = trans->getNdbOperation(tab);
      CHK_NDB(rop != nullptr, trans);
      CHK_NDB(rop->readTuple(NdbOperation::LM_Read) == 0, rop);
      CHK_NDB(rop->equal("id", Key) == 0, rop);
      CHK_NDB(rop->getValue("id") != nullptr, rop);
      CHK_NDB(trans->execute(NdbTransaction::NoCommit) == 0, trans);
    }
    CHK(defineRecAttrInsertNoBlobValue(trans, tab) == NDBT_OK);
    if (trans->execute(NdbTransaction::Rollback) != 0) {
      g_err << "Rollback of an insert that was never executed fails on a "
            << (started == 1 ? "started" : "new")
            << " transaction: " << trans->getNdbError() << endl;
      return NDBT_FAILED;
    }
  }
  return NDBT_OK;
}

/*
 * AlterTtlWaitLcp...
 *
 * Two tables of LcpRows rows in the database "test", which every MySQL
 * Server has: T_TTL_LCP_ON starts without TTL and gets one, T_TTL_LCP_OFF
 * starts with TTL and loses it. Each alterTable() also adds a column: only
 * the commit of an alter that adds a column can wait for an LCP.
 */
static const char *const LcpDbName = "test";
static const char *const LcpTabOn = "T_TTL_LCP_ON";
static const char *const LcpTabOff = "T_TTL_LCP_OFF";
static const Uint32 LcpRows = 40;
static const Uint32 LcpTtlSec = 3600;
static const Uint32 LcpTtlColNo = 1;
static const Uint32 DaySec = 86400;

static int createLcpTable(NdbDictionary::Dictionary *dict, const char *name,
                          bool ttl) {
  if (dict->getTable(name) != nullptr) {
    CHK_NDB(dict->dropTable(name) == 0, dict);
  }

  NdbDictionary::Table tab(name);
  /* A column can only be added online to a table that has a var part. */
  tab.setForceVarPart(true);
  {
    NdbDictionary::Column col("id");
    col.setType(NdbDictionary::Column::Unsigned);
    col.setPrimaryKey(true);
    tab.addColumn(col);
  }
  {
    NdbDictionary::Column col("ttl");
    col.setType(NdbDictionary::Column::Timestamp2);
    col.setPrecision(0);
    col.setNullable(false);
    tab.addColumn(col);
  }
  {
    NdbDictionary::Column col("v");
    col.setType(NdbDictionary::Column::Unsigned);
    col.setNullable(false);
    tab.addColumn(col);
  }
  if (ttl) {
    tab.setTTLSec(LcpTtlSec);
    tab.setTTLColumnNo(LcpTtlColNo);
  }
  CHK_NDB(dict->createTable(tab) == 0, dict);
  return NDBT_OK;
}

/* Insert one row. errCode is 0, or the error the transaction got. */
static int insertLcpRow(Ndb *ndb, const NdbDictionary::Table *tab, Uint32 id,
                        Uint32 ttlSec, Uint32 v, int &errCode) {
  unsigned char ttl[4];
  packTimestamp2(ttl, ttlSec);

  NdbTransaction *trans = ndb->startTransaction();
  CHK_NDB(trans != nullptr, ndb);
  TransGuard transGuard(ndb, trans);
  NdbOperation *op = trans->getNdbOperation(tab);
  CHK_NDB(op != nullptr, trans);
  CHK_NDB(op->insertTuple() == 0, op);
  CHK_NDB(op->equal("id", id) == 0, op);
  CHK_NDB(op->setValue("ttl", reinterpret_cast<const char *>(ttl)) == 0, op);
  CHK_NDB(op->setValue("v", v) == 0, op);
  trans->execute(NdbTransaction::Commit);
  errCode = trans->getNdbError().code;
  return NDBT_OK;
}

/*
 * Read column v of one row without TTL bypass. errCode is 0, or 626 for a
 * row that is not there or has expired.
 */
static int readLcpRow(Ndb *ndb, const NdbDictionary::Table *tab, Uint32 id,
                      Uint32 &v, int &errCode) {
  NdbTransaction *trans = ndb->startTransaction();
  CHK_NDB(trans != nullptr, ndb);
  TransGuard transGuard(ndb, trans);
  NdbOperation *op = trans->getNdbOperation(tab);
  CHK_NDB(op != nullptr, trans);
  CHK_NDB(op->readTuple(NdbOperation::LM_CommittedRead) == 0, op);
  CHK_NDB(op->equal("id", id) == 0, op);
  NdbRecAttr *ra = op->getValue("v");
  CHK_NDB(ra != nullptr, op);
  trans->execute(NdbTransaction::Commit);
  errCode = trans->getNdbError().code;
  if (errCode == 0) {
    v = ra->u_32_value();
  }
  return NDBT_OK;
}

/* LcpRows rows with v = 0 and the given time in the TTL column. */
static int loadLcpTable(Ndb *ndb, const char *name, Uint32 ttlSec) {
  const NdbDictionary::Table *tab = ndb->getDictionary()->getTable(name);
  CHK_NDB(tab != nullptr, ndb->getDictionary());
  for (Uint32 id = 0; id < LcpRows; id++) {
    int errCode = 0;
    CHK(insertLcpRow(ndb, tab, id, ttlSec, 0, errCode) == NDBT_OK);
    if (errCode != 0) {
      g_err << "Insert of row " << id << " into " << name
            << " fails with error " << errCode << endl;
      return NDBT_FAILED;
    }
  }
  return NDBT_OK;
}

/*
 * One alterTable() that adds a nullable dynamic column and sets the TTL of
 * the table (RNIL, RNIL for no TTL).
 */
static int alterAddColumnAndTtl(NdbDictionary::Dictionary *dict,
                                const char *name, Uint32 ttlSec,
                                Uint32 ttlColNo) {
  const NdbDictionary::Table *oldTab = dict->getTable(name);
  CHK_NDB(oldTab != nullptr, dict);
  NdbDictionary::Table newTab(*oldTab);
  {
    NdbDictionary::Column col("c");
    col.setType(NdbDictionary::Column::Unsigned);
    col.setNullable(true);
    col.setDynamic(true);
    col.setStorageType(NdbDictionary::Column::StorageTypeMemory);
    newTab.addColumn(col);
  }
  newTab.setTTLSec(ttlSec);
  newTab.setTTLColumnNo(ttlColNo);
  const int alterRes = dict->alterTable(*oldTab, newTab);
  /*
   * The MTR test set error insert 5115 to hold the LCP at the table. When
   * a test case ends, NDBT checks that no error insert is left in any block
   * of any data node (NDB_TAMPER 1) and a node that has one stops. The LQH
   * instances that resumed a waiting commit have cleared theirs, the other
   * blocks have not: clear it everywhere, also when the alter failed.
   */
  NdbRestarter restarter;
  const int clearRes = restarter.insertErrorInAllNodes(0);
  CHK_NDB(alterRes == 0, dict);
  CHK(clearRes == 0);
  dict->invalidateTable(name);
  return NDBT_OK;
}

int runLcpSetup(NDBT_Context *ctx, NDBT_Step *step) {
  Ndb *ndb = GETNDB(step);
  CHK_NDB(ndb->setDatabaseName(LcpDbName) == 0, ndb);
  NdbDictionary::Dictionary *dict = ndb->getDictionary();
  const Uint32 now = Uint32(time(nullptr));

  CHK(createLcpTable(dict, LcpTabOn, false) == NDBT_OK);
  CHK(createLcpTable(dict, LcpTabOff, true) == NDBT_OK);
  /* A day old: expired as soon as the table gets its TTL of an hour. */
  CHK(loadLcpTable(ndb, LcpTabOn, now - DaySec) == NDBT_OK);
  /* A day ahead: live for as long as the table has TTL. */
  CHK(loadLcpTable(ndb, LcpTabOff, now + DaySec) == NDBT_OK);
  return NDBT_OK;
}

int runLcpAlterOn(NDBT_Context *ctx, NDBT_Step *step) {
  Ndb *ndb = GETNDB(step);
  CHK_NDB(ndb->setDatabaseName(LcpDbName) == 0, ndb);
  return alterAddColumnAndTtl(ndb->getDictionary(), LcpTabOn, LcpTtlSec,
                              LcpTtlColNo);
}

int runLcpAlterOff(NDBT_Context *ctx, NDBT_Step *step) {
  Ndb *ndb = GETNDB(step);
  CHK_NDB(ndb->setDatabaseName(LcpDbName) == 0, ndb);
  return alterAddColumnAndTtl(ndb->getDictionary(), LcpTabOff, RNIL, RNIL);
}

/*
 * The table got its TTL: every row has expired, and an insert of each key
 * lands on an expired row and must work.
 */
int runLcpCheckOn(NDBT_Context *ctx, NDBT_Step *step) {
  Ndb *ndb = GETNDB(step);
  CHK_NDB(ndb->setDatabaseName(LcpDbName) == 0, ndb);
  const NdbDictionary::Table *tab = ndb->getDictionary()->getTable(LcpTabOn);
  CHK_NDB(tab != nullptr, ndb->getDictionary());
  CHK(tab->isTTLEnabled());
  CHK(tab->getNoOfColumns() == 4);
  const Uint32 now = Uint32(time(nullptr));

  for (Uint32 id = 0; id < LcpRows; id++) {
    Uint32 v = 0;
    int errCode = 0;
    CHK(readLcpRow(ndb, tab, id, v, errCode) == NDBT_OK);
    if (errCode != 626) {
      g_err << "Row " << id << " is a day old and the TTL is an hour, but "
            << "reading it gives error " << errCode << ", not 626" << endl;
      return NDBT_FAILED;
    }
  }

  Uint32 failed = 0;
  int firstErr = 0;
  for (Uint32 id = 0; id < LcpRows; id++) {
    int errCode = 0;
    CHK(insertLcpRow(ndb, tab, id, now + DaySec, 1, errCode) == NDBT_OK);
    if (errCode != 0) {
      if (failed == 0) firstErr = errCode;
      failed++;
    }
  }
  if (failed != 0) {
    g_err << failed << " of " << LcpRows << " inserts over an expired row "
          << "failed, the first with error " << firstErr << endl;
    return NDBT_FAILED;
  }

  for (Uint32 id = 0; id < LcpRows; id++) {
    Uint32 v = 0;
    int errCode = 0;
    CHK(readLcpRow(ndb, tab, id, v, errCode) == NDBT_OK);
    if (errCode != 0 || v != 1) {
      g_err << "Row " << id << " after the insert: error " << errCode
            << ", v = " << v << endl;
      return NDBT_FAILED;
    }
  }
  return NDBT_OK;
}

/*
 * The table lost its TTL: an insert of an existing key is a duplicate
 * (error 630) and leaves the row as it is.
 */
int runLcpCheckOff(NDBT_Context *ctx, NDBT_Step *step) {
  Ndb *ndb = GETNDB(step);
  CHK_NDB(ndb->setDatabaseName(LcpDbName) == 0, ndb);
  const NdbDictionary::Table *tab = ndb->getDictionary()->getTable(LcpTabOff);
  CHK_NDB(tab != nullptr, ndb->getDictionary());
  CHK(!tab->isTTLEnabled());
  CHK(tab->getNoOfColumns() == 4);
  const Uint32 now = Uint32(time(nullptr));
  int result = NDBT_OK;

  Uint32 notDuplicate = 0;
  int firstOther = 0;
  for (Uint32 id = 0; id < LcpRows; id++) {
    int errCode = 0;
    CHK(insertLcpRow(ndb, tab, id, now + DaySec, 1, errCode) == NDBT_OK);
    if (errCode != 630) {
      if (notDuplicate == 0) firstOther = errCode;
      notDuplicate++;
    }
  }
  if (notDuplicate != 0) {
    g_err << notDuplicate << " of " << LcpRows << " inserts of an existing "
          << "key did not fail with 630 (duplicate), the first got error "
          << firstOther << " (0: it succeeded)" << endl;
    result = NDBT_FAILED;
  }

  Uint32 replaced = 0;
  for (Uint32 id = 0; id < LcpRows; id++) {
    Uint32 v = 0;
    int errCode = 0;
    CHK(readLcpRow(ndb, tab, id, v, errCode) == NDBT_OK);
    if (errCode != 0) {
      g_err << "Row " << id << " cannot be read, error " << errCode << endl;
      return NDBT_FAILED;
    }
    if (v != 0) replaced++;
  }
  if (replaced != 0) {
    g_err << replaced << " of " << LcpRows << " rows were replaced by an "
          << "insert of an existing key" << endl;
    result = NDBT_FAILED;
  }
  return result;
}

int runLcpDrop(NDBT_Context *ctx, NDBT_Step *step) {
  Ndb *ndb = GETNDB(step);
  CHK_NDB(ndb->setDatabaseName(LcpDbName) == 0, ndb);
  NdbDictionary::Dictionary *dict = ndb->getDictionary();
  if (dict->getTable(LcpTabOn) != nullptr) {
    CHK_NDB(dict->dropTable(LcpTabOn) == 0, dict);
  }
  if (dict->getTable(LcpTabOff) != nullptr) {
    CHK_NDB(dict->dropTable(LcpTabOff) == 0, dict);
  }
  return NDBT_OK;
}

NDBT_TESTSUITE(testBlobTTL);
TESTCASE("RecAttrInsertOverExpired",
         "An NdbRecAttr insert that sets no blob value, over an expired "
         "multi-part row, leaves the blob NULL with no part rows") {
  INITIALIZER(runCreateTable);
  STEP(runRecAttrInsertOverExpired);
  FINALIZER(runDropTable);
}
TESTCASE("RollbackUnsentInsert",
         "A rollback drops an insert that was never executed, with its blob "
         "work, instead of sending it first") {
  INITIALIZER(runCreateTable);
  STEP(runRollbackUnsentInsert);
  FINALIZER(runDropTable);
}
TESTCASE("RecordInsertNoBlobColumn",
         "An NdbRecord insert whose record has no blob column, over an "
         "expired multi-part row, leaves the blob NULL with no part rows") {
  INITIALIZER(runCreateTable);
  STEP(runRecordInsertBlobLeftOut);
  FINALIZER(runDropTable);
}
TESTCASE("RecordInsertBlobMaskedOut",
         "An NdbRecord insert whose mask leaves the blob column out, over an "
         "expired multi-part row, leaves the blob NULL with no part rows") {
  TC_PROPERTY("BlobInRecord", Uint32(1));
  INITIALIZER(runCreateTable);
  STEP(runRecordInsertBlobLeftOut);
  FINALIZER(runDropTable);
}
TESTCASE("AlterTtlWaitLcpSetup",
         "Create and fill the two tables of the AlterTtlWaitLcp cases") {
  INITIALIZER(runLcpSetup);
}
TESTCASE("AlterTtlWaitLcpAlterOn",
         "One alterTable() that adds a column and turns TTL on") {
  INITIALIZER(runLcpAlterOn);
}
TESTCASE("AlterTtlWaitLcpCheckOn",
         "After AlterTtlWaitLcpAlterOn every row has expired and an insert "
         "over each of them works") {
  INITIALIZER(runLcpCheckOn);
}
TESTCASE("AlterTtlWaitLcpAlterOff",
         "One alterTable() that adds a column and turns TTL off") {
  INITIALIZER(runLcpAlterOff);
}
TESTCASE("AlterTtlWaitLcpCheckOff",
         "After AlterTtlWaitLcpAlterOff an insert of an existing key is a "
         "duplicate and leaves the row as it is") {
  INITIALIZER(runLcpCheckOff);
}
TESTCASE("AlterTtlWaitLcpDrop",
         "Drop the two tables of the AlterTtlWaitLcp cases") {
  INITIALIZER(runLcpDrop);
}
NDBT_TESTSUITE_END(testBlobTTL)

int main(int argc, const char **argv) {
  ndb_init();
  NDBT_TESTSUITE_INSTANCE(testBlobTTL);
  testBlobTTL.setCreateTable(false);
  testBlobTTL.setRunAllTables(true);
  testBlobTTL.setEnsureIndexStatTables(false);
  int res = testBlobTTL.execute(argc, argv);
  ndb_end(0);
  return res;
}
