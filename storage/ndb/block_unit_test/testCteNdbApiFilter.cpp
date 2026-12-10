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

/*
 * testCteNdbApiFilter — Integration test for WHERE-clause filters on
 *                       pushdown CTE queries via the NdbQueryBuilder API.
 *
 * Phase A (this file, tests 1-12) covers:
 *   - Tests 1-5: baseline filter tests on ordinary scan operations.
 *     These prove the refactor of DBTUP's interpreterNextLab (switch
 *     -> extracted InterpreterContext handlers) is healthy before any
 *     CTE-specific code runs.  If one of these fails, any later CTE
 *     test failure would be unrelated to CTE code.
 *   - Tests 6-12 (added in step A.6): filter semantics on CTE_LOOKUP_REQ
 *     via lookupCte() + NdbQueryOptions::setInterpretedCode().
 *   - Tests 30-31 (finding E-23): CTE group and CTE_LOOKUP keys longer
 *     than 4092 bytes fail the query with error 20023 and leave the data
 *     nodes running.  They need two data nodes and are skipped on one.
 *   - Test 32 (finding K-2): a filter on a scalar CTE scanned as the
 *     root, which keeps the one row or rejects it.
 *   - Test 33: an inline-type CHAR filter with charset 0 fails the query
 *     with error 1268 and leaves the data nodes running.
 *   - Test 34: a linked-vs-linked filter compares a CHAR(8) with a
 *     CHAR(12) CTE output, padded, and leaves the data nodes running.
 *   - Test 35: an inline-type filter whose column size and constant are
 *     not the length of the staged CHAR(8) key compares them padded; one
 *     that reads the key as a VARCHAR whose length byte runs past it
 *     fails with error 1268; the data nodes keep running.
 *   - Tests 36-38: a CTE_LOOKUP key that the CTE's VARCHAR or
 *     LONGVARCHAR GROUP BY type cannot hash or compare (its length
 *     prefix runs past the value) fails the query: DBLQH refuses it with
 *     1265, DBSPJ, when it hashes the key to choose the owner node, with
 *     20002; the data nodes keep running.
 *   - Test 39: a CTE with ORDER BY / LIMIT over a FLOAT or DOUBLE GROUP
 *     BY column that holds a NaN fails the query with 1869; the data
 *     nodes keep running.
 *   - Test 40 (RONDB-1124): the filter of a CTE scan reads the result of
 *     a CTE without GROUP BY as a linked column
 *     (NdbQueryOptions::setCteScanLinkedCte), in the main query and in a
 *     CTE body; a NULL result; the API's refusal without
 *     CTE_EXPORT_SCALAR; nothing left in DBTC or DBSPJ.
 *   - Test 41 (RONDB-1124): the filter of a CTE lookup reads a column of
 *     the scanned CTE above it as a linked projection, and compares it
 *     with a column of its own CTE: rows to the API and the lookup as
 *     aggregation leaf, one projection and two, a NULL on either side.
 *
 * Schema (created via MySQL):
 *   filter_src(pk INT PK, grp INT, val BIGINT, tag CHAR(8))
 *   cmp_len_src(pk INT PK, grp INT, t8 CHAR(8), t12 CHAR(12))  -- Test 34
 *   e23_g / e23_s / e23_w (id INT PK, v VARCHAR(6000) latin1)
 *   e23_n (id INT PK, v VARCHAR(4000) latin1)    -- Tests 30-31
 *   ck_src / ck_srow (pk INT PK, v VARCHAR(10) latin1,
 *                     lv VARCHAR(300) latin1)    -- Tests 36-38
 *   ck_probe (pk INT PK, good5 BINARY(5), bad5 BINARY(5),
 *             good6 BINARY(6), bad1 BINARY(1))   -- Tests 36-38
 *   ck_nan (pk INT PK, d DOUBLE, f FLOAT)        -- Test 39
 *   cvc_src (pk INT PK, grp INT, a BIGINT NULL, b BIGINT NULL)
 *   cvc_virtual (grp INT PK, total BIGINT NULL)  -- Test 41
 *
 * Test data (6 rows):
 *   (1, 1, 10, 'alpha')
 *   (2, 1, 20, 'alpha')
 *   (3, 2, 30, 'beta ')    -- CHAR(8) rpad
 *   (4, 2, 40, 'beta ')
 *   (5, 3, 50, 'gamma')
 *   (6, 3, 60, 'gamma')
 *
 * Usage: testCteNdbApiFilter -c <connect_string> -m <mysql_port> [-v]
 *                           [--only N]
 */

#include <ndb_global.h>
#include <ndb_opts.h>
#include <NdbApi.hpp>
#include <signaldata/QueryTree.hpp>
#include <signaldata/DbspjErr.hpp>
#include <NdbAggregator.hpp>
#include <NdbSleep.h>
#include "NdbQueryBuilder.hpp"
#include "NdbQueryBuilderImpl.hpp"
#include "NdbQueryOperation.hpp"
#include "mysql/strings/m_ctype.h"  /* CHARSET_INFO body for csNumber lookup */

#include <mysql.h>
#include "JoinAggTestUtil.hpp"

#include <climits>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <limits>
#include <map>

static bool verbose = false;
#define V(...) do { if (verbose) printf(__VA_ARGS__); } while(0)

static const char *g_connectString = "localhost:1186";
static const char *TEST_DB = "test";
static const char *SRC_TABLE = "filter_src";
static const char *CTE_SRC_TABLE = "cte_src";
static const char *CTE_VIRTUAL_TABLE = "cte_virtual";
/* Test 32 (K-2): the virtual table of a CTE without GROUP BY. */
static const char *CTE_SCALAR_VIRTUAL_TABLE = "cte_virtual_scalar";
/* Test 34: CHAR columns of two sizes */
static const char *CMP_LEN_TABLE = "cmp_len_src";
/* Tests 30-31 (E-23): the CTE source and probe tables. */
static const char *E23_WIDE_TABLE = "e23_g";    /* VARCHAR(6000), 5000 B */
static const char *E23_NARROW_TABLE = "e23_n";  /* VARCHAR(4000), 3990 B */
static const char *E23_SHORT_TABLE = "e23_s";   /* VARCHAR(6000), 'k1'.. */
static const char *E23_PROBE_TABLE = "e23_w";   /* VARCHAR(6000), probes */
/* Tests 36-39: the CTE sources and the probe table. */
static const char *CK_SRC_TABLE = "ck_src";      /* grouped CTE source */
static const char *CK_SROW_TABLE = "ck_srow";    /* single-row CTE body */
static const char *CK_PROBE_TABLE = "ck_probe";  /* BINARY probe keys */
static const char *CK_NAN_TABLE = "ck_nan";      /* DOUBLE / FLOAT keys */

/* ------------------------------------------------------------------ */
/* MySQL helpers                                                       */
/* ------------------------------------------------------------------ */

static MYSQL *
connectMysql(int port)
{
  MYSQL *conn = mysql_init(nullptr);
  if (conn == nullptr) return nullptr;
  if (mysql_real_connect(conn, "127.0.0.1", "root", "",
                         TEST_DB, port, nullptr, 0) == nullptr) {
    fprintf(stderr, "mysql_real_connect: %s\n", mysql_error(conn));
    mysql_close(conn);
    return nullptr;
  }
  return conn;
}

static int
sqlExec(MYSQL *conn, const char *query)
{
  if (mysql_query(conn, query) != 0) {
    fprintf(stderr, "SQL failed: %s\n  query: %s\n",
            mysql_error(conn), query);
    return -1;
  }
  return 0;
}

/* ------------------------------------------------------------------ */
/* Schema setup                                                        */
/* ------------------------------------------------------------------ */

static int
createTestTables(MYSQL *conn)
{
  sqlExec(conn, "DROP TABLE IF EXISTS filter_src");
  sqlExec(conn, "DROP TABLE IF EXISTS cte_src");
  sqlExec(conn, "DROP TABLE IF EXISTS cte_virtual");
  sqlExec(conn, "DROP TABLE IF EXISTS cte_virtual_scalar");
  sqlExec(conn, "DROP TABLE IF EXISTS e23_g");
  sqlExec(conn, "DROP TABLE IF EXISTS e23_n");
  sqlExec(conn, "DROP TABLE IF EXISTS e23_s");
  sqlExec(conn, "DROP TABLE IF EXISTS e23_w");
  sqlExec(conn, "DROP TABLE IF EXISTS cmp_len_src");
  sqlExec(conn, "DROP TABLE IF EXISTS ck_src");
  sqlExec(conn, "DROP TABLE IF EXISTS ck_srow");
  sqlExec(conn, "DROP TABLE IF EXISTS ck_probe");
  sqlExec(conn, "DROP TABLE IF EXISTS ck_nan");
  sqlExec(conn, "DROP TABLE IF EXISTS cvc_src");
  sqlExec(conn, "DROP TABLE IF EXISTS cvc_virtual");

  /* Flat table for the baseline scan-filter tests (Tests 1-5). */
  if (sqlExec(conn,
      "CREATE TABLE filter_src ("
      "  pk INT NOT NULL PRIMARY KEY,"
      "  grp INT NOT NULL,"
      "  val BIGINT NOT NULL,"
      "  tag CHAR(8) NOT NULL"
      ") ENGINE=NDB DEFAULT CHARSET=latin1") != 0) return -1;

  /* CTE source + virtual tables, mirroring testCteNdbApi.cpp so Phase A.6
   * CTE_LOOKUP filter tests can be written against a familiar schema. */
  if (sqlExec(conn,
      "CREATE TABLE cte_src ("
      "  pk INT NOT NULL PRIMARY KEY,"
      "  grp INT NOT NULL,"
      "  val BIGINT NOT NULL"
      ") ENGINE=NDB") != 0) return -1;

  if (sqlExec(conn,
      "CREATE TABLE cte_virtual ("
      "  grp INT NOT NULL PRIMARY KEY,"
      "  total BIGINT NOT NULL"
      ") ENGINE=NDB") != 0) return -1;

  /* Test 32: a CTE without GROUP BY has the one aggregate result as
   * its virtual table, as in testCteNdbApi.cpp. */
  if (sqlExec(conn,
      "CREATE TABLE cte_virtual_scalar ("
      "  result BIGINT NOT NULL PRIMARY KEY"
      ") ENGINE=NDB") != 0) return -1;

  /* Tests 30-31 (E-23): wide VARCHAR CTE keys.  The tests seed them.
   * Their CTE virtual tables are built in memory: MySQL caps a key at
   * 3072 bytes, so these columns cannot be a primary key. */
  if (sqlExec(conn,
      "CREATE TABLE e23_g ("
      "  id INT NOT NULL PRIMARY KEY,"
      "  v VARCHAR(6000) CHARACTER SET latin1 NOT NULL"
      ") ENGINE=NDB") != 0) return -1;

  if (sqlExec(conn,
      "CREATE TABLE e23_n ("
      "  id INT NOT NULL PRIMARY KEY,"
      "  v VARCHAR(4000) CHARACTER SET latin1 NOT NULL"
      ") ENGINE=NDB") != 0) return -1;

  if (sqlExec(conn,
      "CREATE TABLE e23_s ("
      "  id INT NOT NULL PRIMARY KEY,"
      "  v VARCHAR(6000) CHARACTER SET latin1 NOT NULL"
      ") ENGINE=NDB") != 0) return -1;

  if (sqlExec(conn,
      "CREATE TABLE e23_w ("
      "  id INT NOT NULL PRIMARY KEY,"
      "  v VARCHAR(6000) CHARACTER SET latin1 NOT NULL"
      ") ENGINE=NDB") != 0) return -1;

  /* Test 34: two CHAR columns of different sizes.  The test seeds it. */
  if (sqlExec(conn,
      "CREATE TABLE cmp_len_src ("
      "  pk INT NOT NULL PRIMARY KEY,"
      "  grp INT NOT NULL,"
      "  t8 CHAR(8) NOT NULL,"
      "  t12 CHAR(12) NOT NULL"
      ") ENGINE=NDB DEFAULT CHARSET=latin1") != 0) return -1;

  /* Tests 36-38: the CTE sources (VARCHAR(300) latin1 is a LONGVARCHAR)
   * and the probe table, whose BINARY columns hold the keys as bytes.
   * The tests seed them. */
  if (sqlExec(conn,
      "CREATE TABLE ck_src ("
      "  pk INT NOT NULL PRIMARY KEY,"
      "  v VARCHAR(10) CHARACTER SET latin1 NOT NULL,"
      "  lv VARCHAR(300) CHARACTER SET latin1 NOT NULL"
      ") ENGINE=NDB") != 0) return -1;

  if (sqlExec(conn,
      "CREATE TABLE ck_srow ("
      "  pk INT NOT NULL PRIMARY KEY,"
      "  v VARCHAR(10) CHARACTER SET latin1 NOT NULL,"
      "  lv VARCHAR(300) CHARACTER SET latin1 NOT NULL"
      ") ENGINE=NDB") != 0) return -1;

  if (sqlExec(conn,
      "CREATE TABLE ck_probe ("
      "  pk INT NOT NULL PRIMARY KEY,"
      "  good5 BINARY(5) NOT NULL,"
      "  bad5 BINARY(5) NOT NULL,"
      "  good6 BINARY(6) NOT NULL,"
      "  bad1 BINARY(1) NOT NULL"
      ") ENGINE=NDB") != 0) return -1;

  /* Test 39: FLOAT and DOUBLE GROUP BY columns, a NaN written through
   * the NDB API.  Neither is indexed: an ordered index would compare a
   * NaN with cmpFloat / cmpDouble. */
  if (sqlExec(conn,
      "CREATE TABLE ck_nan ("
      "  pk INT NOT NULL PRIMARY KEY,"
      "  d DOUBLE NOT NULL,"
      "  f FLOAT NOT NULL"
      ") ENGINE=NDB") != 0) return -1;

  /* Test 41: two nullable columns to aggregate, so that the SUM of a
   * group can be NULL in one CTE and not in the other, and a virtual
   * table whose aggregate column is nullable.  The test seeds cvc_src. */
  if (sqlExec(conn,
      "CREATE TABLE cvc_src ("
      "  pk INT NOT NULL PRIMARY KEY,"
      "  grp INT NOT NULL,"
      "  a BIGINT NULL,"
      "  b BIGINT NULL"
      ") ENGINE=NDB") != 0) return -1;

  if (sqlExec(conn,
      "CREATE TABLE cvc_virtual ("
      "  grp INT NOT NULL PRIMARY KEY,"
      "  total BIGINT NULL"
      ") ENGINE=NDB") != 0) return -1;

  return 0;
}

static int
insertTestData(MYSQL *conn)
{
  if (sqlExec(conn,
      "INSERT INTO filter_src VALUES "
      "(1,1,10,'alpha'),(2,1,20,'alpha'),"
      "(3,2,30,'beta'), (4,2,40,'beta'),"
      "(5,3,50,'gamma'),(6,3,60,'gamma')") != 0) return -1;

  /* CTE 0 = SELECT grp, SUM(val) FROM cte_src GROUP BY grp
   * Data: (1,1,10),(2,1,20),(3,2,30),(4,2,40),(5,3,50)
   * → cte0 = {(grp=1,total=30),(grp=2,total=70),(grp=3,total=50)} */
  return sqlExec(conn,
      "INSERT INTO cte_src VALUES "
      "(1,1,10),(2,1,20),(3,2,30),(4,2,40),(5,3,50)");
}

static void
dropTestTables(MYSQL *conn)
{
  sqlExec(conn, "DROP TABLE IF EXISTS filter_src");
  sqlExec(conn, "DROP TABLE IF EXISTS cte_src");
  sqlExec(conn, "DROP TABLE IF EXISTS cte_virtual");
  sqlExec(conn, "DROP TABLE IF EXISTS cte_virtual_scalar");
  sqlExec(conn, "DROP TABLE IF EXISTS e23_g");
  sqlExec(conn, "DROP TABLE IF EXISTS e23_n");
  sqlExec(conn, "DROP TABLE IF EXISTS e23_s");
  sqlExec(conn, "DROP TABLE IF EXISTS e23_w");
  sqlExec(conn, "DROP TABLE IF EXISTS cmp_len_src");
  sqlExec(conn, "DROP TABLE IF EXISTS ck_src");
  sqlExec(conn, "DROP TABLE IF EXISTS ck_srow");
  sqlExec(conn, "DROP TABLE IF EXISTS ck_probe");
  sqlExec(conn, "DROP TABLE IF EXISTS ck_nan");
  sqlExec(conn, "DROP TABLE IF EXISTS cvc_src");
  sqlExec(conn, "DROP TABLE IF EXISTS cvc_virtual");
}

/* ------------------------------------------------------------------ */
/* Common helpers: run a scan with an interpreted filter               */
/* ------------------------------------------------------------------ */

struct ScanRow {
  Int32 pk;
  Int32 grp;
  Int64 val;
  char  tag[9];   /* CHAR(8) + NUL */
};

/*
 * Executes the given scan operation with the provided (already-finalised)
 * filter and returns the number of accepted rows.  On error, returns -1
 * and prints a reason.  rowsOut (optional) is filled with up to
 * maxRows collected rows, in arrival order.
 */
static int
runScanWithFilter(Ndb *ndb,
                  const NdbDictionary::Table *tab,
                  const NdbInterpretedCode *filterCode,
                  ScanRow *rowsOut, int maxRows)
{
  NdbTransaction *trans = ndb->startTransaction();
  if (trans == nullptr) {
    printf("(startTransaction: %s) ", ndb->getNdbError().message);
    return -1;
  }

  NdbScanOperation *scan = trans->getNdbScanOperation(tab);
  if (scan == nullptr) {
    printf("(getNdbScanOperation: %s) ", trans->getNdbError().message);
    trans->close();
    return -1;
  }

  if (scan->readTuples(NdbOperation::LM_CommittedRead) != 0) {
    printf("(readTuples: %s) ", scan->getNdbError().message);
    trans->close();
    return -1;
  }

  NdbRecAttr *pkAttr  = scan->getValue("pk");
  NdbRecAttr *grpAttr = scan->getValue("grp");
  NdbRecAttr *valAttr = scan->getValue("val");
  NdbRecAttr *tagAttr = scan->getValue("tag");
  if (pkAttr == nullptr || grpAttr == nullptr ||
      valAttr == nullptr || tagAttr == nullptr) {
    printf("(getValue: %s) ", scan->getNdbError().message);
    trans->close();
    return -1;
  }

  if (filterCode != nullptr &&
      scan->setInterpretedCode(filterCode) != 0) {
    printf("(setInterpretedCode: %s) ", scan->getNdbError().message);
    trans->close();
    return -1;
  }

  if (trans->execute(NdbTransaction::NoCommit) != 0) {
    printf("(execute: %s) ", trans->getNdbError().message);
    trans->close();
    return -1;
  }

  int count = 0;
  int rc;
  while ((rc = scan->nextResult(true)) == 0) {
    if (rowsOut != nullptr && count < maxRows) {
      rowsOut[count].pk  = pkAttr->int32_value();
      rowsOut[count].grp = grpAttr->int32_value();
      rowsOut[count].val = valAttr->int64_value();
      /* NDB stores CHAR zero-padded; trim trailing 0x00 and 0x20 */
      const char *tagRaw = tagAttr->aRef();
      int len = 8;
      while (len > 0 &&
             (tagRaw[len - 1] == '\0' || tagRaw[len - 1] == ' ')) len--;
      if (len > 8) len = 8;
      memcpy(rowsOut[count].tag, tagRaw, len);
      rowsOut[count].tag[len] = '\0';
    }
    count++;
  }

  if (rc < 0) {
    printf("(nextResult: %s) ", scan->getNdbError().message);
    trans->close();
    return -1;
  }

  scan->close();
  trans->close();
  return count;
}

/* ------------------------------------------------------------------ */
/* Test 1: scan with filter that accepts all rows                      */
/*                                                                     */
/* Filter program: just interpret_exit_ok() — no branches, no compares.*/
/* Verifies baseline EXIT_OK handler + minimal interpreter loop.       */
/* Expected: 6 rows (all).                                             */
/* ------------------------------------------------------------------ */

static int
testScanFilterAcceptAll(Ndb *ndb, MYSQL * /*conn*/)
{
  printf("Test 1: scan filter — accept all ... ");
  fflush(stdout);

  NdbDictionary::Dictionary *dict = ndb->getDictionary();
  dict->invalidateTable(SRC_TABLE);
  const NdbDictionary::Table *tab = dict->getTable(SRC_TABLE);
  if (tab == nullptr) {
    printf("FAILED (table lookup: %s)\n", dict->getNdbError().message);
    return -1;
  }

  Uint32 codeBuf[32];
  NdbInterpretedCode code(tab, codeBuf, sizeof(codeBuf) / sizeof(codeBuf[0]));
  if (code.interpret_exit_ok() != 0 || code.finalise() != 0) {
    printf("FAILED (build filter: %s)\n", code.getNdbError().message);
    return -1;
  }

  int count = runScanWithFilter(ndb, tab, &code, nullptr, 0);
  if (count != 6) {
    printf("FAILED (expected 6 rows, got %d)\n", count);
    return -1;
  }

  V("  Result: %d rows\n", count);
  printf("OK (%d rows)\n", count);
  return 0;
}

/* ------------------------------------------------------------------ */
/* Test 2: scan filter on a single column (grp >= 2)                   */
/*                                                                     */
/* Filter: branch_col_le(grp, 2, PASS); exit_nok; def_label(PASS);     */
/*         exit_ok.                                                    */
/*                                                                     */
/* branch_col_le has inverted semantics — branches when col >= val,    */
/* per CLAUDE.md.  So this keeps rows with grp >= 2.                   */
/*                                                                     */
/* Expected: 4 rows (pk 3, 4, 5, 6).                                   */
/* ------------------------------------------------------------------ */

static int
testScanFilterSingleCol(Ndb *ndb, MYSQL * /*conn*/)
{
  printf("Test 2: scan filter — grp >= 2 ... ");
  fflush(stdout);

  NdbDictionary::Dictionary *dict = ndb->getDictionary();
  dict->invalidateTable(SRC_TABLE);
  const NdbDictionary::Table *tab = dict->getTable(SRC_TABLE);
  const NdbDictionary::Column *grpCol = tab->getColumn("grp");
  Uint32 grpColNo = grpCol->getColumnNo();

  Uint32 codeBuf[64];
  NdbInterpretedCode code(tab, codeBuf, sizeof(codeBuf) / sizeof(codeBuf[0]));
  Uint32 v = 2;
  const Uint32 PASS = 0;
  if (code.branch_col_le(&v, sizeof(v), grpColNo, PASS) != 0 ||
      code.interpret_exit_nok() != 0 ||
      code.def_label(PASS) != 0 ||
      code.interpret_exit_ok() != 0 ||
      code.finalise() != 0) {
    printf("FAILED (build filter: %s)\n", code.getNdbError().message);
    return -1;
  }

  ScanRow rows[8];
  int count = runScanWithFilter(ndb, tab, &code, rows, 8);
  if (count != 4) {
    printf("FAILED (expected 4 rows, got %d)\n", count);
    return -1;
  }

  /* Sanity: all returned rows should have grp >= 2 */
  for (int i = 0; i < count; i++) {
    V("  row %d: pk=%d grp=%d val=%lld tag=%s\n", i,
      rows[i].pk, rows[i].grp, (long long)rows[i].val, rows[i].tag);
    if (rows[i].grp < 2) {
      printf("FAILED (row pk=%d has grp=%d < 2)\n",
             rows[i].pk, rows[i].grp);
      return -1;
    }
  }

  printf("OK (%d rows)\n", count);
  return 0;
}

/* ------------------------------------------------------------------ */
/* Test 3: scan filter combining two columns (grp >= 2 AND val > 30)   */
/*                                                                     */
/* Pattern: sequential rejects, fall-through-to-accept.                */
/*   branch_col_le(grp, 2, P1)   -- if grp >= 2 goto P1                */
/*   exit_nok                    -- else reject                        */
/*   def_label(P1)                                                      */
/*   branch_col_gt(val, 30, P2)  -- branch_col_gt is inverted =>       */
/*                                   branches when col < val.  So goto */
/*                                   P2 when val < 30 (i.e. reject).   */
/*   exit_ok                     -- val >= 30: accept                   */
/*     (but we want val > 30 strictly — use branch_col_ge instead:     */
/*      branch_col_ge branches when val <= 30 => goto reject)           */
/*   def_label(P2)                                                      */
/*   exit_nok                                                           */
/*                                                                     */
/* Using inverted-semantics table (CLAUDE.md):                         */
/*   branch_col_ge(col,v) -> branches when col <= v.                   */
/*                                                                     */
/* So "val > 30" (keep) <=> "reject when val <= 30"                    */
/*   branch_col_ge(val, 30, REJECT)                                     */
/*                                                                     */
/* Expected: 3 rows (pk 4 [grp=2,val=40], pk 5 [grp=3,val=50],         */
/*                   pk 6 [grp=3,val=60]).                              */
/* ------------------------------------------------------------------ */

static int
testScanFilterTwoCol(Ndb *ndb, MYSQL * /*conn*/)
{
  printf("Test 3: scan filter — grp >= 2 AND val > 30 ... ");
  fflush(stdout);

  NdbDictionary::Dictionary *dict = ndb->getDictionary();
  dict->invalidateTable(SRC_TABLE);
  const NdbDictionary::Table *tab = dict->getTable(SRC_TABLE);
  Uint32 grpColNo = tab->getColumn("grp")->getColumnNo();
  Uint32 valColNo = tab->getColumn("val")->getColumnNo();

  Uint32 codeBuf[64];
  NdbInterpretedCode code(tab, codeBuf, sizeof(codeBuf) / sizeof(codeBuf[0]));

  Uint32 grpVal = 2;
  Int64  valVal = 30;
  const Uint32 PASS_GRP = 0;
  const Uint32 REJECT   = 1;

  /* Filter: grp >= 2 AND val > 30 */
  if (code.branch_col_le(&grpVal, sizeof(grpVal), grpColNo, PASS_GRP) != 0 ||
      code.interpret_exit_nok() != 0 ||
      code.def_label(PASS_GRP) != 0 ||
      code.branch_col_ge(&valVal, sizeof(valVal), valColNo, REJECT) != 0 ||
      code.interpret_exit_ok() != 0 ||
      code.def_label(REJECT) != 0 ||
      code.interpret_exit_nok() != 0 ||
      code.finalise() != 0) {
    printf("FAILED (build filter: %s)\n", code.getNdbError().message);
    return -1;
  }

  ScanRow rows[8];
  int count = runScanWithFilter(ndb, tab, &code, rows, 8);
  if (count != 3) {
    printf("FAILED (expected 3 rows, got %d)\n", count);
    return -1;
  }

  for (int i = 0; i < count; i++) {
    V("  row %d: pk=%d grp=%d val=%lld\n", i,
      rows[i].pk, rows[i].grp, (long long)rows[i].val);
    if (rows[i].grp < 2 || rows[i].val <= 30) {
      printf("FAILED (row pk=%d grp=%d val=%lld violates filter)\n",
             rows[i].pk, rows[i].grp, (long long)rows[i].val);
      return -1;
    }
  }

  printf("OK (%d rows)\n", count);
  return 0;
}

/* ------------------------------------------------------------------ */
/* Test 4: scan filter on CHAR column (tag = 'beta')                   */
/*                                                                     */
/* Filter: branch_col_ne(tag, 'beta', REJECT); exit_ok;                */
/*         def_label(REJECT); exit_nok.                                 */
/*                                                                     */
/* branch_col_ne is NOT inverted; it branches when col != val.         */
/*                                                                     */
/* The comparison value must be padded with spaces to the column       */
/* width (CHAR(8)).  The column's type descriptor drives the charset-  */
/* aware comparison.                                                    */
/*                                                                     */
/* Expected: 2 rows (pk 3, 4).                                         */
/* ------------------------------------------------------------------ */

static int
testScanFilterStringEq(Ndb *ndb, MYSQL * /*conn*/)
{
  printf("Test 4: scan filter — tag = 'beta' ... ");
  fflush(stdout);

  NdbDictionary::Dictionary *dict = ndb->getDictionary();
  dict->invalidateTable(SRC_TABLE);
  const NdbDictionary::Table *tab = dict->getTable(SRC_TABLE);
  Uint32 tagColNo = tab->getColumn("tag")->getColumnNo();

  Uint32 codeBuf[64];
  NdbInterpretedCode code(tab, codeBuf, sizeof(codeBuf) / sizeof(codeBuf[0]));

  /* CHAR(8) with latin1 charset: MySQL stores the value space-padded
   * to the full column width.  The NDB interpreter uses the column's
   * charset-aware cmp, which under latin1_swedish_ci uses PAD SPACE
   * semantics (trailing 0x20 ignored on both sides).  Must pad with
   * spaces to match, not NULs. */
  char tagVal[8];
  memset(tagVal, ' ', sizeof(tagVal));
  memcpy(tagVal, "beta", 4);

  const Uint32 REJECT = 0;
  if (code.branch_col_ne(tagVal, sizeof(tagVal), tagColNo, REJECT) != 0 ||
      code.interpret_exit_ok() != 0 ||
      code.def_label(REJECT) != 0 ||
      code.interpret_exit_nok() != 0 ||
      code.finalise() != 0) {
    printf("FAILED (build filter: %s)\n", code.getNdbError().message);
    return -1;
  }

  ScanRow rows[8];
  int count = runScanWithFilter(ndb, tab, &code, rows, 8);
  if (count != 2) {
    printf("FAILED (expected 2 rows, got %d)\n", count);
    return -1;
  }

  for (int i = 0; i < count; i++) {
    V("  row %d: pk=%d tag='%s'\n", i, rows[i].pk, rows[i].tag);
    if (strcmp(rows[i].tag, "beta") != 0) {
      printf("FAILED (row pk=%d tag='%s' != 'beta')\n",
             rows[i].pk, rows[i].tag);
      return -1;
    }
  }

  printf("OK (%d rows)\n", count);
  return 0;
}

/* ------------------------------------------------------------------ */
/* Test 5: scan filter rejecting every row (grp > 99)                  */
/*                                                                     */
/* Filter: branch_col_le(grp, 99, PASS) — branches when grp >= 99.     */
/* All our grp values are 1..3, so the branch is never taken, and      */
/* the fall-through is exit_nok.  Verifies scan-level empty result.    */
/*                                                                     */
/* Expected: 0 rows.                                                   */
/* ------------------------------------------------------------------ */

static int
testScanFilterRejectAll(Ndb *ndb, MYSQL * /*conn*/)
{
  printf("Test 5: scan filter — reject all (grp > 99) ... ");
  fflush(stdout);

  NdbDictionary::Dictionary *dict = ndb->getDictionary();
  dict->invalidateTable(SRC_TABLE);
  const NdbDictionary::Table *tab = dict->getTable(SRC_TABLE);
  Uint32 grpColNo = tab->getColumn("grp")->getColumnNo();

  Uint32 codeBuf[32];
  NdbInterpretedCode code(tab, codeBuf, sizeof(codeBuf) / sizeof(codeBuf[0]));

  Uint32 v = 99;
  const Uint32 PASS = 0;
  if (code.branch_col_le(&v, sizeof(v), grpColNo, PASS) != 0 ||
      code.interpret_exit_nok() != 0 ||
      code.def_label(PASS) != 0 ||
      code.interpret_exit_ok() != 0 ||
      code.finalise() != 0) {
    printf("FAILED (build filter: %s)\n", code.getNdbError().message);
    return -1;
  }

  int count = runScanWithFilter(ndb, tab, &code, nullptr, 0);
  if (count != 0) {
    printf("FAILED (expected 0 rows, got %d)\n", count);
    return -1;
  }

  printf("OK (0 rows)\n");
  return 0;
}

/* ------------------------------------------------------------------ */
/* Test 6: CTE_LOOKUP with filter on a CTE virtual column              */
/*                                                                     */
/* SQL equivalent:                                                     */
/*   WITH cte0 AS (SELECT grp, SUM(val) AS total                       */
/*                 FROM cte_src GROUP BY grp)                          */
/*   SELECT s.grp                                                      */
/*   FROM cte_src s JOIN cte0 ON cte0.grp = s.grp                      */
/*   WHERE cte0.total > 40                                             */
/*                                                                     */
/* cte0 = {(1,30),(2,70),(3,50)}.  Main scans cte_src (5 rows);        */
/* only lookups with cte0.total > 40 pass the filter:                  */
/*   pk=1 (grp=1, total=30) -> filter rejects                          */
/*   pk=2 (grp=1, total=30) -> filter rejects                          */
/*   pk=3 (grp=2, total=70) -> filter accepts                          */
/*   pk=4 (grp=2, total=70) -> filter accepts                          */
/*   pk=5 (grp=3, total=50) -> filter accepts                          */
/* With MatchNonNull (inner join), rejects drop the main row, so 3     */
/* main rows survive.                                                  */
/* ------------------------------------------------------------------ */

static int
testCteLookupFilterSingleCol(Ndb *ndb, MYSQL * /*conn*/)
{
  printf("Test 6: CTE_LOOKUP filter — cte0.total > 40 ... ");
  fflush(stdout);

  NdbDictionary::Dictionary *dict = ndb->getDictionary();
  dict->invalidateTable(CTE_SRC_TABLE);
  dict->invalidateTable(CTE_VIRTUAL_TABLE);
  const NdbDictionary::Table *srcTab = dict->getTable(CTE_SRC_TABLE);
  const NdbDictionary::Table *virtTab = dict->getTable(CTE_VIRTUAL_TABLE);
  if (srcTab == nullptr || virtTab == nullptr) {
    printf("FAILED (table lookup: %s)\n", dict->getNdbError().message);
    return -1;
  }

  /* CTE 0 = GROUP BY grp, SUM(val) */
  NdbAggregator cteAgg(srcTab);
  if (!cteAgg.GroupBy("grp") ||
      !cteAgg.LoadColumn("val", 0) ||
      !cteAgg.Sum(0, 0) ||
      !cteAgg.Finalize()) {
    printf("FAILED (cteAgg: %s)\n", cteAgg.GetError().err_msg_);
    return -1;
  }

  /* Build filter: WHERE cte0.total > 40
   * Virtual layout per buildCteLinkedBuffer:
   *   position 0 = grp    (GB key)
   *   position 1 = total  (aggregate result)
   * Use inverted-inequality: branch_linked_mem_ge(total, 40, REJECT)
   * branches when col <= val, i.e. reject when total <= 40. */
  Uint32 codeBuf[64];
  NdbInterpretedCode filterCode(virtTab, codeBuf,
                                sizeof(codeBuf) / sizeof(codeBuf[0]));
  Int64 threshold = 40;
  const Uint32 REJECT = 0;
  const Uint32 totalAttrId = virtTab->getColumn("total")->getColumnNo();
  if (filterCode.branch_linked_mem_ge(
          /*position=*/1, virtTab, totalAttrId,
          &threshold, sizeof(threshold), REJECT) != 0 ||
      filterCode.interpret_exit_ok() != 0 ||
      filterCode.def_label(REJECT) != 0 ||
      filterCode.interpret_exit_nok() != 0 ||
      filterCode.finalise() != 0) {
    printf("FAILED (build filter: %s)\n", filterCode.getNdbError().message);
    return -1;
  }

  NdbQueryBuilder *qb = NdbQueryBuilder::create();
  if (qb == nullptr) { printf("FAILED (create)\n"); return -1; }

  /* CTE 0 subtree: scan cte_src + readTuple(self-join) aggregating */
  qb->beginCteSubtree(0);
  const NdbQueryTableScanOperationDef *cteScanOp = qb->scanTable(srcTab);
  if (cteScanOp == nullptr) {
    printf("FAILED (CTE scan: %s)\n", qb->getNdbError().message);
    qb->destroy();
    return -1;
  }
  const NdbQueryOperand *cteJoinKey[] = {
      qb->linkedValue(cteScanOp, "pk"), nullptr
  };
  NdbQueryOptions cteLeafOpts;
  cteLeafOpts.setMatchType(NdbQueryOptions::MatchNonNull);
  cteLeafOpts.setAggregation(cteAgg);
  if (qb->readTuple(srcTab, cteJoinKey, &cteLeafOpts) == nullptr) {
    printf("FAILED (CTE leaf: %s)\n", qb->getNdbError().message);
    qb->destroy();
    return -1;
  }
  qb->endCteSubtree();
  if (qb->defineCte(0, srcTab, cteAgg) != 0) {
    printf("FAILED (defineCte)\n");
    qb->destroy();
    return -1;
  }

  /* Main query: scan cte_src, CTE_LOOKUP by grp, filter applied. */
  const NdbQueryTableScanOperationDef *mainScanOp = qb->scanTable(srcTab);
  if (mainScanOp == nullptr) {
    printf("FAILED (main scan: %s)\n", qb->getNdbError().message);
    qb->destroy();
    return -1;
  }
  const NdbQueryOperand *cteKey[] = {
      qb->linkedValue(mainScanOp, "grp"), nullptr
  };
  NdbQueryOptions cteLookupOpts;
  cteLookupOpts.setMatchType(NdbQueryOptions::MatchNonNull);
  cteLookupOpts.setInterpretedCode(filterCode);
  if (qb->lookupCte(0, 2, virtTab, cteKey, &cteLookupOpts) == nullptr) {
    printf("FAILED (lookupCte: %s)\n", qb->getNdbError().message);
    qb->destroy();
    return -1;
  }

  const NdbQueryDef *queryDef = qb->prepare(ndb);
  if (queryDef == nullptr) {
    printf("FAILED (prepare: %s)\n", qb->getNdbError().message);
    qb->destroy();
    return -1;
  }
  qb->destroy();

  NdbTransaction *trans = ndb->startTransaction();
  if (trans == nullptr) {
    printf("FAILED (startTransaction)\n");
    queryDef->destroy();
    return -1;
  }
  NdbQuery *query = trans->createQuery(queryDef);
  if (query == nullptr) {
    printf("FAILED (createQuery: %s)\n", trans->getNdbError().message);
    trans->close();
    queryDef->destroy();
    return -1;
  }

  /* Define the row projection so the receive buffers are sized. */
  NdbQueryOperation *mainQOp = query->getQueryOperation(3U);
  NdbQueryOperation *cteQOp = query->getQueryOperation(4U);
  NdbRecAttr *raGrp = nullptr;
  if (mainQOp != nullptr) raGrp = mainQOp->getValue("grp");
  if (cteQOp != nullptr) {
    (void)cteQOp->getValue("grp");
    (void)cteQOp->getValue("total");
  }

  if (trans->execute(NdbTransaction::NoCommit) != 0) {
    const NdbError &tErr = trans->getNdbError();
    const NdbError &qErr = query->getNdbError();
    printf("FAILED (execute: trans %d:%s, query %d:%s)\n",
           tErr.code, tErr.message, qErr.code, qErr.message);
    trans->close();
    queryDef->destroy();
    return -1;
  }

  Uint32 rowCount = 0;
  NdbQuery::NextResultOutcome outcome;
  while ((outcome = query->nextResult(true)) == NdbQuery::NextResult_gotRow) {
    rowCount++;
    if (raGrp != nullptr) V("  row: main.grp=%d\n", raGrp->int32_value());
  }
  if (outcome == NdbQuery::NextResult_error) {
    printf("FAILED (nextResult: %s)\n", query->getNdbError().message);
    query->close();
    trans->close();
    queryDef->destroy();
    return -1;
  }

  query->close();
  trans->close();
  queryDef->destroy();

  if (rowCount == 3) {
    printf("OK (%u rows)\n", rowCount);
    return 0;
  }
  printf("FAILED (expected 3 rows, got %u)\n", rowCount);
  return -1;
}

/* ------------------------------------------------------------------ */
/* Test 7: CTE_LOOKUP filter — filter rejects every group              */
/*                                                                     */
/* Query: same as Test 6, but the filter threshold is higher than any  */
/* possible CTE total (cte.total > 1000).  All CTE_LOOKUPs reject, so  */
/* every main row is dropped by MatchNonNull.                          */
/*                                                                     */
/* Exercises the reject path on every iteration and verifies the scan  */
/* returns gracefully — no hang, no partial results, correct 0-count.  */
/* ------------------------------------------------------------------ */

static int
testCteLookupFilterNoMatch(Ndb *ndb, MYSQL * /*conn*/)
{
  printf("Test 7: CTE_LOOKUP filter — cte0.total > 1000 (rejects all) ... ");
  fflush(stdout);

  NdbDictionary::Dictionary *dict = ndb->getDictionary();
  dict->invalidateTable(CTE_SRC_TABLE);
  dict->invalidateTable(CTE_VIRTUAL_TABLE);
  const NdbDictionary::Table *srcTab = dict->getTable(CTE_SRC_TABLE);
  const NdbDictionary::Table *virtTab = dict->getTable(CTE_VIRTUAL_TABLE);
  if (srcTab == nullptr || virtTab == nullptr) {
    printf("FAILED (table lookup)\n");
    return -1;
  }

  NdbAggregator cteAgg(srcTab);
  if (!cteAgg.GroupBy("grp") || !cteAgg.LoadColumn("val", 0) ||
      !cteAgg.Sum(0, 0) || !cteAgg.Finalize()) {
    printf("FAILED (cteAgg)\n");
    return -1;
  }

  Uint32 codeBuf[64];
  NdbInterpretedCode filterCode(virtTab, codeBuf,
                                sizeof(codeBuf) / sizeof(codeBuf[0]));
  Int64 threshold = 1000;
  const Uint32 REJECT = 0;
  const Uint32 totalAttrId = virtTab->getColumn("total")->getColumnNo();
  if (filterCode.branch_linked_mem_ge(1, virtTab, totalAttrId,
                                       &threshold, sizeof(threshold),
                                       REJECT) != 0 ||
      filterCode.interpret_exit_ok() != 0 ||
      filterCode.def_label(REJECT) != 0 ||
      filterCode.interpret_exit_nok() != 0 ||
      filterCode.finalise() != 0) {
    printf("FAILED (build filter)\n");
    return -1;
  }

  NdbQueryBuilder *qb = NdbQueryBuilder::create();
  qb->beginCteSubtree(0);
  const NdbQueryTableScanOperationDef *cteScanOp = qb->scanTable(srcTab);
  const NdbQueryOperand *cteJoinKey[] = {
      qb->linkedValue(cteScanOp, "pk"), nullptr
  };
  NdbQueryOptions cteLeafOpts;
  cteLeafOpts.setMatchType(NdbQueryOptions::MatchNonNull);
  cteLeafOpts.setAggregation(cteAgg);
  qb->readTuple(srcTab, cteJoinKey, &cteLeafOpts);
  qb->endCteSubtree();
  qb->defineCte(0, srcTab, cteAgg);

  const NdbQueryTableScanOperationDef *mainScanOp = qb->scanTable(srcTab);
  const NdbQueryOperand *cteKey[] = {
      qb->linkedValue(mainScanOp, "grp"), nullptr
  };
  NdbQueryOptions cteLookupOpts;
  cteLookupOpts.setMatchType(NdbQueryOptions::MatchNonNull);
  cteLookupOpts.setInterpretedCode(filterCode);
  qb->lookupCte(0, 2, virtTab, cteKey, &cteLookupOpts);

  const NdbQueryDef *queryDef = qb->prepare(ndb);
  if (queryDef == nullptr) {
    printf("FAILED (prepare: %s)\n", qb->getNdbError().message);
    qb->destroy();
    return -1;
  }
  qb->destroy();

  NdbTransaction *trans = ndb->startTransaction();
  NdbQuery *query = trans->createQuery(queryDef);
  NdbQueryOperation *mainQOp = query->getQueryOperation(3U);
  NdbQueryOperation *cteQOp = query->getQueryOperation(4U);
  if (mainQOp != nullptr) (void)mainQOp->getValue("grp");
  if (cteQOp != nullptr) {
    (void)cteQOp->getValue("grp");
    (void)cteQOp->getValue("total");
  }

  if (trans->execute(NdbTransaction::NoCommit) != 0) {
    printf("FAILED (execute: %s)\n", trans->getNdbError().message);
    trans->close();
    queryDef->destroy();
    return -1;
  }

  Uint32 rowCount = 0;
  NdbQuery::NextResultOutcome outcome;
  while ((outcome = query->nextResult(true)) == NdbQuery::NextResult_gotRow)
    rowCount++;
  if (outcome == NdbQuery::NextResult_error) {
    printf("FAILED (nextResult: %s)\n", query->getNdbError().message);
    query->close();
    trans->close();
    queryDef->destroy();
    return -1;
  }

  query->close();
  trans->close();
  queryDef->destroy();

  if (rowCount == 0) {
    printf("OK (0 rows)\n");
    return 0;
  }
  printf("FAILED (expected 0, got %u)\n", rowCount);
  return -1;
}

/* ------------------------------------------------------------------ */
/* Test 8: CTE_LOOKUP filter — unconditional BRANCH opcode             */
/*                                                                     */
/* Verifies that the plain BRANCH opcode (dispatch slot 9) is wired    */
/* in s_cte_filter_handlers.  The filter uses branch_label to jump    */
/* over an exit_nok, landing on exit_ok — effectively accept-all, but  */
/* via the BRANCH instruction.  True backward-jump behaviour (looping  */
/* filters) can't be constructed from NdbInterpretedCode's high-level  */
/* builder API in Phase A, and becomes a negative test in Phase C     */
/* when IFLAG_DISALLOW_BACKWARD_JUMPS is enforced for agg mode.        */
/* ------------------------------------------------------------------ */

static int
testCteLookupFilterBranchOpcode(Ndb *ndb, MYSQL * /*conn*/)
{
  printf("Test 8: CTE_LOOKUP filter — BRANCH opcode ... ");
  fflush(stdout);

  NdbDictionary::Dictionary *dict = ndb->getDictionary();
  dict->invalidateTable(CTE_SRC_TABLE);
  dict->invalidateTable(CTE_VIRTUAL_TABLE);
  const NdbDictionary::Table *srcTab = dict->getTable(CTE_SRC_TABLE);
  const NdbDictionary::Table *virtTab = dict->getTable(CTE_VIRTUAL_TABLE);

  NdbAggregator cteAgg(srcTab);
  if (!cteAgg.GroupBy("grp") || !cteAgg.LoadColumn("val", 0) ||
      !cteAgg.Sum(0, 0) || !cteAgg.Finalize()) {
    printf("FAILED (cteAgg)\n");
    return -1;
  }

  /* Filter: branch over the reject instruction (unconditional),
   * then fall through to exit_ok.  Equivalent to accept-all, but
   * exercises the BRANCH opcode (dispatch table slot 9) via the
   * CTE filter path. */
  Uint32 codeBuf[64];
  NdbInterpretedCode filterCode(virtTab, codeBuf,
                                sizeof(codeBuf) / sizeof(codeBuf[0]));
  const Uint32 SKIP = 0;
  if (filterCode.branch_label(SKIP) != 0 ||
      filterCode.interpret_exit_nok() != 0 ||
      filterCode.def_label(SKIP) != 0 ||
      filterCode.interpret_exit_ok() != 0 ||
      filterCode.finalise() != 0) {
    printf("FAILED (build filter: %s)\n", filterCode.getNdbError().message);
    return -1;
  }

  NdbQueryBuilder *qb = NdbQueryBuilder::create();
  qb->beginCteSubtree(0);
  const NdbQueryTableScanOperationDef *cteScanOp = qb->scanTable(srcTab);
  const NdbQueryOperand *cteJoinKey[] = {
      qb->linkedValue(cteScanOp, "pk"), nullptr
  };
  NdbQueryOptions cteLeafOpts;
  cteLeafOpts.setMatchType(NdbQueryOptions::MatchNonNull);
  cteLeafOpts.setAggregation(cteAgg);
  qb->readTuple(srcTab, cteJoinKey, &cteLeafOpts);
  qb->endCteSubtree();
  qb->defineCte(0, srcTab, cteAgg);

  const NdbQueryTableScanOperationDef *mainScanOp = qb->scanTable(srcTab);
  const NdbQueryOperand *cteKey[] = {
      qb->linkedValue(mainScanOp, "grp"), nullptr
  };
  NdbQueryOptions cteLookupOpts;
  cteLookupOpts.setMatchType(NdbQueryOptions::MatchNonNull);
  cteLookupOpts.setInterpretedCode(filterCode);
  qb->lookupCte(0, 2, virtTab, cteKey, &cteLookupOpts);

  const NdbQueryDef *queryDef = qb->prepare(ndb);
  if (queryDef == nullptr) {
    printf("FAILED (prepare: %s)\n", qb->getNdbError().message);
    qb->destroy();
    return -1;
  }
  qb->destroy();

  NdbTransaction *trans = ndb->startTransaction();
  NdbQuery *query = trans->createQuery(queryDef);
  NdbQueryOperation *mainQOp = query->getQueryOperation(3U);
  NdbQueryOperation *cteQOp = query->getQueryOperation(4U);
  if (mainQOp != nullptr) (void)mainQOp->getValue("grp");
  if (cteQOp != nullptr) {
    (void)cteQOp->getValue("grp");
    (void)cteQOp->getValue("total");
  }
  if (trans->execute(NdbTransaction::NoCommit) != 0) {
    printf("FAILED (execute: %s)\n", trans->getNdbError().message);
    trans->close();
    queryDef->destroy();
    return -1;
  }

  Uint32 rowCount = 0;
  NdbQuery::NextResultOutcome outcome;
  while ((outcome = query->nextResult(true)) == NdbQuery::NextResult_gotRow)
    rowCount++;
  if (outcome == NdbQuery::NextResult_error) {
    printf("FAILED (nextResult: %s)\n", query->getNdbError().message);
    query->close();
    trans->close();
    queryDef->destroy();
    return -1;
  }

  query->close();
  trans->close();
  queryDef->destroy();

  /* All 5 main rows should pass (filter is accept-all via branch). */
  if (rowCount == 5) {
    printf("OK (%u rows)\n", rowCount);
    return 0;
  }
  printf("FAILED (expected 5, got %u)\n", rowCount);
  return -1;
}

/* ------------------------------------------------------------------ */
/* Test 9: CTE_LOOKUP filter — runs BEFORE agg feed                    */
/*                                                                     */
/* CTE_LOOKUP is an aggregate leaf (setAggregation on the lookup op).  */
/* The filter must run BEFORE the result is fed into the main          */
/* aggregation, so rejected rows don't contribute to COUNT / SUM.      */
/*                                                                     */
/*   mainAgg = COUNT(*), SUM(cte0.total)                               */
/*   Filter on CTE_LOOKUP: cte0.total > 40                             */
/*                                                                     */
/* Without filter the 5 main rows would feed the main agg with         */
/* COUNT=5, SUM(total) = 30+30+70+70+50 = 250.                         */
/* With filter the 2 rows where grp=1 (total=30) are rejected:         */
/* COUNT=3, SUM(total) = 70+70+50 = 190.                               */
/* ------------------------------------------------------------------ */

static int
testCteLookupFilterInAggFeed(Ndb *ndb, MYSQL * /*conn*/)
{
  printf("Test 9: CTE_LOOKUP filter — runs before agg feed ... ");
  fflush(stdout);

  NdbDictionary::Dictionary *dict = ndb->getDictionary();
  dict->invalidateTable(CTE_SRC_TABLE);
  dict->invalidateTable(CTE_VIRTUAL_TABLE);
  const NdbDictionary::Table *srcTab = dict->getTable(CTE_SRC_TABLE);
  const NdbDictionary::Table *virtTab = dict->getTable(CTE_VIRTUAL_TABLE);
  if (srcTab == nullptr || virtTab == nullptr) {
    printf("FAILED (table lookup)\n");
    return -1;
  }

  NdbAggregator cteAgg(srcTab);
  if (!cteAgg.GroupBy("grp") || !cteAgg.LoadColumn("val", 0) ||
      !cteAgg.Sum(0, 0) || !cteAgg.Finalize()) {
    printf("FAILED (cteAgg)\n");
    return -1;
  }

  /* Main agg over the CTE_LOOKUP's virtual `total` column at linked
   * position 1 (position 0 = grp key, position 1 = total aggregate). */
  const NdbDictionary::Column *totalCol = virtTab->getColumn("total");
  NdbAggregator mainAgg(virtTab);
  if (!mainAgg.LoadLinkedColumn(1, 0, totalCol) ||
      !mainAgg.Count(0, 0) ||
      !mainAgg.Sum(1, 0) ||
      !mainAgg.Finalize()) {
    printf("FAILED (mainAgg: %s)\n", mainAgg.GetError().err_msg_);
    return -1;
  }

  /* Filter on cte0.total > 40 — reject when total <= 40. */
  Uint32 codeBuf[64];
  NdbInterpretedCode filterCode(virtTab, codeBuf,
                                sizeof(codeBuf) / sizeof(codeBuf[0]));
  Int64 threshold = 40;
  const Uint32 REJECT = 0;
  const Uint32 totalAttrId = totalCol->getColumnNo();
  if (filterCode.branch_linked_mem_ge(1, virtTab, totalAttrId,
                                       &threshold, sizeof(threshold),
                                       REJECT) != 0 ||
      filterCode.interpret_exit_ok() != 0 ||
      filterCode.def_label(REJECT) != 0 ||
      filterCode.interpret_exit_nok() != 0 ||
      filterCode.finalise() != 0) {
    printf("FAILED (build filter)\n");
    return -1;
  }

  NdbQueryBuilder *qb = NdbQueryBuilder::create();
  qb->beginCteSubtree(0);
  const NdbQueryTableScanOperationDef *cteScanOp = qb->scanTable(srcTab);
  const NdbQueryOperand *cteJoinKey[] = {
      qb->linkedValue(cteScanOp, "pk"), nullptr
  };
  NdbQueryOptions cteLeafOpts;
  cteLeafOpts.setMatchType(NdbQueryOptions::MatchNonNull);
  cteLeafOpts.setAggregation(cteAgg);
  qb->readTuple(srcTab, cteJoinKey, &cteLeafOpts);
  qb->endCteSubtree();
  qb->defineCte(0, srcTab, cteAgg);

  const NdbQueryTableScanOperationDef *mainScanOp = qb->scanTable(srcTab);
  const NdbQueryOperand *cteKey[] = {
      qb->linkedValue(mainScanOp, "grp"), nullptr
  };
  NdbQueryOptions cteLookupOpts;
  cteLookupOpts.setMatchType(NdbQueryOptions::MatchNonNull);
  cteLookupOpts.setAggregation(mainAgg);
  cteLookupOpts.setInterpretedCode(filterCode);
  qb->lookupCte(0, 2, virtTab, cteKey, &cteLookupOpts);

  const NdbQueryDef *queryDef = qb->prepare(ndb);
  if (queryDef == nullptr) {
    printf("FAILED (prepare: %s)\n", qb->getNdbError().message);
    qb->destroy();
    return -1;
  }
  qb->destroy();

  NdbTransaction *trans = ndb->startTransaction();
  NdbQuery *query = trans->createQuery(queryDef);
  if (trans->execute(NdbTransaction::NoCommit) != 0) {
    printf("FAILED (execute: %s)\n", trans->getNdbError().message);
    trans->close();
    queryDef->destroy();
    return -1;
  }
  NdbQuery::NextResultOutcome outcome;
  while ((outcome = query->nextResult(true)) == NdbQuery::NextResult_gotRow) {}
  if (outcome == NdbQuery::NextResult_error) {
    printf("FAILED (nextResult: %s)\n", query->getNdbError().message);
    query->close();
    trans->close();
    queryDef->destroy();
    return -1;
  }

  NdbAggregator *resultAgg = query->getAggregator();
  if (resultAgg == nullptr) {
    printf("FAILED (getAggregator)\n");
    query->close();
    trans->close();
    queryDef->destroy();
    return -1;
  }
  NdbAggregator::ResultRecord rec = resultAgg->FetchResultRecord();
  if (rec.end()) {
    printf("FAILED (no result rows)\n");
    query->close();
    trans->close();
    queryDef->destroy();
    return -1;
  }
  Int64 count = rec.FetchAggregationResult().data_int64();
  Int64 sum = rec.FetchAggregationResult().data_int64();

  query->close();
  trans->close();
  queryDef->destroy();

  if (count == 3 && sum == 190) {
    printf("OK (COUNT=%lld, SUM=%lld)\n", (long long)count, (long long)sum);
    return 0;
  }
  printf("FAILED (expected COUNT=3 SUM=190, got COUNT=%lld SUM=%lld)\n",
         (long long)count, (long long)sum);
  return -1;
}

/* ------------------------------------------------------------------ */
/* Test 10: CTE_LOOKUP filter — LEFT JOIN semantics                    */
/*                                                                     */
/* Same query as Test 6, but without MatchNonNull on the lookupCte —   */
/* i.e. LEFT JOIN semantics.  Filter-rejected lookups emit             */
/* CTE_LOOKUP_REF GROUP_NOT_FOUND, which DBSPJ maps to a NULL CTE row  */
/* instead of dropping the main row.  Every one of the 5 main rows    */
/* survives; verify by iterating and counting.                         */
/* ------------------------------------------------------------------ */

static int
testCteLookupFilterLeftJoin(Ndb *ndb, MYSQL * /*conn*/)
{
  printf("Test 10: CTE_LOOKUP filter — LEFT JOIN null-row ... ");
  fflush(stdout);

  NdbDictionary::Dictionary *dict = ndb->getDictionary();
  dict->invalidateTable(CTE_SRC_TABLE);
  dict->invalidateTable(CTE_VIRTUAL_TABLE);
  const NdbDictionary::Table *srcTab = dict->getTable(CTE_SRC_TABLE);
  const NdbDictionary::Table *virtTab = dict->getTable(CTE_VIRTUAL_TABLE);

  NdbAggregator cteAgg(srcTab);
  if (!cteAgg.GroupBy("grp") || !cteAgg.LoadColumn("val", 0) ||
      !cteAgg.Sum(0, 0) || !cteAgg.Finalize()) {
    printf("FAILED (cteAgg)\n");
    return -1;
  }

  Uint32 codeBuf[64];
  NdbInterpretedCode filterCode(virtTab, codeBuf,
                                sizeof(codeBuf) / sizeof(codeBuf[0]));
  Int64 threshold = 40;
  const Uint32 REJECT = 0;
  const Uint32 totalAttrId = virtTab->getColumn("total")->getColumnNo();
  if (filterCode.branch_linked_mem_ge(1, virtTab, totalAttrId,
                                       &threshold, sizeof(threshold),
                                       REJECT) != 0 ||
      filterCode.interpret_exit_ok() != 0 ||
      filterCode.def_label(REJECT) != 0 ||
      filterCode.interpret_exit_nok() != 0 ||
      filterCode.finalise() != 0) {
    printf("FAILED (build filter)\n");
    return -1;
  }

  NdbQueryBuilder *qb = NdbQueryBuilder::create();
  qb->beginCteSubtree(0);
  const NdbQueryTableScanOperationDef *cteScanOp = qb->scanTable(srcTab);
  const NdbQueryOperand *cteJoinKey[] = {
      qb->linkedValue(cteScanOp, "pk"), nullptr
  };
  NdbQueryOptions cteLeafOpts;
  cteLeafOpts.setMatchType(NdbQueryOptions::MatchNonNull);
  cteLeafOpts.setAggregation(cteAgg);
  qb->readTuple(srcTab, cteJoinKey, &cteLeafOpts);
  qb->endCteSubtree();
  qb->defineCte(0, srcTab, cteAgg);

  const NdbQueryTableScanOperationDef *mainScanOp = qb->scanTable(srcTab);
  const NdbQueryOperand *cteKey[] = {
      qb->linkedValue(mainScanOp, "grp"), nullptr
  };
  NdbQueryOptions cteLookupOpts;
  /* No setMatchType -> default (LEFT JOIN): filter-rejected lookups
   * yield NULL CTE rows but the main row still emits. */
  cteLookupOpts.setInterpretedCode(filterCode);
  qb->lookupCte(0, 2, virtTab, cteKey, &cteLookupOpts);

  const NdbQueryDef *queryDef = qb->prepare(ndb);
  if (queryDef == nullptr) {
    printf("FAILED (prepare: %s)\n", qb->getNdbError().message);
    qb->destroy();
    return -1;
  }
  qb->destroy();

  NdbTransaction *trans = ndb->startTransaction();
  NdbQuery *query = trans->createQuery(queryDef);
  NdbQueryOperation *mainQOp = query->getQueryOperation(3U);
  NdbQueryOperation *cteQOp = query->getQueryOperation(4U);
  if (mainQOp != nullptr) (void)mainQOp->getValue("grp");
  if (cteQOp != nullptr) {
    (void)cteQOp->getValue("grp");
    (void)cteQOp->getValue("total");
  }

  if (trans->execute(NdbTransaction::NoCommit) != 0) {
    printf("FAILED (execute: %s)\n", trans->getNdbError().message);
    trans->close();
    queryDef->destroy();
    return -1;
  }

  Uint32 rowCount = 0;
  NdbQuery::NextResultOutcome outcome;
  while ((outcome = query->nextResult(true)) == NdbQuery::NextResult_gotRow)
    rowCount++;
  if (outcome == NdbQuery::NextResult_error) {
    printf("FAILED (nextResult: %s)\n", query->getNdbError().message);
    query->close();
    trans->close();
    queryDef->destroy();
    return -1;
  }

  query->close();
  trans->close();
  queryDef->destroy();

  if (rowCount == 5) {
    printf("OK (%u rows)\n", rowCount);
    return 0;
  }
  printf("FAILED (expected 5, got %u)\n", rowCount);
  return -1;
}

/* ------------------------------------------------------------------ */
/* Test 11: Two CTEs, each with its own filter — no cross-contamination*/
/*                                                                     */
/* Define cte0 and cte1 as identical GROUP BY grp, SUM(val) CTEs       */
/* (both materialise {(1,30),(2,70),(3,50)}), then attach a different  */
/* filter to each of two CTE_LOOKUP ops in the same main query:        */
/*                                                                     */
/*   filter0 on cte0-lookup: total > 40  (accepts grp=2, grp=3)        */
/*   filter1 on cte1-lookup: total > 60  (accepts only grp=2)          */
/*                                                                     */
/* With MatchNonNull on both lookups, a main row survives only when    */
/* BOTH filters accept it.  Only grp=2 meets both, so pk=3 and pk=4    */
/* survive.                                                             */
/*                                                                     */
/* If either filter were leaking into the other's execution (e.g.,     */
/* shared buffer clobbering), the count would be wrong.                */
/* ------------------------------------------------------------------ */

static int
testCteLookupFilterMultipleCte(Ndb *ndb, MYSQL * /*conn*/)
{
  printf("Test 11: CTE_LOOKUP filter — two CTEs, two filters ... ");
  fflush(stdout);

  NdbDictionary::Dictionary *dict = ndb->getDictionary();
  dict->invalidateTable(CTE_SRC_TABLE);
  dict->invalidateTable(CTE_VIRTUAL_TABLE);
  const NdbDictionary::Table *srcTab = dict->getTable(CTE_SRC_TABLE);
  const NdbDictionary::Table *virtTab = dict->getTable(CTE_VIRTUAL_TABLE);

  /* Two independent NdbAggregators (same definition, separate instances
   * — each CTE has its own aggregation state). */
  NdbAggregator cteAgg0(srcTab), cteAgg1(srcTab);
  for (NdbAggregator *a : {&cteAgg0, &cteAgg1}) {
    if (!a->GroupBy("grp") || !a->LoadColumn("val", 0) ||
        !a->Sum(0, 0) || !a->Finalize()) {
      printf("FAILED (cteAgg)\n");
      return -1;
    }
  }

  const Uint32 totalAttrId = virtTab->getColumn("total")->getColumnNo();

  /* Filter 0: total > 40 */
  Uint32 code0Buf[64];
  NdbInterpretedCode filter0(virtTab, code0Buf,
                              sizeof(code0Buf) / sizeof(code0Buf[0]));
  {
    Int64 t = 40;
    const Uint32 R = 0;
    if (filter0.branch_linked_mem_ge(1, virtTab, totalAttrId, &t, sizeof(t), R) != 0 ||
        filter0.interpret_exit_ok() != 0 ||
        filter0.def_label(R) != 0 ||
        filter0.interpret_exit_nok() != 0 ||
        filter0.finalise() != 0) {
      printf("FAILED (build filter0)\n");
      return -1;
    }
  }

  /* Filter 1: total > 60 */
  Uint32 code1Buf[64];
  NdbInterpretedCode filter1(virtTab, code1Buf,
                              sizeof(code1Buf) / sizeof(code1Buf[0]));
  {
    Int64 t = 60;
    const Uint32 R = 0;
    if (filter1.branch_linked_mem_ge(1, virtTab, totalAttrId, &t, sizeof(t), R) != 0 ||
        filter1.interpret_exit_ok() != 0 ||
        filter1.def_label(R) != 0 ||
        filter1.interpret_exit_nok() != 0 ||
        filter1.finalise() != 0) {
      printf("FAILED (build filter1)\n");
      return -1;
    }
  }

  NdbQueryBuilder *qb = NdbQueryBuilder::create();

  /* cte0 */
  qb->beginCteSubtree(0);
  {
    const NdbQueryTableScanOperationDef *scan = qb->scanTable(srcTab);
    const NdbQueryOperand *key[] = { qb->linkedValue(scan, "pk"), nullptr };
    NdbQueryOptions opts;
    opts.setMatchType(NdbQueryOptions::MatchNonNull);
    opts.setAggregation(cteAgg0);
    qb->readTuple(srcTab, key, &opts);
  }
  qb->endCteSubtree();
  qb->defineCte(0, srcTab, cteAgg0);

  /* cte1 — identical definition, separate subtree & agg */
  qb->beginCteSubtree(1);
  {
    const NdbQueryTableScanOperationDef *scan = qb->scanTable(srcTab);
    const NdbQueryOperand *key[] = { qb->linkedValue(scan, "pk"), nullptr };
    NdbQueryOptions opts;
    opts.setMatchType(NdbQueryOptions::MatchNonNull);
    opts.setAggregation(cteAgg1);
    qb->readTuple(srcTab, key, &opts);
  }
  qb->endCteSubtree();
  qb->defineCte(1, srcTab, cteAgg1);

  /* Main: scan + CTE_LOOKUP cte0 with filter0 + CTE_LOOKUP cte1 with filter1 */
  const NdbQueryTableScanOperationDef *mainScanOp = qb->scanTable(srcTab);

  const NdbQueryOperand *key0[] = {
      qb->linkedValue(mainScanOp, "grp"), nullptr
  };
  NdbQueryOptions opts0;
  opts0.setMatchType(NdbQueryOptions::MatchNonNull);
  opts0.setInterpretedCode(filter0);
  qb->lookupCte(0, 2, virtTab, key0, &opts0);

  const NdbQueryOperand *key1[] = {
      qb->linkedValue(mainScanOp, "grp"), nullptr
  };
  NdbQueryOptions opts1;
  opts1.setMatchType(NdbQueryOptions::MatchNonNull);
  opts1.setInterpretedCode(filter1);
  qb->lookupCte(1, 2, virtTab, key1, &opts1);

  const NdbQueryDef *queryDef = qb->prepare(ndb);
  if (queryDef == nullptr) {
    printf("FAILED (prepare: %s)\n", qb->getNdbError().message);
    qb->destroy();
    return -1;
  }
  qb->destroy();

  NdbTransaction *trans = ndb->startTransaction();
  NdbQuery *query = trans->createQuery(queryDef);

  /* Op indices: 0=cte0 subtree, 1=cte0 scan, 2=cte0 readTuple,
   *             3=cte1 subtree, 4=cte1 scan, 5=cte1 readTuple,
   *             6=main scan,    7=lookupCte(0), 8=lookupCte(1) */
  NdbQueryOperation *mainQOp = query->getQueryOperation(6U);
  NdbQueryOperation *lk0QOp  = query->getQueryOperation(7U);
  NdbQueryOperation *lk1QOp  = query->getQueryOperation(8U);
  if (mainQOp != nullptr) (void)mainQOp->getValue("grp");
  if (lk0QOp != nullptr) {
    (void)lk0QOp->getValue("grp");
    (void)lk0QOp->getValue("total");
  }
  if (lk1QOp != nullptr) {
    (void)lk1QOp->getValue("grp");
    (void)lk1QOp->getValue("total");
  }

  if (trans->execute(NdbTransaction::NoCommit) != 0) {
    printf("FAILED (execute: %s)\n", trans->getNdbError().message);
    trans->close();
    queryDef->destroy();
    return -1;
  }
  Uint32 rowCount = 0;
  NdbQuery::NextResultOutcome outcome;
  while ((outcome = query->nextResult(true)) == NdbQuery::NextResult_gotRow)
    rowCount++;
  if (outcome == NdbQuery::NextResult_error) {
    printf("FAILED (nextResult: %s)\n", query->getNdbError().message);
    query->close();
    trans->close();
    queryDef->destroy();
    return -1;
  }

  query->close();
  trans->close();
  queryDef->destroy();

  if (rowCount == 2) {
    printf("OK (%u rows)\n", rowCount);
    return 0;
  }
  printf("FAILED (expected 2, got %u)\n", rowCount);
  return -1;
}

/* ------------------------------------------------------------------ */
/* Test 12: CTE_SCAN filter on root scan — cte0.total > 40             */
/*                                                                     */
/* Main query is `scanCte(0)` with a filter on the scanned virtual     */
/* rows.  CTE 0 = GROUP BY grp, SUM(val): {(1,30),(2,70),(3,50)}.      */
/* Filter `total > 40` keeps grp=2 (total=70) and grp=3 (total=50);    */
/* grp=1 (total=30) is rejected — 2 rows.                              */
/*                                                                     */
/* Exercises the per-group filter gate in cteScanEmitResults (API      */
/* emit via FLUSH_AI) — every emitted group goes through the filter   */
/* before being routed to the API as a TRANSID_AI row.                 */
/* ------------------------------------------------------------------ */

static int
testCteScanFilterRoot(Ndb *ndb, MYSQL * /*conn*/)
{
  printf("Test 12: CTE_SCAN filter on root — cte0.total > 40 ... ");
  fflush(stdout);

  NdbDictionary::Dictionary *dict = ndb->getDictionary();
  dict->invalidateTable(CTE_SRC_TABLE);
  dict->invalidateTable(CTE_VIRTUAL_TABLE);
  const NdbDictionary::Table *srcTab = dict->getTable(CTE_SRC_TABLE);
  const NdbDictionary::Table *virtTab = dict->getTable(CTE_VIRTUAL_TABLE);

  NdbAggregator cteAgg(srcTab);
  if (!cteAgg.GroupBy("grp") || !cteAgg.LoadColumn("val", 0) ||
      !cteAgg.Sum(0, 0) || !cteAgg.Finalize()) {
    printf("FAILED (cteAgg)\n");
    return -1;
  }

  Uint32 codeBuf[64];
  NdbInterpretedCode filterCode(virtTab, codeBuf,
                                sizeof(codeBuf) / sizeof(codeBuf[0]));
  Int64 threshold = 40;
  const Uint32 REJECT = 0;
  const Uint32 totalAttrId = virtTab->getColumn("total")->getColumnNo();
  if (filterCode.branch_linked_mem_ge(1, virtTab, totalAttrId,
                                       &threshold, sizeof(threshold),
                                       REJECT) != 0 ||
      filterCode.interpret_exit_ok() != 0 ||
      filterCode.def_label(REJECT) != 0 ||
      filterCode.interpret_exit_nok() != 0 ||
      filterCode.finalise() != 0) {
    printf("FAILED (build filter)\n");
    return -1;
  }

  NdbQueryBuilder *qb = NdbQueryBuilder::create();
  qb->beginCteSubtree(0);
  {
    const NdbQueryTableScanOperationDef *scan = qb->scanTable(srcTab);
    const NdbQueryOperand *key[] = { qb->linkedValue(scan, "pk"), nullptr };
    NdbQueryOptions opts;
    opts.setMatchType(NdbQueryOptions::MatchNonNull);
    opts.setAggregation(cteAgg);
    qb->readTuple(srcTab, key, &opts);
  }
  qb->endCteSubtree();
  qb->defineCte(0, srcTab, cteAgg);

  /* Main query: scanCte(0) with filter on the emitted CTE rows */
  NdbQueryOptions scanOpts;
  scanOpts.setInterpretedCode(filterCode);
  if (qb->scanCte(0, 2, virtTab, &scanOpts) == nullptr) {
    printf("FAILED (scanCte: %s)\n", qb->getNdbError().message);
    qb->destroy();
    return -1;
  }

  const NdbQueryDef *queryDef = qb->prepare(ndb);
  if (queryDef == nullptr) {
    printf("FAILED (prepare: %s)\n", qb->getNdbError().message);
    qb->destroy();
    return -1;
  }
  qb->destroy();

  NdbTransaction *trans = ndb->startTransaction();
  NdbQuery *query = trans->createQuery(queryDef);
  const Uint32 mainOpNo = queryDef->getNoOfOperations() - 1;
  NdbQueryOperation *mainOp = query->getQueryOperation(mainOpNo);
  NdbRecAttr *raGrp = nullptr;
  NdbRecAttr *raTotal = nullptr;
  if (mainOp != nullptr) {
    raGrp   = mainOp->getValue("grp");
    raTotal = mainOp->getValue("total");
  }

  if (trans->execute(NdbTransaction::NoCommit) != 0) {
    printf("FAILED (execute: %s)\n", trans->getNdbError().message);
    trans->close();
    queryDef->destroy();
    return -1;
  }

  Uint32 rowCount = 0;
  NdbQuery::NextResultOutcome outcome;
  while ((outcome = query->nextResult(true)) == NdbQuery::NextResult_gotRow) {
    rowCount++;
    Int32 g = raGrp ? raGrp->int32_value() : -1;
    Int64 t = raTotal ? raTotal->int64_value() : -1;
    V("  row: grp=%d total=%lld\n", g, (long long)t);
    if (t <= 40) {
      printf("FAILED (emitted row with total=%lld violates filter)\n",
             (long long)t);
      query->close();
      trans->close();
      queryDef->destroy();
      return -1;
    }
  }
  if (outcome == NdbQuery::NextResult_error) {
    printf("FAILED (nextResult: %s)\n", query->getNdbError().message);
    query->close();
    trans->close();
    queryDef->destroy();
    return -1;
  }

  query->close();
  trans->close();
  queryDef->destroy();

  if (rowCount == 2) {
    printf("OK (%u rows)\n", rowCount);
    return 0;
  }
  printf("FAILED (expected 2, got %u)\n", rowCount);
  return -1;
}

/* ------------------------------------------------------------------ */
/* Test 13: CTE_SCAN filter + agg-feed — rejects don't reach target agg*/
/*                                                                     */
/* scanCte(0) is an aggregate leaf (setAggregation).  mainAgg sums     */
/* cte0.total.  Filter runs BEFORE the feed so rejected groups don't   */
/* contribute to the sum.                                              */
/*                                                                     */
/* Without filter, SUM(total) = 30+70+50 = 150 (COUNT=3).              */
/* With filter total > 40, SUM(total) = 70+50 = 120 (COUNT=2).         */
/*                                                                     */
/* Exercises the filter gate in cteScanAggFeed (first batch) along     */
/* with the B.2 DBSPJ AttrInfo-forwarding already present for          */
/* CTE_SCAN_REQ (no cte_scan_send release bug to fix here).            */
/* ------------------------------------------------------------------ */

static int
testCteScanFilterAggFeed(Ndb *ndb, MYSQL * /*conn*/)
{
  printf("Test 13: CTE_SCAN filter — runs before agg feed ... ");
  fflush(stdout);

  NdbDictionary::Dictionary *dict = ndb->getDictionary();
  dict->invalidateTable(CTE_SRC_TABLE);
  dict->invalidateTable(CTE_VIRTUAL_TABLE);
  const NdbDictionary::Table *srcTab = dict->getTable(CTE_SRC_TABLE);
  const NdbDictionary::Table *virtTab = dict->getTable(CTE_VIRTUAL_TABLE);

  NdbAggregator cteAgg(srcTab);
  if (!cteAgg.GroupBy("grp") || !cteAgg.LoadColumn("val", 0) ||
      !cteAgg.Sum(0, 0) || !cteAgg.Finalize()) {
    printf("FAILED (cteAgg)\n");
    return -1;
  }

  const NdbDictionary::Column *totalCol = virtTab->getColumn("total");
  NdbAggregator mainAgg(virtTab);
  if (!mainAgg.LoadLinkedColumn(1, 0, totalCol) ||
      !mainAgg.Count(0, 0) ||
      !mainAgg.Sum(1, 0) ||
      !mainAgg.Finalize()) {
    printf("FAILED (mainAgg: %s)\n", mainAgg.GetError().err_msg_);
    return -1;
  }

  Uint32 codeBuf[64];
  NdbInterpretedCode filterCode(virtTab, codeBuf,
                                sizeof(codeBuf) / sizeof(codeBuf[0]));
  Int64 threshold = 40;
  const Uint32 REJECT = 0;
  const Uint32 totalAttrId = totalCol->getColumnNo();
  if (filterCode.branch_linked_mem_ge(1, virtTab, totalAttrId,
                                       &threshold, sizeof(threshold),
                                       REJECT) != 0 ||
      filterCode.interpret_exit_ok() != 0 ||
      filterCode.def_label(REJECT) != 0 ||
      filterCode.interpret_exit_nok() != 0 ||
      filterCode.finalise() != 0) {
    printf("FAILED (build filter)\n");
    return -1;
  }

  NdbQueryBuilder *qb = NdbQueryBuilder::create();
  qb->beginCteSubtree(0);
  {
    const NdbQueryTableScanOperationDef *scan = qb->scanTable(srcTab);
    const NdbQueryOperand *key[] = { qb->linkedValue(scan, "pk"), nullptr };
    NdbQueryOptions opts;
    opts.setMatchType(NdbQueryOptions::MatchNonNull);
    opts.setAggregation(cteAgg);
    qb->readTuple(srcTab, key, &opts);
  }
  qb->endCteSubtree();
  qb->defineCte(0, srcTab, cteAgg);

  NdbQueryOptions scanOpts;
  scanOpts.setAggregation(mainAgg);
  scanOpts.setInterpretedCode(filterCode);
  if (qb->scanCte(0, 2, virtTab, &scanOpts) == nullptr) {
    printf("FAILED (scanCte: %s)\n", qb->getNdbError().message);
    qb->destroy();
    return -1;
  }

  const NdbQueryDef *queryDef = qb->prepare(ndb);
  if (queryDef == nullptr) {
    printf("FAILED (prepare: %s)\n", qb->getNdbError().message);
    qb->destroy();
    return -1;
  }
  qb->destroy();

  NdbTransaction *trans = ndb->startTransaction();
  NdbQuery *query = trans->createQuery(queryDef);
  if (trans->execute(NdbTransaction::NoCommit) != 0) {
    printf("FAILED (execute: %s)\n", trans->getNdbError().message);
    trans->close();
    queryDef->destroy();
    return -1;
  }
  NdbQuery::NextResultOutcome outcome;
  while ((outcome = query->nextResult(true)) == NdbQuery::NextResult_gotRow) {}
  if (outcome == NdbQuery::NextResult_error) {
    printf("FAILED (nextResult: %s)\n", query->getNdbError().message);
    query->close();
    trans->close();
    queryDef->destroy();
    return -1;
  }

  NdbAggregator *resultAgg = query->getAggregator();
  if (resultAgg == nullptr) {
    printf("FAILED (getAggregator)\n");
    query->close();
    trans->close();
    queryDef->destroy();
    return -1;
  }
  NdbAggregator::ResultRecord rec = resultAgg->FetchResultRecord();
  if (rec.end()) {
    printf("FAILED (no result rows)\n");
    query->close();
    trans->close();
    queryDef->destroy();
    return -1;
  }
  Int64 count = rec.FetchAggregationResult().data_int64();
  Int64 sum = rec.FetchAggregationResult().data_int64();

  query->close();
  trans->close();
  queryDef->destroy();

  if (count == 2 && sum == 120) {
    printf("OK (COUNT=%lld, SUM=%lld)\n", (long long)count, (long long)sum);
    return 0;
  }
  printf("FAILED (expected COUNT=2 SUM=120, got COUNT=%lld SUM=%lld)\n",
         (long long)count, (long long)sum);
  return -1;
}

/* ------------------------------------------------------------------ */
/* Test 14: CTE_SCAN filter — rejects every scanned group              */
/*                                                                     */
/* scanCte(0) as root with filter cte0.total > 1000 (no group matches).*/
/* Every group is rejected by cteScanEmitResults's filter gate.        */
/* CteScanConf emits numRows=0 and EndOfData=0x1 — the scan terminates */
/* cleanly with no TRANSID_AI rows.                                    */
/* ------------------------------------------------------------------ */

static int
testCteScanFilterEmptyResult(Ndb *ndb, MYSQL * /*conn*/)
{
  printf("Test 14: CTE_SCAN filter — rejects all groups ... ");
  fflush(stdout);

  NdbDictionary::Dictionary *dict = ndb->getDictionary();
  dict->invalidateTable(CTE_SRC_TABLE);
  dict->invalidateTable(CTE_VIRTUAL_TABLE);
  const NdbDictionary::Table *srcTab = dict->getTable(CTE_SRC_TABLE);
  const NdbDictionary::Table *virtTab = dict->getTable(CTE_VIRTUAL_TABLE);

  NdbAggregator cteAgg(srcTab);
  if (!cteAgg.GroupBy("grp") || !cteAgg.LoadColumn("val", 0) ||
      !cteAgg.Sum(0, 0) || !cteAgg.Finalize()) {
    printf("FAILED (cteAgg)\n");
    return -1;
  }

  Uint32 codeBuf[64];
  NdbInterpretedCode filterCode(virtTab, codeBuf,
                                sizeof(codeBuf) / sizeof(codeBuf[0]));
  Int64 threshold = 1000;
  const Uint32 REJECT = 0;
  const Uint32 totalAttrId = virtTab->getColumn("total")->getColumnNo();
  if (filterCode.branch_linked_mem_ge(1, virtTab, totalAttrId,
                                       &threshold, sizeof(threshold),
                                       REJECT) != 0 ||
      filterCode.interpret_exit_ok() != 0 ||
      filterCode.def_label(REJECT) != 0 ||
      filterCode.interpret_exit_nok() != 0 ||
      filterCode.finalise() != 0) {
    printf("FAILED (build filter)\n");
    return -1;
  }

  NdbQueryBuilder *qb = NdbQueryBuilder::create();
  qb->beginCteSubtree(0);
  {
    const NdbQueryTableScanOperationDef *scan = qb->scanTable(srcTab);
    const NdbQueryOperand *key[] = { qb->linkedValue(scan, "pk"), nullptr };
    NdbQueryOptions opts;
    opts.setMatchType(NdbQueryOptions::MatchNonNull);
    opts.setAggregation(cteAgg);
    qb->readTuple(srcTab, key, &opts);
  }
  qb->endCteSubtree();
  qb->defineCte(0, srcTab, cteAgg);

  NdbQueryOptions scanOpts;
  scanOpts.setInterpretedCode(filterCode);
  qb->scanCte(0, 2, virtTab, &scanOpts);

  const NdbQueryDef *queryDef = qb->prepare(ndb);
  if (queryDef == nullptr) {
    printf("FAILED (prepare: %s)\n", qb->getNdbError().message);
    qb->destroy();
    return -1;
  }
  qb->destroy();

  NdbTransaction *trans = ndb->startTransaction();
  NdbQuery *query = trans->createQuery(queryDef);
  const Uint32 mainOpNo = queryDef->getNoOfOperations() - 1;
  NdbQueryOperation *mainOp = query->getQueryOperation(mainOpNo);
  if (mainOp != nullptr) {
    (void)mainOp->getValue("grp");
    (void)mainOp->getValue("total");
  }

  if (trans->execute(NdbTransaction::NoCommit) != 0) {
    printf("FAILED (execute: %s)\n", trans->getNdbError().message);
    trans->close();
    queryDef->destroy();
    return -1;
  }

  Uint32 rowCount = 0;
  NdbQuery::NextResultOutcome outcome;
  while ((outcome = query->nextResult(true)) == NdbQuery::NextResult_gotRow)
    rowCount++;
  if (outcome == NdbQuery::NextResult_error) {
    printf("FAILED (nextResult: %s)\n", query->getNdbError().message);
    query->close();
    trans->close();
    queryDef->destroy();
    return -1;
  }

  query->close();
  trans->close();
  queryDef->destroy();

  if (rowCount == 0) {
    printf("OK (0 rows)\n");
    return 0;
  }
  printf("FAILED (expected 0, got %u)\n", rowCount);
  return -1;
}

/* ------------------------------------------------------------------ */
/* Test 15: CTE_SCAN filter — spans batch boundary (>256 groups)       */
/*                                                                     */
/* CTE_SCAN_AGG_FEED_BATCH = 256, so a CTE with more than 256 groups   */
/* triggers a CONTINUEB self-signal between batches.  CONTINUEB can't  */
/* carry AttrInfo — the filter program survives only because           */
/* execCTE_SCAN_REQ now caches it in a CteScanIterState pool record    */
/* keyed through theData[9].  Verify by seeding 300 unique groups and  */
/* running an aggregation over them with a filter that rejects half.   */
/*                                                                     */
/* Dataset: cte_src(pk=grp=1..300, val=2*grp).  Re-seeded inside this  */
/* test (after tests 1-14 have run against the baseline 5 rows).       */
/*                                                                     */
/* CTE:    SELECT grp, SUM(val) AS total FROM cte_src GROUP BY grp     */
/*         => 300 groups, total = 2*grp for each (val=2*grp, one row). */
/* Main:   SUM(cte0.total) scalar aggregation, fed from scanCte(0)     */
/*         with filter total >= 302 (i.e. reject when total <= 300,    */
/*         keeping grp >= 151..300 = 150 groups).                      */
/* Expected: COUNT=150, SUM = 2*(151+152+...+300) = 67650.             */
/*                                                                     */
/* Without the CONTINUEB filter-forwarding fix, batch 2 (44 groups)    */
/* would skip the filter entirely, giving COUNT/SUM that depend on    */
/* hash ordering and exceed the expected values.                       */
/* ------------------------------------------------------------------ */

static int
testCteScanFilterBatchBoundary(Ndb *ndb, MYSQL *conn)
{
  printf("Test 15: CTE_SCAN filter across batch boundary (300 groups) ... ");
  fflush(stdout);

  /* Re-seed cte_src with 300 distinct groups (bulk-insert in chunks
   * of 50 to keep per-statement size modest but setup time short). */
  if (sqlExec(conn, "DELETE FROM cte_src") != 0) {
    printf("FAILED (delete)\n");
    return -1;
  }
  char sql[4096];
  int pos = 0;
  bool first = true;
  for (int g = 1; g <= 300; g++) {
    if (first) {
      pos = snprintf(sql, sizeof(sql), "INSERT INTO cte_src VALUES ");
      first = false;
    } else {
      pos += snprintf(sql + pos, sizeof(sql) - pos, ",");
    }
    pos += snprintf(sql + pos, sizeof(sql) - pos, "(%d,%d,%d)", g, g, 2 * g);
    if (g % 50 == 0 || g == 300) {
      if (sqlExec(conn, sql) != 0) {
        printf("FAILED (seed insert at g=%d)\n", g);
        return -1;
      }
      first = true;
    }
  }

  NdbDictionary::Dictionary *dict = ndb->getDictionary();
  dict->invalidateTable(CTE_SRC_TABLE);
  dict->invalidateTable(CTE_VIRTUAL_TABLE);
  const NdbDictionary::Table *srcTab = dict->getTable(CTE_SRC_TABLE);
  const NdbDictionary::Table *virtTab = dict->getTable(CTE_VIRTUAL_TABLE);

  NdbAggregator cteAgg(srcTab);
  if (!cteAgg.GroupBy("grp") || !cteAgg.LoadColumn("val", 0) ||
      !cteAgg.Sum(0, 0) || !cteAgg.Finalize()) {
    printf("FAILED (cteAgg)\n");
    return -1;
  }

  const NdbDictionary::Column *totalCol = virtTab->getColumn("total");
  NdbAggregator mainAgg(virtTab);
  if (!mainAgg.LoadLinkedColumn(1, 0, totalCol) ||
      !mainAgg.Count(0, 0) ||
      !mainAgg.Sum(1, 0) ||
      !mainAgg.Finalize()) {
    printf("FAILED (mainAgg: %s)\n", mainAgg.GetError().err_msg_);
    return -1;
  }

  /* Filter: reject when total <= 300, i.e. keep grp >= 151. */
  Uint32 codeBuf[64];
  NdbInterpretedCode filterCode(virtTab, codeBuf,
                                sizeof(codeBuf) / sizeof(codeBuf[0]));
  Int64 threshold = 300;
  const Uint32 REJECT = 0;
  const Uint32 totalAttrId = totalCol->getColumnNo();
  if (filterCode.branch_linked_mem_ge(1, virtTab, totalAttrId,
                                       &threshold, sizeof(threshold),
                                       REJECT) != 0 ||
      filterCode.interpret_exit_ok() != 0 ||
      filterCode.def_label(REJECT) != 0 ||
      filterCode.interpret_exit_nok() != 0 ||
      filterCode.finalise() != 0) {
    printf("FAILED (build filter)\n");
    return -1;
  }

  NdbQueryBuilder *qb = NdbQueryBuilder::create();
  qb->beginCteSubtree(0);
  {
    const NdbQueryTableScanOperationDef *scan = qb->scanTable(srcTab);
    const NdbQueryOperand *key[] = { qb->linkedValue(scan, "pk"), nullptr };
    NdbQueryOptions opts;
    opts.setMatchType(NdbQueryOptions::MatchNonNull);
    opts.setAggregation(cteAgg);
    qb->readTuple(srcTab, key, &opts);
  }
  qb->endCteSubtree();
  qb->defineCte(0, srcTab, cteAgg);

  NdbQueryOptions scanOpts;
  scanOpts.setAggregation(mainAgg);
  scanOpts.setInterpretedCode(filterCode);
  if (qb->scanCte(0, 2, virtTab, &scanOpts) == nullptr) {
    printf("FAILED (scanCte: %s)\n", qb->getNdbError().message);
    qb->destroy();
    return -1;
  }

  const NdbQueryDef *queryDef = qb->prepare(ndb);
  if (queryDef == nullptr) {
    printf("FAILED (prepare: %s)\n", qb->getNdbError().message);
    qb->destroy();
    return -1;
  }
  qb->destroy();

  NdbTransaction *trans = ndb->startTransaction();
  NdbQuery *query = trans->createQuery(queryDef);
  if (trans->execute(NdbTransaction::NoCommit) != 0) {
    printf("FAILED (execute: %s)\n", trans->getNdbError().message);
    trans->close();
    queryDef->destroy();
    return -1;
  }
  NdbQuery::NextResultOutcome outcome;
  while ((outcome = query->nextResult(true)) == NdbQuery::NextResult_gotRow) {}
  if (outcome == NdbQuery::NextResult_error) {
    printf("FAILED (nextResult: %s)\n", query->getNdbError().message);
    query->close();
    trans->close();
    queryDef->destroy();
    return -1;
  }

  NdbAggregator *resultAgg = query->getAggregator();
  NdbAggregator::ResultRecord rec = resultAgg->FetchResultRecord();
  Int64 count = rec.FetchAggregationResult().data_int64();
  Int64 sum = rec.FetchAggregationResult().data_int64();

  query->close();
  trans->close();
  queryDef->destroy();

  /* Expected: 150 groups pass the filter (grp 151..300),
   *   SUM = 2*(151+152+...+300) = 2 * 33825 = 67650. */
  if (count == 150 && sum == 67650) {
    printf("OK (COUNT=%lld, SUM=%lld)\n", (long long)count, (long long)sum);
    return 0;
  }
  printf("FAILED (expected COUNT=150 SUM=67650, got COUNT=%lld SUM=%lld)\n",
         (long long)count, (long long)sum);
  return -1;
}

/* ------------------------------------------------------------------ */
/* Test 16: CTE_SCAN root, large result (600 groups), no top agg       */
/*                                                                     */
/* Exercises the DBSPJ-mediated CTE_SCAN_REQ continuation path         */
/* (T_USER_PROJECTION / FLUSH_AI → API) across multiple batches.       */
/* CteScanData::m_batchSize is 256, so 600 groups spans 3 batches;     */
/* DBSPJ echoes the scanIterI from each CTE_SCAN_CONF back as the      */
/* next REQ's scanIterI (SignalLengthContinue) so DBLQH resumes from   */
/* the saved CteScanIterState pool record instead of restarting from   */
/* bucket 0.  Without Phase 1's fix this would deliver duplicate rows  */
/* (or loop forever) once more than 256 groups are present.            */
/* ------------------------------------------------------------------ */
static int
testCteScanRootLargeResult(Ndb *ndb, MYSQL *conn)
{
  const int NUM_GROUPS = 600;
  printf("Test 16: CTE_SCAN root — large result (%d groups) ... ",
         NUM_GROUPS);
  fflush(stdout);

  /* Re-seed cte_src with NUM_GROUPS distinct groups.  Bulk-insert in
   * chunks to keep per-statement size reasonable. */
  if (sqlExec(conn, "DELETE FROM cte_src") != 0) {
    printf("FAILED (delete)\n");
    return -1;
  }
  char sql[8192];
  int pos = 0;
  bool first = true;
  for (int g = 1; g <= NUM_GROUPS; g++) {
    if (first) {
      pos = snprintf(sql, sizeof(sql), "INSERT INTO cte_src VALUES ");
      first = false;
    } else {
      pos += snprintf(sql + pos, sizeof(sql) - pos, ",");
    }
    pos += snprintf(sql + pos, sizeof(sql) - pos, "(%d,%d,%d)", g, g, g);
    if (g % 100 == 0 || g == NUM_GROUPS) {
      if (sqlExec(conn, sql) != 0) {
        printf("FAILED (seed insert at g=%d)\n", g);
        return -1;
      }
      first = true;
      pos = 0;
    }
  }

  NdbDictionary::Dictionary *dict = ndb->getDictionary();
  dict->invalidateTable(CTE_SRC_TABLE);
  dict->invalidateTable(CTE_VIRTUAL_TABLE);
  const NdbDictionary::Table *srcTab = dict->getTable(CTE_SRC_TABLE);
  const NdbDictionary::Table *virtTab = dict->getTable(CTE_VIRTUAL_TABLE);

  NdbAggregator cteAgg(srcTab);
  if (!cteAgg.GroupBy("grp") || !cteAgg.LoadColumn("val", 0) ||
      !cteAgg.Sum(0, 0) || !cteAgg.Finalize()) {
    printf("FAILED (cteAgg)\n");
    return -1;
  }

  /* Trivial accept-all filter.  The presence of an interpreted program
   * is what routes rows through cteScanEmitResults (T_USER_PROJECTION
   * path) rather than the raw-emit legacy path, matching the shape
   * Test 12 uses but without row-dropping. */
  Uint32 codeBuf[16];
  NdbInterpretedCode filterCode(virtTab, codeBuf,
                                sizeof(codeBuf) / sizeof(codeBuf[0]));
  if (filterCode.interpret_exit_ok() != 0 ||
      filterCode.finalise() != 0) {
    printf("FAILED (build filter)\n");
    return -1;
  }

  NdbQueryBuilder *qb = NdbQueryBuilder::create();
  qb->beginCteSubtree(0);
  {
    const NdbQueryTableScanOperationDef *scan = qb->scanTable(srcTab);
    const NdbQueryOperand *key[] = { qb->linkedValue(scan, "pk"), nullptr };
    NdbQueryOptions opts;
    opts.setMatchType(NdbQueryOptions::MatchNonNull);
    opts.setAggregation(cteAgg);
    qb->readTuple(srcTab, key, &opts);
  }
  qb->endCteSubtree();
  qb->defineCte(0, srcTab, cteAgg);

  /* Main query: scanCte(0) with trivial filter, NO top-level
   * aggregation.  Each group flows back to the API as TRANSID_AI via
   * FLUSH_AI. */
  NdbQueryOptions scanOpts;
  scanOpts.setInterpretedCode(filterCode);
  if (qb->scanCte(0, 2, virtTab, &scanOpts) == nullptr) {
    printf("FAILED (scanCte: %s)\n", qb->getNdbError().message);
    qb->destroy();
    return -1;
  }

  const NdbQueryDef *queryDef = qb->prepare(ndb);
  if (queryDef == nullptr) {
    printf("FAILED (prepare: %s)\n", qb->getNdbError().message);
    qb->destroy();
    return -1;
  }
  qb->destroy();

  NdbTransaction *trans = ndb->startTransaction();
  NdbQuery *query = trans->createQuery(queryDef);
  const Uint32 mainOpNo = queryDef->getNoOfOperations() - 1;
  NdbQueryOperation *mainOp = query->getQueryOperation(mainOpNo);
  NdbRecAttr *raGrp = nullptr;
  NdbRecAttr *raTotal = nullptr;
  if (mainOp != nullptr) {
    raGrp   = mainOp->getValue("grp");
    raTotal = mainOp->getValue("total");
  }

  if (trans->execute(NdbTransaction::NoCommit) != 0) {
    printf("FAILED (execute: %s)\n", trans->getNdbError().message);
    trans->close();
    queryDef->destroy();
    return -1;
  }

  /* Verify each grp in [1..NUM_GROUPS] appears exactly once and
   * total == grp (val == grp, each group has exactly one row). */
  bool seen[NUM_GROUPS + 1] = { false };
  Uint32 rowCount = 0;
  Int64 sumTotal = 0;
  NdbQuery::NextResultOutcome outcome;
  while ((outcome = query->nextResult(true)) == NdbQuery::NextResult_gotRow) {
    rowCount++;
    Int32 g = raGrp ? raGrp->int32_value() : -1;
    Int64 t = raTotal ? raTotal->int64_value() : -1;
    if (g < 1 || g > NUM_GROUPS) {
      printf("FAILED (out-of-range grp=%d)\n", g);
      query->close(); trans->close(); queryDef->destroy();
      return -1;
    }
    if (seen[g]) {
      printf("FAILED (duplicate grp=%d at row %u)\n", g, rowCount);
      query->close(); trans->close(); queryDef->destroy();
      return -1;
    }
    seen[g] = true;
    if (t != (Int64)g) {
      printf("FAILED (grp=%d total=%lld expected %d)\n",
             g, (long long)t, g);
      query->close(); trans->close(); queryDef->destroy();
      return -1;
    }
    sumTotal += t;
  }
  if (outcome == NdbQuery::NextResult_error) {
    printf("FAILED (nextResult: %s)\n", query->getNdbError().message);
    query->close(); trans->close(); queryDef->destroy();
    return -1;
  }

  query->close();
  trans->close();
  queryDef->destroy();

  /* Expected: NUM_GROUPS rows, SUM = 1+2+...+NUM_GROUPS = N*(N+1)/2 */
  const Int64 expectedSum = (Int64)NUM_GROUPS * (NUM_GROUPS + 1) / 2;
  if (rowCount == (Uint32)NUM_GROUPS && sumTotal == expectedSum) {
    printf("OK (%u rows, SUM=%lld)\n", rowCount, (long long)sumTotal);
    return 0;
  }
  printf("FAILED (expected rows=%d sum=%lld, got rows=%u sum=%lld)\n",
         NUM_GROUPS, (long long)expectedSum, rowCount, (long long)sumTotal);
  return -1;
}

/* ------------------------------------------------------------------ */
/* Test 17: CTE_SCAN root + setBatchSize, forces SCAN_NEXTREQ cycles   */
/*                                                                     */
/* 500 groups, setBatchSize(50) on the scanCte root.  Phase 2 wires    */
/* CTE_SCAN root into the standard SCAN_FRAGCONF/SCAN_NEXTREQ cycle,   */
/* so DBLQH emits 50 rows → DBSPJ sends SCAN_FRAGCONF(                 */
/* fragmentCompleted=0) → DBTC → API → SCAN_NEXTREQ →                  */
/* cte_scan_execSCAN_NEXTREQ → next CTE_SCAN_REQ (SignalLengthContinue */
/* + scanIterI).  Expect ~10 API round-trips; test verifies            */
/* correctness only — no round-trip counter surface.                   */
/* ------------------------------------------------------------------ */
static int
testCteScanRootSmallBatch(Ndb *ndb, MYSQL *conn)
{
  const int NUM_GROUPS = 500;
  const Uint32 BATCH = 50;
  printf("Test 17: CTE_SCAN root — setBatchSize(%u), %d groups ... ",
         BATCH, NUM_GROUPS);
  fflush(stdout);

  if (sqlExec(conn, "DELETE FROM cte_src") != 0) {
    printf("FAILED (delete)\n");
    return -1;
  }
  char sql[8192];
  int pos = 0;
  bool first = true;
  for (int g = 1; g <= NUM_GROUPS; g++) {
    if (first) {
      pos = snprintf(sql, sizeof(sql), "INSERT INTO cte_src VALUES ");
      first = false;
    } else {
      pos += snprintf(sql + pos, sizeof(sql) - pos, ",");
    }
    pos += snprintf(sql + pos, sizeof(sql) - pos, "(%d,%d,%d)", g, g, g);
    if (g % 100 == 0 || g == NUM_GROUPS) {
      if (sqlExec(conn, sql) != 0) {
        printf("FAILED (seed insert)\n");
        return -1;
      }
      first = true;
      pos = 0;
    }
  }

  NdbDictionary::Dictionary *dict = ndb->getDictionary();
  dict->invalidateTable(CTE_SRC_TABLE);
  dict->invalidateTable(CTE_VIRTUAL_TABLE);
  const NdbDictionary::Table *srcTab = dict->getTable(CTE_SRC_TABLE);
  const NdbDictionary::Table *virtTab = dict->getTable(CTE_VIRTUAL_TABLE);

  NdbAggregator cteAgg(srcTab);
  if (!cteAgg.GroupBy("grp") || !cteAgg.LoadColumn("val", 0) ||
      !cteAgg.Sum(0, 0) || !cteAgg.Finalize()) {
    printf("FAILED (cteAgg)\n");
    return -1;
  }

  Uint32 codeBuf[16];
  NdbInterpretedCode filterCode(virtTab, codeBuf,
                                sizeof(codeBuf) / sizeof(codeBuf[0]));
  if (filterCode.interpret_exit_ok() != 0 ||
      filterCode.finalise() != 0) {
    printf("FAILED (build filter)\n");
    return -1;
  }

  NdbQueryBuilder *qb = NdbQueryBuilder::create();
  qb->beginCteSubtree(0);
  {
    const NdbQueryTableScanOperationDef *scan = qb->scanTable(srcTab);
    const NdbQueryOperand *key[] = { qb->linkedValue(scan, "pk"), nullptr };
    NdbQueryOptions opts;
    opts.setMatchType(NdbQueryOptions::MatchNonNull);
    opts.setAggregation(cteAgg);
    qb->readTuple(srcTab, key, &opts);
  }
  qb->endCteSubtree();
  qb->defineCte(0, srcTab, cteAgg);

  NdbQueryOptions scanOpts;
  scanOpts.setInterpretedCode(filterCode);
  if (qb->scanCte(0, 2, virtTab, &scanOpts) == nullptr) {
    printf("FAILED (scanCte)\n");
    qb->destroy();
    return -1;
  }

  const NdbQueryDef *queryDef = qb->prepare(ndb);
  if (queryDef == nullptr) {
    printf("FAILED (prepare)\n");
    qb->destroy();
    return -1;
  }
  qb->destroy();

  NdbTransaction *trans = ndb->startTransaction();
  NdbQuery *query = trans->createQuery(queryDef);
  const Uint32 mainOpNo = queryDef->getNoOfOperations() - 1;
  NdbQueryOperation *mainOp = query->getQueryOperation(mainOpNo);
  NdbRecAttr *raGrp = mainOp->getValue("grp");
  NdbRecAttr *raTotal = mainOp->getValue("total");
  if (mainOp->setBatchSize(BATCH) != 0) {
    printf("FAILED (setBatchSize: %s)\n", query->getNdbError().message);
    trans->close(); queryDef->destroy();
    return -1;
  }

  if (trans->execute(NdbTransaction::NoCommit) != 0) {
    printf("FAILED (execute)\n");
    trans->close(); queryDef->destroy();
    return -1;
  }

  bool seen[NUM_GROUPS + 1] = { false };
  Uint32 rowCount = 0;
  NdbQuery::NextResultOutcome outcome;
  while ((outcome = query->nextResult(true)) == NdbQuery::NextResult_gotRow) {
    rowCount++;
    Int32 g = raGrp->int32_value();
    Int64 t = raTotal->int64_value();
    if (g < 1 || g > NUM_GROUPS || seen[g] || t != (Int64)g) {
      printf("FAILED (bad row grp=%d total=%lld at row %u)\n",
             g, (long long)t, rowCount);
      query->close(); trans->close(); queryDef->destroy();
      return -1;
    }
    seen[g] = true;
  }
  if (outcome == NdbQuery::NextResult_error) {
    printf("FAILED (nextResult: %s)\n", query->getNdbError().message);
    query->close(); trans->close(); queryDef->destroy();
    return -1;
  }

  query->close();
  trans->close();
  queryDef->destroy();

  if (rowCount != (Uint32)NUM_GROUPS) {
    printf("FAILED (expected %d rows, got %u)\n", NUM_GROUPS, rowCount);
    return -1;
  }
  printf("OK (%u rows)\n", rowCount);
  return 0;
}

/* ------------------------------------------------------------------ */
/* Test 18: CTE_SCAN root — early close mid-scan                       */
/*                                                                     */
/* Read a few rows, then close() the query before exhausting it.       */
/* This hits the user-close SCAN_NEXTREQ path (ScanFragNextReq         */
/* CloseFlag), which DBSPJ converts to abort() → cte_scan_abort →      */
/* fire-and-forget CTE_SCAN_REQ(CloseFlag) to every DBLQH holding a    */
/* CteScanIterState pool record.  Exercises the close path without    */
/* leaving pool records behind.                                        */
/* ------------------------------------------------------------------ */
static int
testCteScanRootEarlyClose(Ndb *ndb, MYSQL *conn)
{
  const int NUM_GROUPS = 200;
  const Uint32 BATCH = 20;
  const int READ_FIRST = 30;  // > 1 batch, < full scan
  printf("Test 18: CTE_SCAN root — early close after %d/%d rows ... ",
         READ_FIRST, NUM_GROUPS);
  fflush(stdout);

  if (sqlExec(conn, "DELETE FROM cte_src") != 0) {
    printf("FAILED (delete)\n");
    return -1;
  }
  char sql[4096];
  int pos = snprintf(sql, sizeof(sql), "INSERT INTO cte_src VALUES ");
  for (int g = 1; g <= NUM_GROUPS; g++) {
    pos += snprintf(sql + pos, sizeof(sql) - pos, "%s(%d,%d,%d)",
                    (g == 1 ? "" : ","), g, g, g);
  }
  if (sqlExec(conn, sql) != 0) {
    printf("FAILED (seed)\n");
    return -1;
  }

  NdbDictionary::Dictionary *dict = ndb->getDictionary();
  dict->invalidateTable(CTE_SRC_TABLE);
  dict->invalidateTable(CTE_VIRTUAL_TABLE);
  const NdbDictionary::Table *srcTab = dict->getTable(CTE_SRC_TABLE);
  const NdbDictionary::Table *virtTab = dict->getTable(CTE_VIRTUAL_TABLE);

  NdbAggregator cteAgg(srcTab);
  if (!cteAgg.GroupBy("grp") || !cteAgg.LoadColumn("val", 0) ||
      !cteAgg.Sum(0, 0) || !cteAgg.Finalize()) {
    printf("FAILED (cteAgg)\n");
    return -1;
  }

  Uint32 codeBuf[16];
  NdbInterpretedCode filterCode(virtTab, codeBuf,
                                sizeof(codeBuf) / sizeof(codeBuf[0]));
  if (filterCode.interpret_exit_ok() != 0 ||
      filterCode.finalise() != 0) {
    printf("FAILED (build filter)\n");
    return -1;
  }

  NdbQueryBuilder *qb = NdbQueryBuilder::create();
  qb->beginCteSubtree(0);
  {
    const NdbQueryTableScanOperationDef *scan = qb->scanTable(srcTab);
    const NdbQueryOperand *key[] = { qb->linkedValue(scan, "pk"), nullptr };
    NdbQueryOptions opts;
    opts.setMatchType(NdbQueryOptions::MatchNonNull);
    opts.setAggregation(cteAgg);
    qb->readTuple(srcTab, key, &opts);
  }
  qb->endCteSubtree();
  qb->defineCte(0, srcTab, cteAgg);

  NdbQueryOptions scanOpts;
  scanOpts.setInterpretedCode(filterCode);
  if (qb->scanCte(0, 2, virtTab, &scanOpts) == nullptr) {
    printf("FAILED (scanCte)\n");
    qb->destroy();
    return -1;
  }

  const NdbQueryDef *queryDef = qb->prepare(ndb);
  if (queryDef == nullptr) {
    printf("FAILED (prepare)\n");
    qb->destroy();
    return -1;
  }
  qb->destroy();

  NdbTransaction *trans = ndb->startTransaction();
  NdbQuery *query = trans->createQuery(queryDef);
  const Uint32 mainOpNo = queryDef->getNoOfOperations() - 1;
  NdbQueryOperation *mainOp = query->getQueryOperation(mainOpNo);
  mainOp->getValue("grp");
  mainOp->getValue("total");
  if (mainOp->setBatchSize(BATCH) != 0) {
    printf("FAILED (setBatchSize)\n");
    trans->close(); queryDef->destroy();
    return -1;
  }

  if (trans->execute(NdbTransaction::NoCommit) != 0) {
    printf("FAILED (execute)\n");
    trans->close(); queryDef->destroy();
    return -1;
  }

  int got = 0;
  NdbQuery::NextResultOutcome outcome =
      NdbQuery::NextResult_bufferEmpty;
  while (got < READ_FIRST &&
         (outcome = query->nextResult(true)) == NdbQuery::NextResult_gotRow) {
    got++;
  }
  if (got < READ_FIRST) {
    const NdbError &error = query->getNdbError();
    printf("FAILED (got only %d rows before close; outcome=%d, error=%d: %s)\n",
           got, static_cast<int>(outcome), error.code, error.message);
    query->close(); trans->close(); queryDef->destroy();
    return -1;
  }

  /* Close mid-scan.  Drives user-close SCAN_NEXTREQ → DBSPJ abort →
   * cte_scan_abort → close REQs to every DBLQH holding a pool record. */
  query->close();
  trans->close();
  queryDef->destroy();

  printf("OK (closed after %d/%d)\n", got, NUM_GROUPS);
  return 0;
}

/* ------------------------------------------------------------------ */
/* Test 19: real-table main scan + CTE_LOOKUP child, multi-batch       */
/*                                                                     */
/* WITH cte AS (SELECT grp, SUM(val) FROM cte_src GROUP BY grp)        */
/* SELECT s.pk, s.grp, cte.total FROM cte_src s JOIN cte ON s.grp=cte.grp */
/*                                                                     */
/* cte_src seeded with NUM_ROWS rows across NUM_GROUPS groups          */
/* (ROWS_PER_GROUP rows each, val=1).  Each group's cte.total ==       */
/* ROWS_PER_GROUP.  No explicit setBatchSize — relies on the default   */
/* batch size being < NUM_ROWS so SCAN_NEXTREQ fires.  Exercises       */
/* Phase 3.3: JoinAggregationState stays CTE_READY across scanFrag     */
/* batch pauses, so CTE_LOOKUPs keep resolving after each SCAN_NEXTREQ.*/
/* NUM_ROWS is large enough to exceed HighlyCongestedLimit (256), so   */
/* DBSPJ's congestion-control path gets exercised too — this fix      */
/* requires execCTE_LOOKUP_CONF/REF to call resumeCongestedNode (same  */
/* as lookup_countSignal does for regular LQH lookups).               */
/* ------------------------------------------------------------------ */
static int
testCteLookupMainMultiBatch(Ndb *ndb, MYSQL *conn)
{
  const int NUM_GROUPS = 100;
  const int ROWS_PER_GROUP = 10;
  const int NUM_ROWS = NUM_GROUPS * ROWS_PER_GROUP;  // 1000
  const Int64 EXPECTED_TOTAL = ROWS_PER_GROUP;  // val=1 per row
  printf("Test 19: real-root + CTE_LOOKUP child, %d rows ... ",
         NUM_ROWS);
  fflush(stdout);

  if (sqlExec(conn, "DELETE FROM cte_src") != 0) {
    printf("FAILED (delete)\n");
    return -1;
  }
  char sql[16384];
  int pos = 0;
  bool first = true;
  for (int pk = 1; pk <= NUM_ROWS; pk++) {
    int grp = ((pk - 1) % NUM_GROUPS) + 1;
    if (first) {
      pos = snprintf(sql, sizeof(sql), "INSERT INTO cte_src VALUES ");
      first = false;
    } else {
      pos += snprintf(sql + pos, sizeof(sql) - pos, ",");
    }
    pos += snprintf(sql + pos, sizeof(sql) - pos, "(%d,%d,1)", pk, grp);
    if (pk % 200 == 0 || pk == NUM_ROWS) {
      if (sqlExec(conn, sql) != 0) {
        printf("FAILED (seed at pk=%d)\n", pk);
        return -1;
      }
      first = true;
      pos = 0;
    }
  }

  NdbDictionary::Dictionary *dict = ndb->getDictionary();
  dict->invalidateTable(CTE_SRC_TABLE);
  dict->invalidateTable(CTE_VIRTUAL_TABLE);
  const NdbDictionary::Table *srcTab = dict->getTable(CTE_SRC_TABLE);
  const NdbDictionary::Table *virtTab = dict->getTable(CTE_VIRTUAL_TABLE);

  NdbAggregator cteAgg(srcTab);
  if (!cteAgg.GroupBy("grp") || !cteAgg.LoadColumn("val", 0) ||
      !cteAgg.Sum(0, 0) || !cteAgg.Finalize()) {
    printf("FAILED (cteAgg)\n");
    return -1;
  }

  NdbQueryBuilder *qb = NdbQueryBuilder::create();
  qb->beginCteSubtree(0);
  {
    const NdbQueryTableScanOperationDef *scan = qb->scanTable(srcTab);
    const NdbQueryOperand *key[] = { qb->linkedValue(scan, "pk"), nullptr };
    NdbQueryOptions opts;
    opts.setMatchType(NdbQueryOptions::MatchNonNull);
    opts.setAggregation(cteAgg);
    qb->readTuple(srcTab, key, &opts);
  }
  qb->endCteSubtree();
  qb->defineCte(0, srcTab, cteAgg);

  /* Main query: real-table scan + CTE_LOOKUP by grp. */
  const NdbQueryTableScanOperationDef *mainScan = qb->scanTable(srcTab);
  const NdbQueryOperand *cteKey[] = {
      qb->linkedValue(mainScan, "grp"), nullptr
  };
  NdbQueryOptions lookupOpts;
  lookupOpts.setMatchType(NdbQueryOptions::MatchNonNull);
  if (qb->lookupCte(0, 2, virtTab, cteKey, &lookupOpts) == nullptr) {
    printf("FAILED (lookupCte: %s)\n", qb->getNdbError().message);
    qb->destroy();
    return -1;
  }

  const NdbQueryDef *queryDef = qb->prepare(ndb);
  if (queryDef == nullptr) {
    printf("FAILED (prepare)\n");
    qb->destroy();
    return -1;
  }
  qb->destroy();

  NdbTransaction *trans = ndb->startTransaction();
  NdbQuery *query = trans->createQuery(queryDef);
  const Uint32 mainOpNo = queryDef->getNoOfOperations() - 2;  // main scan
  const Uint32 cteOpNo  = queryDef->getNoOfOperations() - 1;  // cte lookup
  NdbQueryOperation *mainOp = query->getQueryOperation(mainOpNo);
  NdbQueryOperation *cteOp  = query->getQueryOperation(cteOpNo);
  /* Request columns in attrId order — NdbReceiver matches incoming
   * attributes to the NdbRecAttr list by order, so reversing produces
   * handle_rec_attrs "attribute in wrong order" errors.
   * cte_src: pk=0, grp=1, val=2.
   * cte_virtual: grp=0, total=1.  CTE_LOOKUP's DBLQH-side emits every
   * column the virtual row has (GB keys + aggregate results), so even
   * if we only care about total, we must also receive grp. */
  NdbRecAttr *raPk  = mainOp->getValue("pk");
  NdbRecAttr *raGrp = mainOp->getValue("grp");
  (void)cteOp->getValue("grp");
  NdbRecAttr *raTotal = cteOp->getValue("total");

  if (trans->execute(NdbTransaction::NoCommit) != 0) {
    printf("FAILED (execute: %s)\n", trans->getNdbError().message);
    trans->close(); queryDef->destroy();
    return -1;
  }

  bool seenPk[NUM_ROWS + 1] = { false };
  Uint32 rowCount = 0;
  NdbQuery::NextResultOutcome outcome;
  while ((outcome = query->nextResult(true)) == NdbQuery::NextResult_gotRow) {
    rowCount++;
    Int32 pk  = raPk->int32_value();
    Int32 grp = raGrp->int32_value();
    Int64 tot = raTotal->int64_value();
    if (pk < 1 || pk > NUM_ROWS || seenPk[pk] ||
        grp != ((pk - 1) % NUM_GROUPS) + 1 || tot != EXPECTED_TOTAL) {
      printf("FAILED (bad row pk=%d grp=%d total=%lld at row %u)\n",
             pk, grp, (long long)tot, rowCount);
      query->close(); trans->close(); queryDef->destroy();
      return -1;
    }
    seenPk[pk] = true;
  }
  if (outcome == NdbQuery::NextResult_error) {
    printf("FAILED (nextResult: %s)\n", query->getNdbError().message);
    query->close(); trans->close(); queryDef->destroy();
    return -1;
  }

  query->close();
  trans->close();
  queryDef->destroy();

  if (rowCount != (Uint32)NUM_ROWS) {
    printf("FAILED (expected %d rows, got %u)\n", NUM_ROWS, rowCount);
    return -1;
  }
  printf("OK (%u rows)\n", rowCount);
  return 0;
}

/* ------------------------------------------------------------------ */
/* Test 20: chained CTEs with multi-batch main-SELECT output           */
/*                                                                     */
/* WITH                                                                */
/*   cte0 AS (SELECT grp, SUM(val) AS total FROM cte_src GROUP BY grp),*/
/*   cte1 AS (SELECT grp, SUM(total) AS total FROM cte0 GROUP BY grp)  */
/* SELECT grp, total FROM cte1                                         */
/*                                                                     */
/* cte_src: NUM_GROUPS distinct groups, 1 row each, val = grp.         */
/* cte0 = {(grp=G, total=G) for G in 1..NUM_GROUPS}                    */
/* cte1 = identity of cte0 (SUM of a singleton group sums to itself).  */
/* Main scanCte(1) with setBatchSize(50) → multiple SCAN_NEXTREQ       */
/* rounds across cte1 groups.  Exercises Phase 3.4: both cte0 and      */
/* cte1 JoinAggregationStates stay CTE_READY across main-SELECT batch  */
/* pauses.                                                             */
/* ------------------------------------------------------------------ */
static int
testCteChainedMultiBatch(Ndb *ndb, MYSQL *conn)
{
  const int NUM_GROUPS = 250;
  const Uint32 BATCH = 50;
  printf("Test 20: chained CTEs, %d groups, batch %u ... ",
         NUM_GROUPS, BATCH);
  fflush(stdout);

  if (sqlExec(conn, "DELETE FROM cte_src") != 0) {
    printf("FAILED (delete)\n");
    return -1;
  }
  char sql[8192];
  int pos = 0;
  bool first = true;
  for (int g = 1; g <= NUM_GROUPS; g++) {
    if (first) {
      pos = snprintf(sql, sizeof(sql), "INSERT INTO cte_src VALUES ");
      first = false;
    } else {
      pos += snprintf(sql + pos, sizeof(sql) - pos, ",");
    }
    pos += snprintf(sql + pos, sizeof(sql) - pos, "(%d,%d,%d)", g, g, g);
    if (g % 100 == 0 || g == NUM_GROUPS) {
      if (sqlExec(conn, sql) != 0) {
        printf("FAILED (seed)\n");
        return -1;
      }
      first = true;
      pos = 0;
    }
  }

  NdbDictionary::Dictionary *dict = ndb->getDictionary();
  dict->invalidateTable(CTE_SRC_TABLE);
  dict->invalidateTable(CTE_VIRTUAL_TABLE);
  const NdbDictionary::Table *srcTab = dict->getTable(CTE_SRC_TABLE);
  const NdbDictionary::Table *virtTab = dict->getTable(CTE_VIRTUAL_TABLE);

  /* cte0 aggregator: groups (grp, SUM(val)) off the real table. */
  NdbAggregator cte0Agg(srcTab);
  if (!cte0Agg.GroupBy("grp") || !cte0Agg.LoadColumn("val", 0) ||
      !cte0Agg.Sum(0, 0) || !cte0Agg.Finalize()) {
    printf("FAILED (cte0Agg)\n");
    return -1;
  }

  /* cte1 aggregator: reads virtual (grp, total) and SUMs total. */
  const NdbDictionary::Column *grpCol   = virtTab->getColumn("grp");
  const NdbDictionary::Column *totalCol = virtTab->getColumn("total");
  NdbAggregator cte1Agg(virtTab);
  if (!cte1Agg.GroupByLinked(0, grpCol) ||
      !cte1Agg.LoadLinkedColumn(1, 0, totalCol) ||
      !cte1Agg.Sum(0, 0) ||
      !cte1Agg.Finalize()) {
    printf("FAILED (cte1Agg)\n");
    return -1;
  }

  NdbQueryBuilder *qb = NdbQueryBuilder::create();

  /* CTE 0: scanTable(cte_src) + readTuple agg-leaf. */
  qb->beginCteSubtree(0);
  {
    const NdbQueryTableScanOperationDef *scan = qb->scanTable(srcTab);
    const NdbQueryOperand *key[] = { qb->linkedValue(scan, "pk"), nullptr };
    NdbQueryOptions opts;
    opts.setMatchType(NdbQueryOptions::MatchNonNull);
    opts.setAggregation(cte0Agg);
    qb->readTuple(srcTab, key, &opts);
  }
  qb->endCteSubtree();
  qb->defineCte(0, srcTab, cte0Agg);

  /* CTE 1: scanCte(0) agg-feeds into cte1's aggregator. */
  qb->beginCteSubtree(1);
  {
    NdbQueryOptions opts;
    opts.setAggregation(cte1Agg);
    qb->scanCte(0, 2, virtTab, &opts);
  }
  qb->endCteSubtree();
  qb->defineCte(1, virtTab, cte1Agg, /*depMask=*/(1ULL << 0));

  /* Main query: scanCte(1) — deliver cte1 rows to the API. */
  if (qb->scanCte(1, 2, virtTab) == nullptr) {
    printf("FAILED (main scanCte(1): %s)\n", qb->getNdbError().message);
    qb->destroy();
    return -1;
  }

  const NdbQueryDef *queryDef = qb->prepare(ndb);
  if (queryDef == nullptr) {
    printf("FAILED (prepare)\n");
    qb->destroy();
    return -1;
  }
  qb->destroy();

  NdbTransaction *trans = ndb->startTransaction();
  NdbQuery *query = trans->createQuery(queryDef);
  const Uint32 mainOpNo = queryDef->getNoOfOperations() - 1;
  NdbQueryOperation *mainOp = query->getQueryOperation(mainOpNo);
  NdbRecAttr *raGrp   = mainOp->getValue("grp");
  NdbRecAttr *raTotal = mainOp->getValue("total");

  if (mainOp->setBatchSize(BATCH) != 0) {
    printf("FAILED (setBatchSize: %s)\n", query->getNdbError().message);
    trans->close(); queryDef->destroy();
    return -1;
  }

  if (trans->execute(NdbTransaction::NoCommit) != 0) {
    printf("FAILED (execute: %s)\n", trans->getNdbError().message);
    trans->close(); queryDef->destroy();
    return -1;
  }

  bool seen[NUM_GROUPS + 1] = { false };
  Uint32 rowCount = 0;
  NdbQuery::NextResultOutcome outcome;
  while ((outcome = query->nextResult(true)) == NdbQuery::NextResult_gotRow) {
    rowCount++;
    Int32 g = raGrp->int32_value();
    Int64 t = raTotal->int64_value();
    if (g < 1 || g > NUM_GROUPS || seen[g] || t != (Int64)g) {
      printf("FAILED (bad row grp=%d total=%lld at row %u)\n",
             g, (long long)t, rowCount);
      query->close(); trans->close(); queryDef->destroy();
      return -1;
    }
    seen[g] = true;
  }
  if (outcome == NdbQuery::NextResult_error) {
    printf("FAILED (nextResult: %s)\n", query->getNdbError().message);
    query->close(); trans->close(); queryDef->destroy();
    return -1;
  }

  query->close();
  trans->close();
  queryDef->destroy();

  if (rowCount != (Uint32)NUM_GROUPS) {
    printf("FAILED (expected %d rows, got %u)\n", NUM_GROUPS, rowCount);
    return -1;
  }
  printf("OK (%u rows)\n", rowCount);
  return 0;
}

/* ------------------------------------------------------------------ */
/* Test 21: CTE_LOOKUP filter — inline-type opcode, numeric SUM result */
/*                                                                     */
/* Mirrors Test 6 (cte0.total > 40) but builds the filter with         */
/* branch_linked_inline_ge instead of branch_linked_mem_ge.  The new   */
/* opcode (BRANCH_MEM_OP_ARG_INLINE_TYPE = 40) carries type/length/    */
/* charset metadata inline in the program rather than indirecting      */
/* through a registered NDB tableId+attrId — required for filtering    */
/* on synthesized aggregate result types whose virtual columns are     */
/* not registered in DBTUP's tablerec[].  Server-side handler:         */
/* Dbtup::InterpreterContext::handleBranchMemOpArgInlineType.          */
/*                                                                     */
/* Same expected result as Test 6 (3 rows survive the filter): the     */
/* filter program is logically equivalent — only the encoding differs. */
/* ------------------------------------------------------------------ */

static int
testCteLookupFilterInlineTypeNumeric(Ndb *ndb, MYSQL *conn)
{
  printf("Test 21: CTE_LOOKUP filter (inline-type, numeric SUM) ... ");
  fflush(stdout);

  /* Tests 19 and 20 reseed cte_src with thousands of rows for their
   * multi-batch coverage and don't restore the original 5-row
   * dataset.  Reseed to the same data insertTestData uses so the
   * expected row count below stays meaningful. */
  if (sqlExec(conn, "DELETE FROM cte_src") != 0 ||
      sqlExec(conn,
              "INSERT INTO cte_src VALUES "
              "(1,1,10),(2,1,20),(3,2,30),(4,2,40),(5,3,50)") != 0) {
    printf("FAILED (reseed cte_src)\n");
    return -1;
  }

  NdbDictionary::Dictionary *dict = ndb->getDictionary();
  dict->invalidateTable(CTE_SRC_TABLE);
  dict->invalidateTable(CTE_VIRTUAL_TABLE);
  const NdbDictionary::Table *srcTab = dict->getTable(CTE_SRC_TABLE);
  const NdbDictionary::Table *virtTab = dict->getTable(CTE_VIRTUAL_TABLE);
  if (srcTab == nullptr || virtTab == nullptr) {
    printf("FAILED (table lookup: %s)\n", dict->getNdbError().message);
    return -1;
  }

  /* CTE 0 = GROUP BY grp, SUM(val) */
  NdbAggregator cteAgg(srcTab);
  if (!cteAgg.GroupBy("grp") ||
      !cteAgg.LoadColumn("val", 0) ||
      !cteAgg.Sum(0, 0) ||
      !cteAgg.Finalize()) {
    printf("FAILED (cteAgg: %s)\n", cteAgg.GetError().err_msg_);
    return -1;
  }

  /* Build filter via the inline-type opcode.  No virtTab indirection;
   * type/length/charset are encoded directly in the program. */
  Uint32 codeBuf[64];
  NdbInterpretedCode filterCode(/*table=*/nullptr, codeBuf,
                                sizeof(codeBuf) / sizeof(codeBuf[0]));
  Int64 threshold = 40;
  const Uint32 REJECT = 0;
  const Uint32 typeId =
      static_cast<Uint32>(NdbDictionary::Column::Bigint);
  const Uint32 columnSizeBytes = 8;  /* SUM result is Uint64-encoded */
  const Uint32 csNumber = 0;          /* numeric, no charset */
  if (filterCode.branch_linked_inline_ge(
          /*position=*/1, typeId, columnSizeBytes, csNumber,
          &threshold, sizeof(threshold), REJECT) != 0 ||
      filterCode.interpret_exit_ok() != 0 ||
      filterCode.def_label(REJECT) != 0 ||
      filterCode.interpret_exit_nok() != 0 ||
      filterCode.finalise() != 0) {
    printf("FAILED (build filter: %s)\n", filterCode.getNdbError().message);
    return -1;
  }

  NdbQueryBuilder *qb = NdbQueryBuilder::create();
  if (qb == nullptr) { printf("FAILED (create)\n"); return -1; }

  qb->beginCteSubtree(0);
  const NdbQueryTableScanOperationDef *cteScanOp = qb->scanTable(srcTab);
  if (cteScanOp == nullptr) {
    printf("FAILED (CTE scan: %s)\n", qb->getNdbError().message);
    qb->destroy();
    return -1;
  }
  const NdbQueryOperand *cteJoinKey[] = {
      qb->linkedValue(cteScanOp, "pk"), nullptr
  };
  NdbQueryOptions cteLeafOpts;
  cteLeafOpts.setMatchType(NdbQueryOptions::MatchNonNull);
  cteLeafOpts.setAggregation(cteAgg);
  if (qb->readTuple(srcTab, cteJoinKey, &cteLeafOpts) == nullptr) {
    printf("FAILED (CTE leaf: %s)\n", qb->getNdbError().message);
    qb->destroy();
    return -1;
  }
  qb->endCteSubtree();
  if (qb->defineCte(0, srcTab, cteAgg) != 0) {
    printf("FAILED (defineCte)\n");
    qb->destroy();
    return -1;
  }

  const NdbQueryTableScanOperationDef *mainScanOp = qb->scanTable(srcTab);
  if (mainScanOp == nullptr) {
    printf("FAILED (main scan: %s)\n", qb->getNdbError().message);
    qb->destroy();
    return -1;
  }
  const NdbQueryOperand *cteKey[] = {
      qb->linkedValue(mainScanOp, "grp"), nullptr
  };
  NdbQueryOptions cteLookupOpts;
  cteLookupOpts.setMatchType(NdbQueryOptions::MatchNonNull);
  cteLookupOpts.setInterpretedCode(filterCode);
  if (qb->lookupCte(0, 2, virtTab, cteKey, &cteLookupOpts) == nullptr) {
    printf("FAILED (lookupCte: %s)\n", qb->getNdbError().message);
    qb->destroy();
    return -1;
  }

  const NdbQueryDef *queryDef = qb->prepare(ndb);
  if (queryDef == nullptr) {
    printf("FAILED (prepare: %s)\n", qb->getNdbError().message);
    qb->destroy();
    return -1;
  }
  qb->destroy();

  NdbTransaction *trans = ndb->startTransaction();
  if (trans == nullptr) {
    printf("FAILED (startTransaction)\n");
    queryDef->destroy();
    return -1;
  }
  NdbQuery *query = trans->createQuery(queryDef);
  if (query == nullptr) {
    printf("FAILED (createQuery: %s)\n", trans->getNdbError().message);
    trans->close();
    queryDef->destroy();
    return -1;
  }

  NdbQueryOperation *mainQOp = query->getQueryOperation(3U);
  NdbQueryOperation *cteQOp  = query->getQueryOperation(4U);
  NdbRecAttr *raGrp = nullptr;
  if (mainQOp != nullptr) raGrp = mainQOp->getValue("grp");
  if (cteQOp != nullptr) {
    (void)cteQOp->getValue("grp");
    (void)cteQOp->getValue("total");
  }

  if (trans->execute(NdbTransaction::NoCommit) != 0) {
    const NdbError &tErr = trans->getNdbError();
    const NdbError &qErr = query->getNdbError();
    printf("FAILED (execute: trans %d:%s, query %d:%s)\n",
           tErr.code, tErr.message, qErr.code, qErr.message);
    trans->close();
    queryDef->destroy();
    return -1;
  }

  Uint32 rowCount = 0;
  NdbQuery::NextResultOutcome outcome;
  while ((outcome = query->nextResult(true)) == NdbQuery::NextResult_gotRow) {
    rowCount++;
    if (raGrp != nullptr) V("  row: main.grp=%d\n", raGrp->int32_value());
  }
  if (outcome == NdbQuery::NextResult_error) {
    printf("FAILED (nextResult: %s)\n", query->getNdbError().message);
    query->close();
    trans->close();
    queryDef->destroy();
    return -1;
  }

  query->close();
  trans->close();
  queryDef->destroy();

  /* Same expected count as Test 6: cte_src has 5 rows; CTE groups
   * are grp=1/total=30, grp=2/total=70, grp=3/total=50.  Filter
   * total > 40 keeps grp=2 and grp=3.  Main scan over cte_src has
   * pk=1/grp=1 (reject), pk=2/grp=1 (reject), pk=3/grp=2 (match),
   * pk=4/grp=2 (match), pk=5/grp=3 (match) → 3 surviving main rows. */
  if (rowCount == 3) {
    printf("OK (%u rows)\n", rowCount);
    return 0;
  }
  printf("FAILED (expected 3 rows, got %u)\n", rowCount);
  return -1;
}

/* The compare of runInlineFilter's filter: the type, column size and
 * collation of its inline type word, and its constant. */
struct InlineCompare {
  Uint32 typeId;
  Uint32 columnSize;
  Uint32 csNumber;
  const char *value;
  Uint32 valueLen;
};

/*
 * runInlineFilter — the query of Test 22:
 *   WITH c AS (SELECT tag, COUNT(*) AS n FROM filter_src GROUP BY tag)
 *   SELECT COUNT(*) FROM filter_src m JOIN c ON c.tag = m.tag
 *   WHERE c.tag = 'beta'
 * with the WHERE as a filter on the CTE_LOOKUP: branch_linked_inline_ne
 * of position 0 (the CHAR(8) GROUP BY key) as filterCmp says.  The
 * virtual table's tag column has tagCharset, the collation of
 * filter_src.tag.
 *
 * Returns 0 with *countOut set when the query succeeded, 1 with
 * *errorOut set when it failed, -1 when it could not be built (the
 * reason is printed).
 */
static int
runInlineFilter(Ndb *ndb, const NdbDictionary::Table *srcTab,
                CHARSET_INFO *tagCharset, const InlineCompare &filterCmp,
                const char *label, Int64 *countOut, int *errorOut)
{
  /* Build the CTE virt-table in memory.  Schema mirrors the CTE
   * outputs: [tag CHAR(8) PK, n BIGINT].  No MySQL-side CREATE
   * TABLE — the inline-type filter opcode resolves type and
   * charset from inline metadata, so DBTUP does not need to
   * find this table in tablerec[]. */
  NdbDictionary::Table virtTabSyn("__cte_text_virt");
  {
    NdbDictionary::Column tagCol;
    tagCol.setName("tag");
    tagCol.setType(NdbDictionary::Column::Char);
    tagCol.setLength(8);
    tagCol.setCharset(tagCharset);
    tagCol.setPrimaryKey(true);
    tagCol.setNullable(false);
    virtTabSyn.addColumn(tagCol);

    NdbDictionary::Column nCol;
    nCol.setName("n");
    nCol.setType(NdbDictionary::Column::Bigunsigned);
    nCol.setLength(1);
    nCol.setPrimaryKey(false);
    nCol.setNullable(true);
    virtTabSyn.addColumn(nCol);
  }
  /* aggregate() finalises Table-level metadata (PK count etc.) which
   * addColumn does NOT auto-update.  Without this lookupCte's key-count
   * check rejects with QRY_TOO_MANY_KEY_VALUES because
   * getNoOfPrimaryKeys() still reports 0.  Same reason build_cte_
   * virtual_tables() in RonSQL calls aggregate() after addColumn. */
  {
    NdbError vtErr;
    if (virtTabSyn.aggregate(vtErr) != 0) {
      printf("FAILED (%s virtTab aggregate: %d %s)\n", label,
             vtErr.code, vtErr.message);
      return -1;
    }
  }
  const NdbDictionary::Table *virtTab = &virtTabSyn;

  /* CTE 0 = GROUP BY tag, COUNT(*) FROM filter_src */
  NdbAggregator cteAgg(srcTab);
  if (!cteAgg.GroupBy("tag") ||
      !cteAgg.LoadUint64(1, 0) ||
      !cteAgg.Count(0, 0) ||
      !cteAgg.Finalize()) {
    printf("FAILED (%s cteAgg: %s)\n", label, cteAgg.GetError().err_msg_);
    return -1;
  }

  /* Main aggregator: COUNT(*) over CTE_LOOKUP-matched main rows.
   * No GROUP BY → single result record carrying the count. */
  NdbAggregator mainAgg(srcTab);
  if (!mainAgg.LoadUint64(1, 0) ||
      !mainAgg.Count(0, 0) ||
      !mainAgg.Finalize()) {
    printf("FAILED (%s mainAgg: %s)\n", label,
           mainAgg.GetError().err_msg_);
    return -1;
  }

  /* Build filter via inline-type opcode.  Position 0 is the GB key
   * (tag) — buildCteLinkedBuffer copies GB-key bytes verbatim, so
   * the linked-buffer slot stores 8 bytes of CHAR(8) latin1 data. */
  Uint32 codeBuf[64];
  NdbInterpretedCode filterCode(/*table=*/nullptr, codeBuf,
                                sizeof(codeBuf) / sizeof(codeBuf[0]));
  const Uint32 REJECT = 0;
  if (filterCode.branch_linked_inline_ne(
          /*position=*/0, filterCmp.typeId, filterCmp.columnSize,
          filterCmp.csNumber, filterCmp.value, filterCmp.valueLen,
          REJECT) != 0 ||
      filterCode.interpret_exit_ok() != 0 ||
      filterCode.def_label(REJECT) != 0 ||
      filterCode.interpret_exit_nok() != 0 ||
      filterCode.finalise() != 0) {
    printf("FAILED (%s build filter: %s)\n", label,
           filterCode.getNdbError().message);
    return -1;
  }

  NdbQueryBuilder *qb = NdbQueryBuilder::create();
  if (qb == nullptr) { printf("FAILED (%s create)\n", label); return -1; }

  qb->beginCteSubtree(0);
  const NdbQueryTableScanOperationDef *cteScanOp = qb->scanTable(srcTab);
  if (cteScanOp == nullptr) {
    printf("FAILED (%s CTE scan: %s)\n", label, qb->getNdbError().message);
    qb->destroy();
    return -1;
  }
  const NdbQueryOperand *cteJoinKey[] = {
      qb->linkedValue(cteScanOp, "pk"), nullptr
  };
  NdbQueryOptions cteLeafOpts;
  cteLeafOpts.setMatchType(NdbQueryOptions::MatchNonNull);
  cteLeafOpts.setAggregation(cteAgg);
  if (qb->readTuple(srcTab, cteJoinKey, &cteLeafOpts) == nullptr) {
    printf("FAILED (%s CTE leaf: %s)\n", label, qb->getNdbError().message);
    qb->destroy();
    return -1;
  }
  qb->endCteSubtree();
  if (qb->defineCte(0, srcTab, cteAgg) != 0) {
    printf("FAILED (%s defineCte)\n", label);
    qb->destroy();
    return -1;
  }

  /* Main: scan filter_src; lookupCte by tag. */
  const NdbQueryTableScanOperationDef *mainScanOp = qb->scanTable(srcTab);
  if (mainScanOp == nullptr) {
    printf("FAILED (%s main scan: %s)\n", label, qb->getNdbError().message);
    qb->destroy();
    return -1;
  }
  const NdbQueryOperand *cteKey[] = {
      qb->linkedValue(mainScanOp, "tag"), nullptr
  };
  NdbQueryOptions cteLookupOpts;
  cteLookupOpts.setMatchType(NdbQueryOptions::MatchNonNull);
  cteLookupOpts.setInterpretedCode(filterCode);
  cteLookupOpts.setAggregation(mainAgg);
  if (qb->lookupCte(0, 2, virtTab, cteKey, &cteLookupOpts) == nullptr) {
    printf("FAILED (%s lookupCte: %s)\n", label, qb->getNdbError().message);
    qb->destroy();
    return -1;
  }

  const NdbQueryDef *queryDef = qb->prepare(ndb);
  if (queryDef == nullptr) {
    printf("FAILED (%s prepare: %s)\n", label, qb->getNdbError().message);
    qb->destroy();
    return -1;
  }
  qb->destroy();

  NdbTransaction *trans = ndb->startTransaction();
  if (trans == nullptr) {
    printf("FAILED (%s startTransaction)\n", label);
    queryDef->destroy();
    return -1;
  }
  NdbQuery *query = trans->createQuery(queryDef);
  if (query == nullptr) {
    printf("FAILED (%s createQuery: %s)\n", label,
           trans->getNdbError().message);
    trans->close();
    queryDef->destroy();
    return -1;
  }

  bool sawError = false;
  int errorCode = 0;
  if (trans->execute(NdbTransaction::NoCommit) != 0) {
    sawError = true;
    errorCode = trans->getNdbError().code;
    V("\n  %s execute error: trans %d: %s, query %d: %s", label, errorCode,
      trans->getNdbError().message, query->getNdbError().code,
      query->getNdbError().message);
  } else {
    /* Drain to make the aggregator finalise its result. */
    NdbQuery::NextResultOutcome outcome;
    while ((outcome = query->nextResult(true)) ==
           NdbQuery::NextResult_gotRow) {
      /* nothing — main aggregator carries the count */
    }
    if (outcome == NdbQuery::NextResult_error) {
      sawError = true;
      errorCode = query->getNdbError().code;
      V("\n  %s drain error: %d: %s", label, errorCode,
        query->getNdbError().message);
    }
  }

  Int64 count = -1;
  if (!sawError) {
    NdbAggregator *resultAgg = query->getAggregator();
    if (resultAgg == nullptr) {
      printf("FAILED (%s getAggregator)\n", label);
      query->close();
      trans->close();
      queryDef->destroy();
      return -1;
    }
    NdbAggregator::ResultRecord rec = resultAgg->FetchResultRecord();
    if (!rec.end()) {
      NdbAggregator::Result countRes = rec.FetchAggregationResult();
      count = countRes.data_int64();
    }
  }

  query->close();
  trans->close();
  queryDef->destroy();

  if (sawError) {
    *errorOut = errorCode;
    return 1;
  }
  *countOut = count;
  return 0;
}

/* runInlineFilter with the filter of Test 22: tag = 'beta' as a CHAR(8)
 * of collation filterCsNumber, the constant padded to 8 bytes. */
static int
runInlineCharFilter(Ndb *ndb, const NdbDictionary::Table *srcTab,
                    CHARSET_INFO *tagCharset, Uint32 filterCsNumber,
                    const char *label, Int64 *countOut, int *errorOut)
{
  const InlineCompare filterCmp = {
      static_cast<Uint32>(NdbDictionary::Column::Char),
      8,  /* CHAR(8) is fixed 8 bytes */
      filterCsNumber, "beta    ", 8};
  return runInlineFilter(ndb, srcTab, tagCharset, filterCmp, label,
                         countOut, errorOut);
}

/* filter_src and the charset of its CHAR(8) column tag, for Tests 22,
 * 33 and 35.  Prints the reason and returns false when either is
 * missing. */
static bool
getFilterSrcTag(Ndb *ndb, const NdbDictionary::Table **srcTabOut,
                CHARSET_INFO **tagCharsetOut)
{
  NdbDictionary::Dictionary *dict = ndb->getDictionary();
  dict->invalidateTable(SRC_TABLE);
  const NdbDictionary::Table *srcTab = dict->getTable(SRC_TABLE);
  if (srcTab == nullptr) {
    printf("FAILED (filter_src lookup: %s)\n", dict->getNdbError().message);
    return false;
  }
  const NdbDictionary::Column *tagSrcCol = srcTab->getColumn("tag");
  if (tagSrcCol == nullptr) {
    printf("FAILED (filter_src.tag lookup)\n");
    return false;
  }
  CHARSET_INFO *tagCharset = tagSrcCol->getCharset();
  if (tagCharset == nullptr) {
    printf("FAILED (filter_src.tag has no charset)\n");
    return false;
  }
  *srcTabOut = srcTab;
  *tagCharsetOut = tagCharset;
  return true;
}

/* ------------------------------------------------------------------ */
/* Test 22: CTE_LOOKUP filter — inline-type opcode, CHAR GB key        */
/*                                                                     */
/* Architectural validation for the inline-type opcode's charset       */
/* round-trip (csNumber → all_charsets[csNumber] in DBTUP).            */
/*                                                                     */
/* Builds a CTE over filter_src (which has a CHAR(8) latin1 column     */
/* `tag`):                                                             */
/*   SELECT tag, COUNT(*) FROM filter_src GROUP BY tag                 */
/* The CTE virt-table is constructed *in memory* (not registered in    */
/* MySQL / NDB dictionary) — the whole point of the inline-type        */
/* opcode is that DBTUP doesn't need a registered tableId for type     */
/* resolution.  RonSQL already uses synthetic virt tables routinely    */
/* (build_cte_virtual_tables); this test mirrors that pattern at the   */
/* block-test layer.                                                   */
/*                                                                     */
/* Result delivery is via aggregator (query->getAggregator()), not     */
/* per-row nextResult.  RonSQL's CTE queries take the same path        */
/* because synthetic virt-table columns leave m_attrSize=0 (no         */
/* public NdbDictionary API populates it from setType+setLength), so   */
/* NdbReceiver's row-buffer sizing (which uses getSizeInBytes()) is    */
/* undersized on the per-row delivery path.  The aggregator-delivery   */
/* path bypasses that buffer entirely, matching the architectural      */
/* shape RonSQL already exercises.  Main aggregator: COUNT(*).         */
/*                                                                     */
/* Filter: tag = 'beta'.  CHAR(8) latin1 → typeId=Char, columnSize=8,  */
/* csNumber=tag's source charset id.  Constant 'beta' padded to 8      */
/* bytes with spaces (PAD-SPACE collation, same as Test 4).            */
/*                                                                     */
/* Expected COUNT: 2 (the two 'beta' rows in filter_src).              */
/* ------------------------------------------------------------------ */

static int
testCteLookupFilterInlineTypeChar(Ndb *ndb, MYSQL * /*conn*/)
{
  printf("Test 22: CTE_LOOKUP filter (inline-type, CHAR GB key) ... ");
  fflush(stdout);

  const NdbDictionary::Table *srcTab = nullptr;
  CHARSET_INFO *tagCharset = nullptr;
  if (!getFilterSrcTag(ndb, &srcTab, &tagCharset)) return -1;

  Int64 count = -1;
  int error = 0;
  const int rc = runInlineCharFilter(ndb, srcTab, tagCharset,
                                     (Uint32)tagCharset->number, "Test 22",
                                     &count, &error);
  if (rc < 0) return -1;
  if (rc != 0) {
    printf("FAILED (query error %d)\n", error);
    return -1;
  }

  /* filter_src has 6 rows; 2 of them have tag='beta'.  CTE has
   * 3 groups (alpha/beta/gamma); filter accepts only 'beta'.
   * So exactly 2 main rows satisfy MatchNonNull → COUNT=2. */
  if (count == 2) {
    printf("OK (COUNT=%lld)\n", (long long)count);
    return 0;
  }
  printf("FAILED (expected COUNT=2, got %lld)\n", (long long)count);
  return -1;
}

/* ------------------------------------------------------------------ */
/* Test 23: CTE_LOOKUP filter — inline-type opcode, MAX(int) result    */
/*                                                                     */
/* Validation for the MIN/MAX virt-type widening change                */
/* (cte_filter_phase_d2.md): RonSQL widens MIN/MAX over int sources    */
/* to Bigint/Bigunsigned to match the 8-byte AggResItem.value wire     */
/* format.  This test exercises the same encoding directly via         */
/* NdbInterpretedCode — same shape as Test 21 but with Max in place    */
/* of Sum.                                                             */
/*                                                                     */
/* CTE: GROUP BY grp, MAX(val).  cte_src groups: grp=1 max=20,         */
/* grp=2 max=40, grp=3 max=50.  Filter MAX > 30 keeps grp=2 and        */
/* grp=3.  Main scan over cte_src has 5 rows distributed 2/2/1, so     */
/* 3 surviving main rows after the lookupCte filter.                   */
/* ------------------------------------------------------------------ */

static int
testCteLookupFilterInlineTypeMax(Ndb *ndb, MYSQL *conn)
{
  printf("Test 23: CTE_LOOKUP filter (inline-type, numeric MAX) ... ");
  fflush(stdout);

  /* Reseed cte_src to the original 5-row dataset (Tests 19/20 leave
   * thousands of rows behind). */
  if (sqlExec(conn, "DELETE FROM cte_src") != 0 ||
      sqlExec(conn,
              "INSERT INTO cte_src VALUES "
              "(1,1,10),(2,1,20),(3,2,30),(4,2,40),(5,3,50)") != 0) {
    printf("FAILED (reseed cte_src)\n");
    return -1;
  }

  NdbDictionary::Dictionary *dict = ndb->getDictionary();
  dict->invalidateTable(CTE_SRC_TABLE);
  dict->invalidateTable(CTE_VIRTUAL_TABLE);
  const NdbDictionary::Table *srcTab = dict->getTable(CTE_SRC_TABLE);
  const NdbDictionary::Table *virtTab = dict->getTable(CTE_VIRTUAL_TABLE);
  if (srcTab == nullptr || virtTab == nullptr) {
    printf("FAILED (table lookup: %s)\n", dict->getNdbError().message);
    return -1;
  }

  /* CTE 0 = GROUP BY grp, MAX(val) */
  NdbAggregator cteAgg(srcTab);
  if (!cteAgg.GroupBy("grp") ||
      !cteAgg.LoadColumn("val", 0) ||
      !cteAgg.Max(0, 0) ||
      !cteAgg.Finalize()) {
    printf("FAILED (cteAgg: %s)\n", cteAgg.GetError().err_msg_);
    return -1;
  }

  /* Build filter via the inline-type opcode.  MAX(int) results are
   * written into the linked-attr buffer as 8-byte Uint64 — same
   * encoding as SUM, validating the widening claim that
   * Dblqh::cteLookupEmitResult writes 8 bytes regardless of source
   * type. */
  Uint32 codeBuf[64];
  NdbInterpretedCode filterCode(/*table=*/nullptr, codeBuf,
                                sizeof(codeBuf) / sizeof(codeBuf[0]));
  Int64 threshold = 30;
  const Uint32 REJECT = 0;
  const Uint32 typeId =
      static_cast<Uint32>(NdbDictionary::Column::Bigint);
  const Uint32 columnSizeBytes = 8;
  const Uint32 csNumber = 0;
  if (filterCode.branch_linked_inline_ge(
          /*position=*/1, typeId, columnSizeBytes, csNumber,
          &threshold, sizeof(threshold), REJECT) != 0 ||
      filterCode.interpret_exit_ok() != 0 ||
      filterCode.def_label(REJECT) != 0 ||
      filterCode.interpret_exit_nok() != 0 ||
      filterCode.finalise() != 0) {
    printf("FAILED (build filter: %s)\n", filterCode.getNdbError().message);
    return -1;
  }

  NdbQueryBuilder *qb = NdbQueryBuilder::create();
  if (qb == nullptr) { printf("FAILED (create)\n"); return -1; }

  qb->beginCteSubtree(0);
  const NdbQueryTableScanOperationDef *cteScanOp = qb->scanTable(srcTab);
  if (cteScanOp == nullptr) {
    printf("FAILED (CTE scan: %s)\n", qb->getNdbError().message);
    qb->destroy();
    return -1;
  }
  const NdbQueryOperand *cteJoinKey[] = {
      qb->linkedValue(cteScanOp, "pk"), nullptr
  };
  NdbQueryOptions cteLeafOpts;
  cteLeafOpts.setMatchType(NdbQueryOptions::MatchNonNull);
  cteLeafOpts.setAggregation(cteAgg);
  if (qb->readTuple(srcTab, cteJoinKey, &cteLeafOpts) == nullptr) {
    printf("FAILED (CTE leaf: %s)\n", qb->getNdbError().message);
    qb->destroy();
    return -1;
  }
  qb->endCteSubtree();
  if (qb->defineCte(0, srcTab, cteAgg) != 0) {
    printf("FAILED (defineCte)\n");
    qb->destroy();
    return -1;
  }

  const NdbQueryTableScanOperationDef *mainScanOp = qb->scanTable(srcTab);
  if (mainScanOp == nullptr) {
    printf("FAILED (main scan: %s)\n", qb->getNdbError().message);
    qb->destroy();
    return -1;
  }
  const NdbQueryOperand *cteKey[] = {
      qb->linkedValue(mainScanOp, "grp"), nullptr
  };
  NdbQueryOptions cteLookupOpts;
  cteLookupOpts.setMatchType(NdbQueryOptions::MatchNonNull);
  cteLookupOpts.setInterpretedCode(filterCode);
  if (qb->lookupCte(0, 2, virtTab, cteKey, &cteLookupOpts) == nullptr) {
    printf("FAILED (lookupCte: %s)\n", qb->getNdbError().message);
    qb->destroy();
    return -1;
  }

  const NdbQueryDef *queryDef = qb->prepare(ndb);
  if (queryDef == nullptr) {
    printf("FAILED (prepare: %s)\n", qb->getNdbError().message);
    qb->destroy();
    return -1;
  }
  qb->destroy();

  NdbTransaction *trans = ndb->startTransaction();
  if (trans == nullptr) {
    printf("FAILED (startTransaction)\n");
    queryDef->destroy();
    return -1;
  }
  NdbQuery *query = trans->createQuery(queryDef);
  if (query == nullptr) {
    printf("FAILED (createQuery: %s)\n", trans->getNdbError().message);
    trans->close();
    queryDef->destroy();
    return -1;
  }

  NdbQueryOperation *mainQOp = query->getQueryOperation(3U);
  NdbQueryOperation *cteQOp  = query->getQueryOperation(4U);
  NdbRecAttr *raGrp = nullptr;
  if (mainQOp != nullptr) raGrp = mainQOp->getValue("grp");
  if (cteQOp != nullptr) {
    (void)cteQOp->getValue("grp");
    (void)cteQOp->getValue("total");  /* virt-table column 1 carries MAX */
  }

  if (trans->execute(NdbTransaction::NoCommit) != 0) {
    const NdbError &tErr = trans->getNdbError();
    const NdbError &qErr = query->getNdbError();
    printf("FAILED (execute: trans %d:%s, query %d:%s)\n",
           tErr.code, tErr.message, qErr.code, qErr.message);
    trans->close();
    queryDef->destroy();
    return -1;
  }

  Uint32 rowCount = 0;
  NdbQuery::NextResultOutcome outcome;
  while ((outcome = query->nextResult(true)) == NdbQuery::NextResult_gotRow) {
    rowCount++;
    if (raGrp != nullptr) V("  row: main.grp=%d\n", raGrp->int32_value());
  }
  if (outcome == NdbQuery::NextResult_error) {
    printf("FAILED (nextResult: %s)\n", query->getNdbError().message);
    query->close();
    trans->close();
    queryDef->destroy();
    return -1;
  }

  query->close();
  trans->close();
  queryDef->destroy();

  /* CTE groups: grp=1 max=20 (reject), grp=2 max=40 (keep), grp=3
   * max=50 (keep).  Main scan rows: pk=1/grp=1 (reject), pk=2/grp=1
   * (reject), pk=3/grp=2 (match), pk=4/grp=2 (match), pk=5/grp=3
   * (match) → 3 surviving rows. */
  if (rowCount == 3) {
    printf("OK (%u rows)\n", rowCount);
    return 0;
  }
  printf("FAILED (expected 3 rows, got %u)\n", rowCount);
  return -1;
}

/* ------------------------------------------------------------------ */
/* Test 24: CTE_LOOKUP filter — BRANCH_LINKED_OP_LINKED string         */
/*          column-vs-column (cte_output_string_colvscol_plan.md S1)   */
/*                                                                     */
/* CTE: SELECT grp, MIN(tag) AS mn, MAX(tag) AS mx                     */
/*      FROM filter_src GROUP BY grp                                   */
/* filter_src is reseeded so tag varies within some groups:            */
/*   grp=1: alpha/delta        -> mn < mx  (2 main rows)               */
/*   grp=2: beta/beta          -> mn = mx  (2 main rows)               */
/*   grp=3: gamma/omega/kappa  -> mn < mx  (3 main rows)               */
/*                                                                     */
/* Two sub-cases run the same query shape with different filters on    */
/* the CTE_LOOKUP op, comparing buffer positions 1 (mn) and 2 (mx)     */
/* directly via the new one-instruction BRANCH_LINKED_OP_LINKED:       */
/*   (a) accept mn < mx  -> reject via branch_linked_linked_le         */
/*       (inverted convention: _le branches when L >= R) -> COUNT=5    */
/*   (b) accept mn = mx  -> reject via branch_linked_linked_ne         */
/*       -> COUNT=2                                                    */
/* Result delivery via aggregator (COUNT(*) main agg), as in Test 22.  */
/* ------------------------------------------------------------------ */

static int
testCteLookupFilterLinkedLinkedString(Ndb *ndb, MYSQL *conn)
{
  printf("Test 24: CTE_LOOKUP filter (linked-vs-linked string) ... ");
  fflush(stdout);

  /* Reseed filter_src with per-group tag variety (the default seed
   * has one distinct tag per group, making mn == mx everywhere). */
  if (sqlExec(conn, "DELETE FROM filter_src") != 0 ||
      sqlExec(conn,
              "INSERT INTO filter_src VALUES "
              "(1,1,10,'alpha'),(2,1,20,'delta'),"
              "(3,2,30,'beta'), (4,2,40,'beta'),"
              "(5,3,50,'gamma'),(6,3,60,'omega'),(7,3,70,'kappa')") != 0) {
    printf("FAILED (reseed filter_src)\n");
    return -1;
  }

  NdbDictionary::Dictionary *dict = ndb->getDictionary();
  dict->invalidateTable(SRC_TABLE);
  const NdbDictionary::Table *srcTab = dict->getTable(SRC_TABLE);
  if (srcTab == nullptr) {
    printf("FAILED (filter_src lookup: %s)\n", dict->getNdbError().message);
    return -1;
  }
  const NdbDictionary::Column *tagSrcCol = srcTab->getColumn("tag");
  if (tagSrcCol == nullptr) {
    printf("FAILED (filter_src.tag lookup)\n");
    return -1;
  }
  CHARSET_INFO *tagCharset = tagSrcCol->getCharset();
  if (tagCharset == nullptr) {
    printf("FAILED (filter_src.tag has no charset)\n");
    return -1;
  }
  const Uint32 csNumber = (Uint32)tagCharset->number;

  /* In-memory virt table: [grp INT PK, mn CHAR(8), mx CHAR(8)] —
   * same synthetic-table pattern as Test 22. */
  NdbDictionary::Table virtTabSyn("__cte_strcvc_virt");
  {
    NdbDictionary::Column grpCol;
    grpCol.setName("grp");
    grpCol.setType(NdbDictionary::Column::Int);
    grpCol.setLength(1);
    grpCol.setPrimaryKey(true);
    grpCol.setNullable(false);
    virtTabSyn.addColumn(grpCol);

    for (const char *nm : { "mn", "mx" }) {
      NdbDictionary::Column c;
      c.setName(nm);
      c.setType(NdbDictionary::Column::Char);
      c.setLength(8);
      c.setCharset(tagCharset);
      c.setPrimaryKey(false);
      c.setNullable(true);
      virtTabSyn.addColumn(c);
    }
  }
  {
    NdbError vtErr;
    if (virtTabSyn.aggregate(vtErr) != 0) {
      printf("FAILED (virtTab aggregate: %d %s)\n",
             vtErr.code, vtErr.message);
      return -1;
    }
  }
  const NdbDictionary::Table *virtTab = &virtTabSyn;

  struct SubCase {
    const char *name;
    bool useLe;      /* true: reject via _le (accept mn < mx) */
    Int64 expected;
  };
  const SubCase cases[] = {
      { "mn<mx", true, 5 },
      { "mn=mx", false, 2 },
  };

  for (const SubCase &sc : cases) {
    /* CTE 0 = GROUP BY grp, MIN(tag), MAX(tag). */
    NdbAggregator cteAgg(srcTab);
    if (!cteAgg.GroupBy("grp") ||
        !cteAgg.LoadColumn(tagSrcCol->getAttrId(), 0) ||
        !cteAgg.Min(0, 0) ||
        !cteAgg.Max(1, 0) ||
        !cteAgg.Finalize()) {
      printf("FAILED (%s cteAgg: %s)\n", sc.name,
             cteAgg.GetError().err_msg_);
      return -1;
    }

    /* Main aggregator: COUNT(*) over surviving main rows. */
    NdbAggregator mainAgg(srcTab);
    if (!mainAgg.LoadUint64(1, 0) ||
        !mainAgg.Count(0, 0) ||
        !mainAgg.Finalize()) {
      printf("FAILED (%s mainAgg: %s)\n", sc.name,
             mainAgg.GetError().err_msg_);
      return -1;
    }

    /* Filter: one BRANCH_LINKED_OP_LINKED comparing buffer positions
     * 1 (mn) and 2 (mx); position 0 is the GB key. */
    Uint32 codeBuf[64];
    NdbInterpretedCode filterCode(/*table=*/nullptr, codeBuf,
                                  sizeof(codeBuf) / sizeof(codeBuf[0]));
    const Uint32 REJECT = 0;
    const Uint32 typeId =
        static_cast<Uint32>(NdbDictionary::Column::Char);
    int rc = sc.useLe
        ? filterCode.branch_linked_linked_le(1, 2, typeId, csNumber,
                                             8, 8, REJECT)
        : filterCode.branch_linked_linked_ne(1, 2, typeId, csNumber,
                                             8, 8, REJECT);
    if (rc != 0 ||
        filterCode.interpret_exit_ok() != 0 ||
        filterCode.def_label(REJECT) != 0 ||
        filterCode.interpret_exit_nok() != 0 ||
        filterCode.finalise() != 0) {
      printf("FAILED (%s build filter: %s)\n", sc.name,
             filterCode.getNdbError().message);
      return -1;
    }

    NdbQueryBuilder *qb = NdbQueryBuilder::create();
    if (qb == nullptr) { printf("FAILED (%s create)\n", sc.name); return -1; }

    qb->beginCteSubtree(0);
    const NdbQueryTableScanOperationDef *cteScanOp = qb->scanTable(srcTab);
    if (cteScanOp == nullptr) {
      printf("FAILED (%s CTE scan: %s)\n", sc.name,
             qb->getNdbError().message);
      qb->destroy();
      return -1;
    }
    const NdbQueryOperand *cteJoinKey[] = {
        qb->linkedValue(cteScanOp, "pk"), nullptr
    };
    NdbQueryOptions cteLeafOpts;
    cteLeafOpts.setMatchType(NdbQueryOptions::MatchNonNull);
    cteLeafOpts.setAggregation(cteAgg);
    if (qb->readTuple(srcTab, cteJoinKey, &cteLeafOpts) == nullptr) {
      printf("FAILED (%s CTE leaf: %s)\n", sc.name,
             qb->getNdbError().message);
      qb->destroy();
      return -1;
    }
    qb->endCteSubtree();
    if (qb->defineCte(0, srcTab, cteAgg) != 0) {
      printf("FAILED (%s defineCte)\n", sc.name);
      qb->destroy();
      return -1;
    }

    /* Main: scan filter_src; lookupCte by grp with the string
     * col-vs-col filter. */
    const NdbQueryTableScanOperationDef *mainScanOp = qb->scanTable(srcTab);
    if (mainScanOp == nullptr) {
      printf("FAILED (%s main scan: %s)\n", sc.name,
             qb->getNdbError().message);
      qb->destroy();
      return -1;
    }
    const NdbQueryOperand *cteKey[] = {
        qb->linkedValue(mainScanOp, "grp"), nullptr
    };
    NdbQueryOptions cteLookupOpts;
    cteLookupOpts.setMatchType(NdbQueryOptions::MatchNonNull);
    cteLookupOpts.setInterpretedCode(filterCode);
    cteLookupOpts.setAggregation(mainAgg);
    if (qb->lookupCte(0, 3, virtTab, cteKey, &cteLookupOpts) == nullptr) {
      printf("FAILED (%s lookupCte: %s)\n", sc.name,
             qb->getNdbError().message);
      qb->destroy();
      return -1;
    }

    const NdbQueryDef *queryDef = qb->prepare(ndb);
    if (queryDef == nullptr) {
      printf("FAILED (%s prepare: %s)\n", sc.name,
             qb->getNdbError().message);
      qb->destroy();
      return -1;
    }
    qb->destroy();

    NdbTransaction *trans = ndb->startTransaction();
    if (trans == nullptr) {
      printf("FAILED (%s startTransaction)\n", sc.name);
      queryDef->destroy();
      return -1;
    }
    NdbQuery *query = trans->createQuery(queryDef);
    if (query == nullptr) {
      printf("FAILED (%s createQuery: %s)\n", sc.name,
             trans->getNdbError().message);
      trans->close();
      queryDef->destroy();
      return -1;
    }

    if (trans->execute(NdbTransaction::NoCommit) != 0) {
      const NdbError &tErr = trans->getNdbError();
      const NdbError &qErr = query->getNdbError();
      printf("FAILED (%s execute: trans %d:%s, query %d:%s)\n", sc.name,
             tErr.code, tErr.message, qErr.code, qErr.message);
      trans->close();
      queryDef->destroy();
      return -1;
    }

    NdbQuery::NextResultOutcome outcome;
    while ((outcome = query->nextResult(true)) ==
           NdbQuery::NextResult_gotRow) {
      /* nothing — main aggregator carries the count */
    }
    if (outcome == NdbQuery::NextResult_error) {
      printf("FAILED (%s nextResult drain: %s)\n", sc.name,
             query->getNdbError().message);
      query->close();
      trans->close();
      queryDef->destroy();
      return -1;
    }

    NdbAggregator *resultAgg = query->getAggregator();
    if (resultAgg == nullptr) {
      printf("FAILED (%s getAggregator)\n", sc.name);
      query->close();
      trans->close();
      queryDef->destroy();
      return -1;
    }
    Int64 count = -1;
    NdbAggregator::ResultRecord rec = resultAgg->FetchResultRecord();
    if (!rec.end()) {
      NdbAggregator::Result countRes = rec.FetchAggregationResult();
      count = countRes.data_int64();
    }

    query->close();
    trans->close();
    queryDef->destroy();

    if (count != sc.expected) {
      printf("FAILED (%s: expected COUNT=%lld, got %lld)\n", sc.name,
             (long long)sc.expected, (long long)count);
      return -1;
    }
  }

  printf("OK (mn<mx COUNT=5, mn=mx COUNT=2)\n");
  return 0;
}

/* ------------------------------------------------------------------ */
/* Test 25: AVG(col) CTE output (kOpAvg — cte_avg_plan.md V1-V3)      */
/*                                                                     */
/* CTE: SELECT grp, AVG(val) FROM cte_src GROUP BY grp                 */
/* cte_src reseeded to the 5-row dataset: grp=1 avg=15, grp=2 avg=35,  */
/* grp=3 avg=50.  AVG carries hidden SUM/COUNT slots through           */
/* merge + redistribute; the owner divides into a DOUBLE at            */
/* checkCteReady, so the CTE_LOOKUP filter below compares the final    */
/* average via the inline DOUBLE const path.                           */
/*                                                                     */
/* Two sub-cases pin both sides of the divide:                         */
/*   (a) accept avg > 30.0 -> reject via branch_linked_inline_ge       */
/*       (inverted: _ge branches when col <= val) -> grp2+grp3         */
/*       main rows = 2+1 -> COUNT=3                                    */
/*   (b) accept avg < 20.0 -> reject via branch_linked_inline_le       */
/*       -> grp1 main rows = 2 -> COUNT=2                              */
/* ------------------------------------------------------------------ */

static int
testCteLookupAvg(Ndb *ndb, MYSQL *conn)
{
  printf("Test 25: CTE AVG output (kOpAvg finalize divide) ... ");
  fflush(stdout);

  if (sqlExec(conn, "DELETE FROM cte_src") != 0 ||
      sqlExec(conn,
              "INSERT INTO cte_src VALUES "
              "(1,1,10),(2,1,20),(3,2,30),(4,2,40),(5,3,50)") != 0) {
    printf("FAILED (reseed cte_src)\n");
    return -1;
  }

  NdbDictionary::Dictionary *dict = ndb->getDictionary();
  dict->invalidateTable(CTE_SRC_TABLE);
  const NdbDictionary::Table *srcTab = dict->getTable(CTE_SRC_TABLE);
  if (srcTab == nullptr) {
    printf("FAILED (cte_src lookup: %s)\n", dict->getNdbError().message);
    return -1;
  }
  const NdbDictionary::Column *valCol = srcTab->getColumn("val");
  if (valCol == nullptr) {
    printf("FAILED (cte_src.val lookup)\n");
    return -1;
  }

  /* In-memory virt table: [grp INT PK, a DOUBLE]. */
  NdbDictionary::Table virtTabSyn("__cte_avg_virt");
  {
    NdbDictionary::Column grpCol;
    grpCol.setName("grp");
    grpCol.setType(NdbDictionary::Column::Int);
    grpCol.setLength(1);
    grpCol.setPrimaryKey(true);
    grpCol.setNullable(false);
    virtTabSyn.addColumn(grpCol);

    NdbDictionary::Column aCol;
    aCol.setName("a");
    aCol.setType(NdbDictionary::Column::Double);
    aCol.setLength(1);
    aCol.setPrimaryKey(false);
    aCol.setNullable(true);
    virtTabSyn.addColumn(aCol);
  }
  {
    NdbError vtErr;
    if (virtTabSyn.aggregate(vtErr) != 0) {
      printf("FAILED (virtTab aggregate: %d %s)\n",
             vtErr.code, vtErr.message);
      return -1;
    }
  }
  const NdbDictionary::Table *virtTab = &virtTabSyn;

  struct SubCase {
    const char *name;
    double threshold;
    bool useGe;      /* true: reject via _ge (accept avg > thr) */
    Int64 expected;
  };
  const SubCase cases[] = {
      { "avg>30", 30.0, true, 3 },
      { "avg<20", 20.0, false, 2 },
  };

  for (const SubCase &sc : cases) {
    NdbAggregator cteAgg(srcTab);
    if (!cteAgg.GroupBy("grp") ||
        !cteAgg.LoadColumn(valCol->getAttrId(), 0) ||
        !cteAgg.Avg(0, 0) ||
        !cteAgg.Finalize()) {
      printf("FAILED (%s cteAgg: %s)\n", sc.name,
             cteAgg.GetError().err_msg_);
      return -1;
    }

    NdbAggregator mainAgg(srcTab);
    if (!mainAgg.LoadUint64(1, 0) ||
        !mainAgg.Count(0, 0) ||
        !mainAgg.Finalize()) {
      printf("FAILED (%s mainAgg: %s)\n", sc.name,
             mainAgg.GetError().err_msg_);
      return -1;
    }

    /* Filter on the finalized DOUBLE at buffer position 1 (position
     * 0 is the GB key) via the inline-type const path. */
    Uint32 codeBuf[64];
    NdbInterpretedCode filterCode(/*table=*/nullptr, codeBuf,
                                  sizeof(codeBuf) / sizeof(codeBuf[0]));
    const Uint32 REJECT = 0;
    const Uint32 typeId =
        static_cast<Uint32>(NdbDictionary::Column::Double);
    double thr = sc.threshold;
    int rc = sc.useGe
        ? filterCode.branch_linked_inline_ge(1, typeId, 8, 0,
                                             &thr, sizeof(thr), REJECT)
        : filterCode.branch_linked_inline_le(1, typeId, 8, 0,
                                             &thr, sizeof(thr), REJECT);
    if (rc != 0 ||
        filterCode.interpret_exit_ok() != 0 ||
        filterCode.def_label(REJECT) != 0 ||
        filterCode.interpret_exit_nok() != 0 ||
        filterCode.finalise() != 0) {
      printf("FAILED (%s build filter: %s)\n", sc.name,
             filterCode.getNdbError().message);
      return -1;
    }

    NdbQueryBuilder *qb = NdbQueryBuilder::create();
    if (qb == nullptr) { printf("FAILED (%s create)\n", sc.name); return -1; }

    qb->beginCteSubtree(0);
    const NdbQueryTableScanOperationDef *cteScanOp = qb->scanTable(srcTab);
    if (cteScanOp == nullptr) {
      printf("FAILED (%s CTE scan: %s)\n", sc.name,
             qb->getNdbError().message);
      qb->destroy();
      return -1;
    }
    const NdbQueryOperand *cteJoinKey[] = {
        qb->linkedValue(cteScanOp, "pk"), nullptr
    };
    NdbQueryOptions cteLeafOpts;
    cteLeafOpts.setMatchType(NdbQueryOptions::MatchNonNull);
    cteLeafOpts.setAggregation(cteAgg);
    if (qb->readTuple(srcTab, cteJoinKey, &cteLeafOpts) == nullptr) {
      printf("FAILED (%s CTE leaf: %s)\n", sc.name,
             qb->getNdbError().message);
      qb->destroy();
      return -1;
    }
    qb->endCteSubtree();
    if (qb->defineCte(0, srcTab, cteAgg) != 0) {
      printf("FAILED (%s defineCte)\n", sc.name);
      qb->destroy();
      return -1;
    }

    const NdbQueryTableScanOperationDef *mainScanOp = qb->scanTable(srcTab);
    if (mainScanOp == nullptr) {
      printf("FAILED (%s main scan: %s)\n", sc.name,
             qb->getNdbError().message);
      qb->destroy();
      return -1;
    }
    const NdbQueryOperand *cteKey[] = {
        qb->linkedValue(mainScanOp, "grp"), nullptr
    };
    NdbQueryOptions cteLookupOpts;
    cteLookupOpts.setMatchType(NdbQueryOptions::MatchNonNull);
    cteLookupOpts.setInterpretedCode(filterCode);
    cteLookupOpts.setAggregation(mainAgg);
    if (qb->lookupCte(0, 2, virtTab, cteKey, &cteLookupOpts) == nullptr) {
      printf("FAILED (%s lookupCte: %s)\n", sc.name,
             qb->getNdbError().message);
      qb->destroy();
      return -1;
    }

    const NdbQueryDef *queryDef = qb->prepare(ndb);
    if (queryDef == nullptr) {
      printf("FAILED (%s prepare: %s)\n", sc.name,
             qb->getNdbError().message);
      qb->destroy();
      return -1;
    }
    qb->destroy();

    NdbTransaction *trans = ndb->startTransaction();
    if (trans == nullptr) {
      printf("FAILED (%s startTransaction)\n", sc.name);
      queryDef->destroy();
      return -1;
    }
    NdbQuery *query = trans->createQuery(queryDef);
    if (query == nullptr) {
      printf("FAILED (%s createQuery: %s)\n", sc.name,
             trans->getNdbError().message);
      trans->close();
      queryDef->destroy();
      return -1;
    }

    if (trans->execute(NdbTransaction::NoCommit) != 0) {
      const NdbError &tErr = trans->getNdbError();
      const NdbError &qErr = query->getNdbError();
      printf("FAILED (%s execute: trans %d:%s, query %d:%s)\n", sc.name,
             tErr.code, tErr.message, qErr.code, qErr.message);
      trans->close();
      queryDef->destroy();
      return -1;
    }

    NdbQuery::NextResultOutcome outcome;
    while ((outcome = query->nextResult(true)) ==
           NdbQuery::NextResult_gotRow) {
      /* nothing — main aggregator carries the count */
    }
    if (outcome == NdbQuery::NextResult_error) {
      printf("FAILED (%s nextResult drain: %s)\n", sc.name,
             query->getNdbError().message);
      query->close();
      trans->close();
      queryDef->destroy();
      return -1;
    }

    NdbAggregator *resultAgg = query->getAggregator();
    if (resultAgg == nullptr) {
      printf("FAILED (%s getAggregator)\n", sc.name);
      query->close();
      trans->close();
      queryDef->destroy();
      return -1;
    }
    Int64 count = -1;
    NdbAggregator::ResultRecord rec = resultAgg->FetchResultRecord();
    if (!rec.end()) {
      NdbAggregator::Result countRes = rec.FetchAggregationResult();
      count = countRes.data_int64();
    }

    query->close();
    trans->close();
    queryDef->destroy();

    if (count != sc.expected) {
      printf("FAILED (%s: expected COUNT=%lld, got %lld)\n", sc.name,
             (long long)sc.expected, (long long)count);
      return -1;
    }
  }

  printf("OK (avg>30 COUNT=3, avg<20 COUNT=2)\n");
  return 0;
}

/* ------------------------------------------------------------------ */
/* Test 26: AVG at scale — sliced finalize + redistribute              */
/*          (cte_avg_plan.md V5 large-cardinality case)                */
/*                                                                     */
/* 1500 groups x 2 rows: group g holds val = g and val = g + 2, so     */
/* avg = g + 1 exactly (all values exact in double).  1500 groups      */
/* exceeds ZCTE_AVG_FINALIZE_BATCH (1024), so the owner-side finalize  */
/* walk takes at least two CONTINUEB slices; on a multi-node cluster   */
/* (ndb_push_agg_dist) the groups additionally arrive at the owner     */
/* through the redistribute + inbound-merge path before the divide.    */
/*                                                                     */
/* Sub-cases pin both slice-visited regions of the hash:               */
/*   (a) accept avg > 1000.0 -> g in [1000, 1500] = 501 groups         */
/*       x 2 main rows -> COUNT=1002                                   */
/*   (b) accept avg < 100.0  -> g in [1, 98] = 98 groups               */
/*       x 2 main rows -> COUNT=196                                    */
/* ------------------------------------------------------------------ */

static int
testCteLookupAvgLarge(Ndb *ndb, MYSQL *conn)
{
  printf("Test 26: CTE AVG at scale (sliced finalize) ... ");
  fflush(stdout);

  /* Re-seed cte_src with 1500 groups x 2 rows (bulk-insert in chunks
   * of 100 rows, mirroring the Test 19 seeding pattern). */
  if (sqlExec(conn, "DELETE FROM cte_src") != 0) {
    printf("FAILED (delete)\n");
    return -1;
  }
  {
    char sql[8192];
    int pos = 0;
    bool first = true;
    int rows = 0;
    for (int g = 1; g <= 1500; g++) {
      for (int r = 0; r < 2; r++) {
        if (first) {
          pos = snprintf(sql, sizeof(sql), "INSERT INTO cte_src VALUES ");
          first = false;
        } else {
          pos += snprintf(sql + pos, sizeof(sql) - pos, ",");
        }
        const int pk = 2 * g - 1 + r;
        const int val = (r == 0) ? g : g + 2;
        pos += snprintf(sql + pos, sizeof(sql) - pos, "(%d,%d,%d)",
                        pk, g, val);
        rows++;
        if (rows % 100 == 0) {
          if (sqlExec(conn, sql) != 0) {
            printf("FAILED (seed insert at g=%d)\n", g);
            return -1;
          }
          first = true;
        }
      }
    }
    if (!first && sqlExec(conn, sql) != 0) {
      printf("FAILED (seed insert tail)\n");
      return -1;
    }
  }

  NdbDictionary::Dictionary *dict = ndb->getDictionary();
  dict->invalidateTable(CTE_SRC_TABLE);
  const NdbDictionary::Table *srcTab = dict->getTable(CTE_SRC_TABLE);
  if (srcTab == nullptr) {
    printf("FAILED (cte_src lookup: %s)\n", dict->getNdbError().message);
    return -1;
  }
  const NdbDictionary::Column *valCol = srcTab->getColumn("val");
  if (valCol == nullptr) {
    printf("FAILED (cte_src.val lookup)\n");
    return -1;
  }

  NdbDictionary::Table virtTabSyn("__cte_avg_lg_virt");
  {
    NdbDictionary::Column grpCol;
    grpCol.setName("grp");
    grpCol.setType(NdbDictionary::Column::Int);
    grpCol.setLength(1);
    grpCol.setPrimaryKey(true);
    grpCol.setNullable(false);
    virtTabSyn.addColumn(grpCol);

    NdbDictionary::Column aCol;
    aCol.setName("a");
    aCol.setType(NdbDictionary::Column::Double);
    aCol.setLength(1);
    aCol.setPrimaryKey(false);
    aCol.setNullable(true);
    virtTabSyn.addColumn(aCol);
  }
  {
    NdbError vtErr;
    if (virtTabSyn.aggregate(vtErr) != 0) {
      printf("FAILED (virtTab aggregate: %d %s)\n",
             vtErr.code, vtErr.message);
      return -1;
    }
  }
  const NdbDictionary::Table *virtTab = &virtTabSyn;

  struct SubCase {
    const char *name;
    double threshold;
    bool useGe;      /* true: reject via _ge (accept avg > thr) */
    Int64 expected;
  };
  const SubCase cases[] = {
      { "avg>1000", 1000.0, true, 1002 },
      { "avg<100", 100.0, false, 196 },
  };

  for (const SubCase &sc : cases) {
    NdbAggregator cteAgg(srcTab);
    if (!cteAgg.GroupBy("grp") ||
        !cteAgg.LoadColumn(valCol->getAttrId(), 0) ||
        !cteAgg.Avg(0, 0) ||
        !cteAgg.Finalize()) {
      printf("FAILED (%s cteAgg: %s)\n", sc.name,
             cteAgg.GetError().err_msg_);
      return -1;
    }

    NdbAggregator mainAgg(srcTab);
    if (!mainAgg.LoadUint64(1, 0) ||
        !mainAgg.Count(0, 0) ||
        !mainAgg.Finalize()) {
      printf("FAILED (%s mainAgg: %s)\n", sc.name,
             mainAgg.GetError().err_msg_);
      return -1;
    }

    Uint32 codeBuf[64];
    NdbInterpretedCode filterCode(/*table=*/nullptr, codeBuf,
                                  sizeof(codeBuf) / sizeof(codeBuf[0]));
    const Uint32 REJECT = 0;
    const Uint32 typeId =
        static_cast<Uint32>(NdbDictionary::Column::Double);
    double thr = sc.threshold;
    int rc = sc.useGe
        ? filterCode.branch_linked_inline_ge(1, typeId, 8, 0,
                                             &thr, sizeof(thr), REJECT)
        : filterCode.branch_linked_inline_le(1, typeId, 8, 0,
                                             &thr, sizeof(thr), REJECT);
    if (rc != 0 ||
        filterCode.interpret_exit_ok() != 0 ||
        filterCode.def_label(REJECT) != 0 ||
        filterCode.interpret_exit_nok() != 0 ||
        filterCode.finalise() != 0) {
      printf("FAILED (%s build filter: %s)\n", sc.name,
             filterCode.getNdbError().message);
      return -1;
    }

    NdbQueryBuilder *qb = NdbQueryBuilder::create();
    if (qb == nullptr) { printf("FAILED (%s create)\n", sc.name); return -1; }

    qb->beginCteSubtree(0);
    const NdbQueryTableScanOperationDef *cteScanOp = qb->scanTable(srcTab);
    if (cteScanOp == nullptr) {
      printf("FAILED (%s CTE scan: %s)\n", sc.name,
             qb->getNdbError().message);
      qb->destroy();
      return -1;
    }
    const NdbQueryOperand *cteJoinKey[] = {
        qb->linkedValue(cteScanOp, "pk"), nullptr
    };
    NdbQueryOptions cteLeafOpts;
    cteLeafOpts.setMatchType(NdbQueryOptions::MatchNonNull);
    cteLeafOpts.setAggregation(cteAgg);
    if (qb->readTuple(srcTab, cteJoinKey, &cteLeafOpts) == nullptr) {
      printf("FAILED (%s CTE leaf: %s)\n", sc.name,
             qb->getNdbError().message);
      qb->destroy();
      return -1;
    }
    qb->endCteSubtree();
    if (qb->defineCte(0, srcTab, cteAgg) != 0) {
      printf("FAILED (%s defineCte)\n", sc.name);
      qb->destroy();
      return -1;
    }

    const NdbQueryTableScanOperationDef *mainScanOp = qb->scanTable(srcTab);
    if (mainScanOp == nullptr) {
      printf("FAILED (%s main scan: %s)\n", sc.name,
             qb->getNdbError().message);
      qb->destroy();
      return -1;
    }
    const NdbQueryOperand *cteKey[] = {
        qb->linkedValue(mainScanOp, "grp"), nullptr
    };
    NdbQueryOptions cteLookupOpts;
    cteLookupOpts.setMatchType(NdbQueryOptions::MatchNonNull);
    cteLookupOpts.setInterpretedCode(filterCode);
    cteLookupOpts.setAggregation(mainAgg);
    if (qb->lookupCte(0, 2, virtTab, cteKey, &cteLookupOpts) == nullptr) {
      printf("FAILED (%s lookupCte: %s)\n", sc.name,
             qb->getNdbError().message);
      qb->destroy();
      return -1;
    }

    const NdbQueryDef *queryDef = qb->prepare(ndb);
    if (queryDef == nullptr) {
      printf("FAILED (%s prepare: %s)\n", sc.name,
             qb->getNdbError().message);
      qb->destroy();
      return -1;
    }
    qb->destroy();

    NdbTransaction *trans = ndb->startTransaction();
    if (trans == nullptr) {
      printf("FAILED (%s startTransaction)\n", sc.name);
      queryDef->destroy();
      return -1;
    }
    NdbQuery *query = trans->createQuery(queryDef);
    if (query == nullptr) {
      printf("FAILED (%s createQuery: %s)\n", sc.name,
             trans->getNdbError().message);
      trans->close();
      queryDef->destroy();
      return -1;
    }

    if (trans->execute(NdbTransaction::NoCommit) != 0) {
      const NdbError &tErr = trans->getNdbError();
      const NdbError &qErr = query->getNdbError();
      printf("FAILED (%s execute: trans %d:%s, query %d:%s)\n", sc.name,
             tErr.code, tErr.message, qErr.code, qErr.message);
      trans->close();
      queryDef->destroy();
      return -1;
    }

    NdbQuery::NextResultOutcome outcome;
    while ((outcome = query->nextResult(true)) ==
           NdbQuery::NextResult_gotRow) {
    }
    if (outcome == NdbQuery::NextResult_error) {
      printf("FAILED (%s nextResult drain: %s)\n", sc.name,
             query->getNdbError().message);
      query->close();
      trans->close();
      queryDef->destroy();
      return -1;
    }

    NdbAggregator *resultAgg = query->getAggregator();
    if (resultAgg == nullptr) {
      printf("FAILED (%s getAggregator)\n", sc.name);
      query->close();
      trans->close();
      queryDef->destroy();
      return -1;
    }
    Int64 count = -1;
    NdbAggregator::ResultRecord rec = resultAgg->FetchResultRecord();
    if (!rec.end()) {
      NdbAggregator::Result countRes = rec.FetchAggregationResult();
      count = countRes.data_int64();
    }

    query->close();
    trans->close();
    queryDef->destroy();

    if (count != sc.expected) {
      printf("FAILED (%s: expected COUNT=%lld, got %lld)\n", sc.name,
             (long long)sc.expected, (long long)count);
      return -1;
    }
  }

  /* Restore the small canonical dataset for any later test. */
  if (sqlExec(conn, "DELETE FROM cte_src") != 0 ||
      sqlExec(conn,
              "INSERT INTO cte_src VALUES "
              "(1,1,10),(2,1,20),(3,2,30),(4,2,40),(5,3,50)") != 0) {
    printf("FAILED (restore cte_src)\n");
    return -1;
  }

  printf("OK (avg>1000 COUNT=1002, avg<100 COUNT=196)\n");
  return 0;
}

/* ------------------------------------------------------------------ */
/* Test 27: ORDER BY / LIMIT CTE (cte_orderby_limit_plan.md L1-L2)    */
/*                                                                     */
/* CTE: SELECT grp, SUM(val) FROM cte_src GROUP BY grp                 */
/*      ORDER BY <spec> LIMIT n                                        */
/* Canonical 5-row cte_src: sums grp1=30, grp2=70, grp3=50; rows per   */
/* group 2/2/1.  Every group redistributes to the constant DBTC-node   */
/* owner, which selects the top-n under the ORDER BY spec after ALL    */
/* per-node partials merged (the multi-node correctness heart: grp1's  */
/* two rows can land on different nodes, so its rank is only known     */
/* post-merge), then truncates.  Dropped groups are CTE_LOOKUP misses, */
/* so the main COUNT over lookupCte-surviving rows pins the kept set:  */
/*   (a) ORDER BY SUM DESC LIMIT 2 -> keep grp2+grp3 -> COUNT=3        */
/*   (b) ORDER BY SUM ASC  LIMIT 1 -> keep grp1      -> COUNT=2        */
/*   (c) ORDER BY grp DESC LIMIT 1 -> keep grp3      -> COUNT=1        */
/*   (d) ORDER BY SUM DESC LIMIT 10 (> groups) -> all -> COUNT=5       */
/* ------------------------------------------------------------------ */

static int
testCteOrderByLimit(Ndb *ndb, MYSQL *conn)
{
  printf("Test 27: CTE ORDER BY / LIMIT (top-N truncation) ... ");
  fflush(stdout);

  if (sqlExec(conn, "DELETE FROM cte_src") != 0 ||
      sqlExec(conn,
              "INSERT INTO cte_src VALUES "
              "(1,1,10),(2,1,20),(3,2,30),(4,2,40),(5,3,50)") != 0) {
    printf("FAILED (reseed cte_src)\n");
    return -1;
  }

  NdbDictionary::Dictionary *dict = ndb->getDictionary();
  dict->invalidateTable(CTE_SRC_TABLE);
  dict->invalidateTable(CTE_VIRTUAL_TABLE);
  const NdbDictionary::Table *srcTab = dict->getTable(CTE_SRC_TABLE);
  const NdbDictionary::Table *virtTab = dict->getTable(CTE_VIRTUAL_TABLE);
  if (srcTab == nullptr || virtTab == nullptr) {
    printf("FAILED (table lookup: %s)\n", dict->getNdbError().message);
    return -1;
  }

  struct SubCase {
    const char *name;
    bool orderByAgg;   /* true: agg slot 0 (SUM); false: GB col 0 */
    bool desc;
    Uint32 limit;
    Int64 expected;
  };
  const SubCase cases[] = {
      { "sum-desc-2", true, true, 2, 3 },
      { "sum-asc-1", true, false, 1, 2 },
      { "grp-desc-1", false, true, 1, 1 },
      { "sum-desc-10", true, true, 10, 5 },
  };

  for (const SubCase &sc : cases) {
    /* CTE 0 = GROUP BY grp, SUM(val), ORDER BY <spec> LIMIT n */
    NdbAggregator cteAgg(srcTab);
    if (!cteAgg.GroupBy("grp") ||
        !cteAgg.LoadColumn("val", 0) ||
        !cteAgg.Sum(0, 0) ||
        !cteAgg.OrderBy(0, sc.orderByAgg, sc.desc) ||
        !cteAgg.Limit(sc.limit) ||
        !cteAgg.Finalize()) {
      printf("FAILED (%s cteAgg: %s)\n", sc.name,
             cteAgg.GetError().err_msg_);
      return -1;
    }

    NdbAggregator mainAgg(srcTab);
    if (!mainAgg.LoadUint64(1, 0) ||
        !mainAgg.Count(0, 0) ||
        !mainAgg.Finalize()) {
      printf("FAILED (%s mainAgg: %s)\n", sc.name,
             mainAgg.GetError().err_msg_);
      return -1;
    }

    NdbQueryBuilder *qb = NdbQueryBuilder::create();
    if (qb == nullptr) { printf("FAILED (%s create)\n", sc.name); return -1; }

    qb->beginCteSubtree(0);
    const NdbQueryTableScanOperationDef *cteScanOp = qb->scanTable(srcTab);
    if (cteScanOp == nullptr) {
      printf("FAILED (%s CTE scan: %s)\n", sc.name,
             qb->getNdbError().message);
      qb->destroy();
      return -1;
    }
    const NdbQueryOperand *cteJoinKey[] = {
        qb->linkedValue(cteScanOp, "pk"), nullptr
    };
    NdbQueryOptions cteLeafOpts;
    cteLeafOpts.setMatchType(NdbQueryOptions::MatchNonNull);
    cteLeafOpts.setAggregation(cteAgg);
    if (qb->readTuple(srcTab, cteJoinKey, &cteLeafOpts) == nullptr) {
      printf("FAILED (%s CTE leaf: %s)\n", sc.name,
             qb->getNdbError().message);
      qb->destroy();
      return -1;
    }
    qb->endCteSubtree();
    if (qb->defineCte(0, srcTab, cteAgg, /*depMask=*/0,
                      QN_CteSubtreeNode::CTE_LIMIT) != 0) {
      printf("FAILED (%s defineCte)\n", sc.name);
      qb->destroy();
      return -1;
    }

    const NdbQueryTableScanOperationDef *mainScanOp = qb->scanTable(srcTab);
    if (mainScanOp == nullptr) {
      printf("FAILED (%s main scan: %s)\n", sc.name,
             qb->getNdbError().message);
      qb->destroy();
      return -1;
    }
    const NdbQueryOperand *cteKey[] = {
        qb->linkedValue(mainScanOp, "grp"), nullptr
    };
    NdbQueryOptions cteLookupOpts;
    cteLookupOpts.setMatchType(NdbQueryOptions::MatchNonNull);
    cteLookupOpts.setAggregation(mainAgg);
    if (qb->lookupCte(0, 2, virtTab, cteKey, &cteLookupOpts) == nullptr) {
      printf("FAILED (%s lookupCte: %s)\n", sc.name,
             qb->getNdbError().message);
      qb->destroy();
      return -1;
    }

    const NdbQueryDef *queryDef = qb->prepare(ndb);
    if (queryDef == nullptr) {
      printf("FAILED (%s prepare: %s)\n", sc.name,
             qb->getNdbError().message);
      qb->destroy();
      return -1;
    }
    qb->destroy();

    NdbTransaction *trans = ndb->startTransaction();
    if (trans == nullptr) {
      printf("FAILED (%s startTransaction)\n", sc.name);
      queryDef->destroy();
      return -1;
    }
    NdbQuery *query = trans->createQuery(queryDef);
    if (query == nullptr) {
      printf("FAILED (%s createQuery: %s)\n", sc.name,
             trans->getNdbError().message);
      trans->close();
      queryDef->destroy();
      return -1;
    }

    if (trans->execute(NdbTransaction::NoCommit) != 0) {
      const NdbError &tErr = trans->getNdbError();
      const NdbError &qErr = query->getNdbError();
      printf("FAILED (%s execute: trans %d:%s, query %d:%s)\n", sc.name,
             tErr.code, tErr.message, qErr.code, qErr.message);
      trans->close();
      queryDef->destroy();
      return -1;
    }

    NdbQuery::NextResultOutcome outcome;
    while ((outcome = query->nextResult(true)) ==
           NdbQuery::NextResult_gotRow) {
    }
    if (outcome == NdbQuery::NextResult_error) {
      printf("FAILED (%s nextResult drain: %s)\n", sc.name,
             query->getNdbError().message);
      query->close();
      trans->close();
      queryDef->destroy();
      return -1;
    }

    NdbAggregator *resultAgg = query->getAggregator();
    if (resultAgg == nullptr) {
      printf("FAILED (%s getAggregator)\n", sc.name);
      query->close();
      trans->close();
      queryDef->destroy();
      return -1;
    }
    Int64 count = -1;
    NdbAggregator::ResultRecord rec = resultAgg->FetchResultRecord();
    if (!rec.end()) {
      NdbAggregator::Result countRes = rec.FetchAggregationResult();
      count = countRes.data_int64();
    }

    query->close();
    trans->close();
    queryDef->destroy();

    if (count != sc.expected) {
      printf("FAILED (%s: expected COUNT=%lld, got %lld)\n", sc.name,
             (long long)sc.expected, (long long)count);
      return -1;
    }
  }

  printf("OK (desc2=3, asc1=2, grpdesc1=1, lim10=5)\n");
  return 0;
}

/* ------------------------------------------------------------------ */
/* Test 28: single-group CTE (cte_single_group_plan.md G1)             */
/*                                                                     */
/* (a) Legit: cte_src = three grp-7 rows + three grp-8 rows; the body  */
/*     root scan carries the WHERE grp = 7 filter, so GROUP BY grp     */
/*     materializes exactly ONE group (grp7, SUM=60).  defineCte with  */
/*     CTE_SINGLE_GROUP: per-node partials ship to the constant        */
/*     DBTC-node owner (no group hashing) and probes route there.      */
/*     Main scan probes each row's grp: the three grp-7 rows HIT, the  */
/*     three grp-8 rows MISS -> COUNT = 3.  The repeated grp-8 misses  */
/*     also exercise the G2a probe-outcome cache (first 8-miss fills   */
/*     the slot, later ones serve locally) when probe order permits    */
/*     (a 7-CONF arriving first parks the slot as ROW_EXISTS — either  */
/*     order must give COUNT = 3).                                     */
/* (b) Violation: the same body WITHOUT the filter materializes TWO    */
/*     groups under the flag -> ZCTE_SINGLE_GROUP_VIOLATION (1273)     */
/*     must fail the query cleanly (redistribute-entry check when one  */
/*     node holds both groups; owner-side checkCteReady check when     */
/*     they arrive from different nodes), never crash, zero rows.      */
/* ------------------------------------------------------------------ */

static int
testCteSingleGroup(Ndb *ndb, MYSQL *conn)
{
  const int singleGroupViolation = 1273;  // ZCTE_SINGLE_GROUP_VIOLATION
  printf("Test 28: single-group CTE (constant owner) ... ");
  fflush(stdout);

  if (sqlExec(conn, "DELETE FROM cte_src") != 0 ||
      sqlExec(conn,
              "INSERT INTO cte_src VALUES "
              "(1,7,10),(2,7,20),(3,7,30),(4,8,99),(5,8,98),(6,8,97)") != 0) {
    printf("FAILED (reseed cte_src)\n");
    return -1;
  }

  NdbDictionary::Dictionary *dict = ndb->getDictionary();
  dict->invalidateTable(CTE_SRC_TABLE);
  dict->invalidateTable(CTE_VIRTUAL_TABLE);
  const NdbDictionary::Table *srcTab = dict->getTable(CTE_SRC_TABLE);
  const NdbDictionary::Table *virtTab = dict->getTable(CTE_VIRTUAL_TABLE);
  if (srcTab == nullptr || virtTab == nullptr) {
    printf("FAILED (table lookup: %s)\n", dict->getNdbError().message);
    return -1;
  }
  const NdbDictionary::Column *grpCol = srcTab->getColumn("grp");
  if (grpCol == nullptr) {
    printf("FAILED (column lookup: grp)\n");
    return -1;
  }
  const Uint32 grpColNo = grpCol->getColumnNo();

  for (int subCase = 0; subCase < 2; subCase++) {
    const bool legit = (subCase == 0);
    const char *scName = legit ? "single-group" : "violation";

    /* Body WHERE grp = 7 (legit only): branch_col_eq is NOT inverted,
     * so branch-to-PASS on equal, exit_nok otherwise. */
    Uint32 codeBuf[32];
    NdbInterpretedCode filterCode(srcTab, codeBuf,
                                  sizeof(codeBuf) / sizeof(codeBuf[0]));
    if (legit) {
      const Uint32 seven = 7;
      if (filterCode.branch_col_eq(&seven, sizeof(seven), grpColNo, 0) != 0 ||
          filterCode.interpret_exit_nok() != 0 ||
          filterCode.def_label(0) != 0 ||
          filterCode.interpret_exit_ok() != 0 ||
          filterCode.finalise() != 0) {
        printf("FAILED (%s build filter: %s)\n", scName,
               filterCode.getNdbError().message);
        return -1;
      }
    }

    NdbAggregator cteAgg(srcTab);
    if (!cteAgg.GroupBy("grp") ||
        !cteAgg.LoadColumn("val", 0) ||
        !cteAgg.Sum(0, 0) ||
        !cteAgg.Finalize()) {
      printf("FAILED (%s cteAgg: %s)\n", scName, cteAgg.GetError().err_msg_);
      return -1;
    }

    NdbAggregator mainAgg(srcTab);
    if (!mainAgg.LoadUint64(1, 0) ||
        !mainAgg.Count(0, 0) ||
        !mainAgg.Finalize()) {
      printf("FAILED (%s mainAgg: %s)\n", scName,
             mainAgg.GetError().err_msg_);
      return -1;
    }

    NdbQueryBuilder *qb = NdbQueryBuilder::create();
    if (qb == nullptr) { printf("FAILED (%s create)\n", scName); return -1; }

    qb->beginCteSubtree(0);
    NdbQueryOptions bodyScanOpts;
    if (legit) {
      bodyScanOpts.setInterpretedCode(filterCode);
    }
    const NdbQueryTableScanOperationDef *cteScanOp =
        qb->scanTable(srcTab, legit ? &bodyScanOpts : nullptr);
    if (cteScanOp == nullptr) {
      printf("FAILED (%s CTE scan: %s)\n", scName,
             qb->getNdbError().message);
      qb->destroy();
      return -1;
    }
    const NdbQueryOperand *cteJoinKey[] = {
        qb->linkedValue(cteScanOp, "pk"), nullptr
    };
    NdbQueryOptions cteLeafOpts;
    cteLeafOpts.setMatchType(NdbQueryOptions::MatchNonNull);
    cteLeafOpts.setAggregation(cteAgg);
    if (qb->readTuple(srcTab, cteJoinKey, &cteLeafOpts) == nullptr) {
      printf("FAILED (%s CTE leaf: %s)\n", scName,
             qb->getNdbError().message);
      qb->destroy();
      return -1;
    }
    qb->endCteSubtree();
    if (qb->defineCte(0, srcTab, cteAgg, /*depMask=*/0,
                      QN_CteSubtreeNode::CTE_SINGLE_GROUP) != 0) {
      printf("FAILED (%s defineCte)\n", scName);
      qb->destroy();
      return -1;
    }

    const NdbQueryTableScanOperationDef *mainScanOp = qb->scanTable(srcTab);
    if (mainScanOp == nullptr) {
      printf("FAILED (%s main scan: %s)\n", scName,
             qb->getNdbError().message);
      qb->destroy();
      return -1;
    }
    const NdbQueryOperand *cteKey[] = {
        qb->linkedValue(mainScanOp, "grp"), nullptr
    };
    NdbQueryOptions cteLookupOpts;
    cteLookupOpts.setMatchType(NdbQueryOptions::MatchNonNull);
    cteLookupOpts.setAggregation(mainAgg);
    if (qb->lookupCte(0, 2, virtTab, cteKey, &cteLookupOpts) == nullptr) {
      printf("FAILED (%s lookupCte: %s)\n", scName,
             qb->getNdbError().message);
      qb->destroy();
      return -1;
    }

    const NdbQueryDef *queryDef = qb->prepare(ndb);
    if (queryDef == nullptr) {
      printf("FAILED (%s prepare: %s)\n", scName,
             qb->getNdbError().message);
      qb->destroy();
      return -1;
    }
    qb->destroy();

    NdbTransaction *trans = ndb->startTransaction();
    if (trans == nullptr) {
      printf("FAILED (%s startTransaction)\n", scName);
      queryDef->destroy();
      return -1;
    }
    NdbQuery *query = trans->createQuery(queryDef);
    if (query == nullptr) {
      printf("FAILED (%s createQuery: %s)\n", scName,
             trans->getNdbError().message);
      trans->close();
      queryDef->destroy();
      return -1;
    }

    bool sawError = false;
    int errorCode = 0;
    if (trans->execute(NdbTransaction::NoCommit) != 0) {
      sawError = true;
      errorCode = trans->getNdbError().code;
      V("\n  %s execute error: trans %d: %s\n", scName,
        trans->getNdbError().code, trans->getNdbError().message);
    } else {
      NdbQuery::NextResultOutcome outcome;
      while ((outcome = query->nextResult(true)) ==
             NdbQuery::NextResult_gotRow) {
      }
      if (outcome == NdbQuery::NextResult_error) {
        sawError = true;
        errorCode = query->getNdbError().code;
        V("\n  %s drain error: %d: %s\n", scName,
          query->getNdbError().code, query->getNdbError().message);
      }
    }

    Int64 count = -1;
    if (!sawError) {
      NdbAggregator *resultAgg = query->getAggregator();
      if (resultAgg != nullptr) {
        NdbAggregator::ResultRecord rec = resultAgg->FetchResultRecord();
        if (!rec.end()) {
          NdbAggregator::Result countRes = rec.FetchAggregationResult();
          count = countRes.data_int64();
        }
      }
    }

    query->close();
    trans->close();
    queryDef->destroy();

    if (legit) {
      if (sawError) {
        printf("FAILED (%s: unexpected error %d)\n", scName, errorCode);
        return -1;
      }
      if (count != 3) {
        printf("FAILED (%s: expected COUNT=3, got %lld)\n", scName,
               (long long)count);
        return -1;
      }
    } else {
      if (!sawError) {
        printf("FAILED (%s: two-group body under CTE_SINGLE_GROUP "
               "completed without error, COUNT=%lld)\n", scName,
               (long long)count);
        return -1;
      }
      if (errorCode != singleGroupViolation) {
        printf("FAILED (%s: expected error %d, got %d)\n",
               scName, singleGroupViolation, errorCode);
        return -1;
      }
    }
  }

  printf("OK (hit+miss COUNT=3, violation fails cleanly)\n");
  return 0;
}

/* ------------------------------------------------------------------ */
/* Test 29: G2b row-payload probe cache (cte_single_group_plan.md)     */
/*                                                                     */
/* Test 19's pass-through shape (real-table main scan + CTE_LOOKUP     */
/* leaf, rows to the API) over Test 28's single-group body (WHERE      */
/* grp = 7 filter + CTE_SINGLE_GROUP).  Seed 600 rows: odd pk -> grp 7 */
/* (300 rows, val=1), even pk -> grp 8.  The CTE holds ONE group       */
/* (7, total=300).  Each DBSPJ instance's FIRST grp-7 probe is the     */
/* flagged fill (DBLQH dual-ships the API payload on the CONF); later  */
/* grp-7 probes on that instance are served from CACHE_ROW — DBSPJ     */
/* re-sends the payload to the API with the CURRENT parent's patched   */
/* correlation.  grp-8 probes exercise the G2a miss cache alongside.   */
/* Correctness pin: every odd pk appears EXACTLY once with grp=7 and   */
/* total=300 (a stale-correlation replay would misjoin rows to the     */
/* wrong parent or lose them), even pks are dropped (inner join), and  */
/* the multi-batch drain completes (row accounting: served rows must   */
/* count into m_rows like CONF-delivered ones).                        */
/* ------------------------------------------------------------------ */
static int
testCteLookupRowCache(Ndb *ndb, MYSQL *conn)
{
  const int NUM_ROWS = 600;
  const int HIT_ROWS = NUM_ROWS / 2;         // odd pks, grp 7
  const Int64 EXPECTED_TOTAL = HIT_ROWS;     // val=1 per grp-7 row
  printf("Test 29: CTE_LOOKUP row-payload cache, %d rows ... ", NUM_ROWS);
  fflush(stdout);

  if (sqlExec(conn, "DELETE FROM cte_src") != 0) {
    printf("FAILED (delete)\n");
    return -1;
  }
  char sql[16384];
  int pos = 0;
  bool first = true;
  for (int pk = 1; pk <= NUM_ROWS; pk++) {
    int grp = (pk % 2 == 1) ? 7 : 8;
    if (first) {
      pos = snprintf(sql, sizeof(sql), "INSERT INTO cte_src VALUES ");
      first = false;
    } else {
      pos += snprintf(sql + pos, sizeof(sql) - pos, ",");
    }
    pos += snprintf(sql + pos, sizeof(sql) - pos, "(%d,%d,1)", pk, grp);
    if (pk % 200 == 0 || pk == NUM_ROWS) {
      if (sqlExec(conn, sql) != 0) {
        printf("FAILED (seed at pk=%d)\n", pk);
        return -1;
      }
      first = true;
      pos = 0;
    }
  }

  NdbDictionary::Dictionary *dict = ndb->getDictionary();
  dict->invalidateTable(CTE_SRC_TABLE);
  dict->invalidateTable(CTE_VIRTUAL_TABLE);
  const NdbDictionary::Table *srcTab = dict->getTable(CTE_SRC_TABLE);
  const NdbDictionary::Table *virtTab = dict->getTable(CTE_VIRTUAL_TABLE);
  if (srcTab == nullptr || virtTab == nullptr) {
    printf("FAILED (table lookup: %s)\n", dict->getNdbError().message);
    return -1;
  }
  const NdbDictionary::Column *grpCol = srcTab->getColumn("grp");
  if (grpCol == nullptr) {
    printf("FAILED (column lookup: grp)\n");
    return -1;
  }
  const Uint32 grpColNo = grpCol->getColumnNo();

  /* Body WHERE grp = 7 (Test 28 pattern). */
  Uint32 codeBuf[32];
  NdbInterpretedCode filterCode(srcTab, codeBuf,
                                sizeof(codeBuf) / sizeof(codeBuf[0]));
  const Uint32 seven = 7;
  if (filterCode.branch_col_eq(&seven, sizeof(seven), grpColNo, 0) != 0 ||
      filterCode.interpret_exit_nok() != 0 ||
      filterCode.def_label(0) != 0 ||
      filterCode.interpret_exit_ok() != 0 ||
      filterCode.finalise() != 0) {
    printf("FAILED (build filter: %s)\n", filterCode.getNdbError().message);
    return -1;
  }

  NdbAggregator cteAgg(srcTab);
  if (!cteAgg.GroupBy("grp") || !cteAgg.LoadColumn("val", 0) ||
      !cteAgg.Sum(0, 0) || !cteAgg.Finalize()) {
    printf("FAILED (cteAgg: %s)\n", cteAgg.GetError().err_msg_);
    return -1;
  }

  NdbQueryBuilder *qb = NdbQueryBuilder::create();
  if (qb == nullptr) { printf("FAILED (create)\n"); return -1; }
  qb->beginCteSubtree(0);
  {
    NdbQueryOptions bodyScanOpts;
    bodyScanOpts.setInterpretedCode(filterCode);
    const NdbQueryTableScanOperationDef *scan =
        qb->scanTable(srcTab, &bodyScanOpts);
    const NdbQueryOperand *key[] = { qb->linkedValue(scan, "pk"), nullptr };
    NdbQueryOptions opts;
    opts.setMatchType(NdbQueryOptions::MatchNonNull);
    opts.setAggregation(cteAgg);
    qb->readTuple(srcTab, key, &opts);
  }
  qb->endCteSubtree();
  if (qb->defineCte(0, srcTab, cteAgg, /*depMask=*/0,
                    QN_CteSubtreeNode::CTE_SINGLE_GROUP) != 0) {
    printf("FAILED (defineCte)\n");
    qb->destroy();
    return -1;
  }

  /* Main query: real-table scan + pass-through CTE_LOOKUP by grp. */
  const NdbQueryTableScanOperationDef *mainScan = qb->scanTable(srcTab);
  const NdbQueryOperand *cteKey[] = {
      qb->linkedValue(mainScan, "grp"), nullptr
  };
  NdbQueryOptions lookupOpts;
  lookupOpts.setMatchType(NdbQueryOptions::MatchNonNull);
  if (qb->lookupCte(0, 2, virtTab, cteKey, &lookupOpts) == nullptr) {
    printf("FAILED (lookupCte: %s)\n", qb->getNdbError().message);
    qb->destroy();
    return -1;
  }

  const NdbQueryDef *queryDef = qb->prepare(ndb);
  if (queryDef == nullptr) {
    printf("FAILED (prepare: %s)\n", qb->getNdbError().message);
    qb->destroy();
    return -1;
  }
  qb->destroy();

  NdbTransaction *trans = ndb->startTransaction();
  if (trans == nullptr) {
    printf("FAILED (startTransaction)\n");
    queryDef->destroy();
    return -1;
  }
  NdbQuery *query = trans->createQuery(queryDef);
  if (query == nullptr) {
    printf("FAILED (createQuery: %s)\n", trans->getNdbError().message);
    trans->close(); queryDef->destroy();
    return -1;
  }
  const Uint32 mainOpNo = queryDef->getNoOfOperations() - 2;
  const Uint32 cteOpNo  = queryDef->getNoOfOperations() - 1;
  NdbQueryOperation *mainOp = query->getQueryOperation(mainOpNo);
  NdbQueryOperation *cteOp  = query->getQueryOperation(cteOpNo);
  /* attrId order (see Test 19's note). */
  NdbRecAttr *raPk  = mainOp->getValue("pk");
  NdbRecAttr *raGrp = mainOp->getValue("grp");
  NdbRecAttr *raCteGrp = cteOp->getValue("grp");
  NdbRecAttr *raTotal = cteOp->getValue("total");

  if (trans->execute(NdbTransaction::NoCommit) != 0) {
    printf("FAILED (execute: %s)\n", trans->getNdbError().message);
    trans->close(); queryDef->destroy();
    return -1;
  }

  bool seenPk[601] = { false };
  Uint32 rowCount = 0;
  NdbQuery::NextResultOutcome outcome;
  while ((outcome = query->nextResult(true)) == NdbQuery::NextResult_gotRow) {
    rowCount++;
    Int32 pk = raPk->int32_value();
    Int32 grp = raGrp->int32_value();
    Int32 cteGrp = raCteGrp->int32_value();
    Int64 tot = raTotal->int64_value();
    if (pk < 1 || pk > NUM_ROWS || seenPk[pk] || pk % 2 != 1 ||
        grp != 7 || cteGrp != 7 || tot != EXPECTED_TOTAL) {
      printf("FAILED (bad row pk=%d grp=%d cteGrp=%d total=%lld at row %u)\n",
             pk, grp, cteGrp, (long long)tot, rowCount);
      query->close(); trans->close(); queryDef->destroy();
      return -1;
    }
    seenPk[pk] = true;
  }
  if (outcome == NdbQuery::NextResult_error) {
    printf("FAILED (nextResult: %s)\n", query->getNdbError().message);
    query->close(); trans->close(); queryDef->destroy();
    return -1;
  }

  query->close();
  trans->close();
  queryDef->destroy();

  if (rowCount != (Uint32)HIT_ROWS) {
    printf("FAILED (expected %d rows, got %u)\n", HIT_ROWS, rowCount);
    return -1;
  }
  printf("OK (%u rows, every odd pk exactly once)\n", rowCount);
  return 0;
}

/* ------------------------------------------------------------------ */
/* Tests 30-31: E-23, CTE keys longer than 4092 bytes                  */
/*                                                                     */
/* Finding E-23 (claude_files/dbspj/dbspj_query_execution.html,        */
/* section 8).  A CTE is materialized in the data nodes: each node     */
/* groups its own rows, then DBLQH continueJoinAggRedistribute sends   */
/* every group to its owner node (a hash of the group key) in          */
/* JOIN_AGG_REDISTRIBUTE_REQ, and execJOIN_AGG_REDISTRIBUTE_REQ merges */
/* it there.  A CTE_LOOKUP into a grouped CTE with more than one owner */
/* node hashes its probe key in DBSPJ cte_lookup_send and sends        */
/* CTE_LOOKUP_REQ to the owner.  Both sites take a key of at most      */
/* MAX_KEY_SIZE_IN_WORDS (1023 words, 4092 bytes), with an ndbrequire, */
/* and nothing before them checked the length:                         */
/*   - receiver, DblqhMain.cpp: ndbrequire(keyWords <=                 */
/*     MAX_KEY_SIZE_IN_WORDS) in execJOIN_AGG_REDISTRIBUTE_REQ (also   */
/*     on the key section of the single-group form).  The sender did   */
/*     not check.  A CTE grouped by a VARCHAR(6000) latin1 column      */
/*     holding 5000-byte values stopped the receiving data nodes.      */
/*   - cte_lookup_send, DbspjMain.cpp: ndbrequire(keyPtr.sz <=         */
/*     MAX_KEY_SIZE_IN_WORDS) on the probe key, which comes from the   */
/*     parent row.  A 5000-byte parent value stopped the data node.    */
/* A key is one AttributeHeader word plus the column data (2 length    */
/* bytes and the value), padded to words: a 3990-byte value is 999     */
/* words and fits, a 5000-byte value is 1252 words.                    */
/*                                                                     */
/* The fix: error 20023 (DbspjErr::CteKeyTooLong).  The sender aborts  */
/* the CTE for any group key over 4092 bytes, checked for every group  */
/* whether its owner is local or remote; the receiver REFs with 20023  */
/* instead of stopping; cte_lookup_send fails the query with 20023.    */
/* RonSQL now refuses such CTEs at prepare time (ronsql_cte tests      */
/* spj_ronsql_e23_wide_group_key / _wide_lookup_key), so these tests   */
/* reach the kernel checks through the NDB API, as any other client    */
/* can.  The receiver check is not reached from here: the sender       */
/* refuses the group first.                                            */
/*                                                                     */
/* Expected now: the query fails with 20023, every data node is still  */
/* STARTED with its old connection count (no stop, no restart), the    */
/* DBTC and DBSPJ leak checks (DUMP 2560, 2650) pass, and the control  */
/* query gives its result again.                                       */
/*                                                                     */
/* On one data node neither site runs (no redistribution; one owner,   */
/* so the probe goes to the local DBLQH, which REFs a long key with    */
/* 1262 itself), so the tests are skipped there.  ndb_push_agg and     */
/* ndb_push_agg_jit run one data node, ndb_push_agg_dist runs two.     */
/*                                                                     */
/* Query shape (runE23CteLookup):                                      */
/*   WITH c AS (SELECT v, COUNT(*) AS n FROM <cte table> GROUP BY v)   */
/*   SELECT COUNT(*) FROM <main table> m JOIN c ON c.v = m.v           */
/* CTE body: scan + readTuple self-join on id carrying the CTE         */
/* aggregator, as in the other tests; main: scan + inner CTE_LOOKUP    */
/* aggregate leaf with COUNT(*).                                       */
/* ------------------------------------------------------------------ */

static const int E23_ROWS = 40;    /* rows of e23_g and e23_n */
static const int E23_GROUPS = 20;  /* distinct values, two rows each */

/* The join-aggregation leak checks that exist in every build (DBLQH's
 * need VM_TRACE or ERROR_INSERT).  Each stops its node on a leak. */
static const int E23_LEAK_DUMPS[] = {
    DumpStateOrd::TcDumpJoinAggRecords,
    DumpStateOrd::SpjDumpRequests};

/* e23_g: E23_ROWS rows, value (id - 1) % E23_GROUPS as 4 digits and
 * then 4996 'x' (5000 bytes); e23_n: the same values cut to 3990
 * bytes. */
static int
e23SeedGroupTables(MYSQL *conn)
{
  if (sqlExec(conn, "DELETE FROM e23_g") != 0 ||
      sqlExec(conn, "DELETE FROM e23_n") != 0) {
    return -1;
  }
  char sql[4096];
  int pos = snprintf(sql, sizeof(sql), "INSERT INTO e23_g VALUES ");
  for (int id = 1; id <= E23_ROWS && pos < (int)sizeof(sql); id++) {
    pos += snprintf(sql + pos, sizeof(sql) - pos,
                    "%s(%d,CONCAT(LPAD(%d,4,'0'),REPEAT('x',4996)))",
                    id == 1 ? "" : ",", id, (id - 1) % E23_GROUPS);
  }
  if (pos >= (int)sizeof(sql)) {
    fprintf(stderr, "e23_g INSERT statement too long\n");
    return -1;
  }
  if (sqlExec(conn, sql) != 0) return -1;
  return sqlExec(conn,
                 "INSERT INTO e23_n SELECT id, LEFT(v, 3990) FROM e23_g");
}

/* e23_s: 'k1'..'k5', two rows each. */
static int
e23SeedShortTable(MYSQL *conn)
{
  if (sqlExec(conn, "DELETE FROM e23_s") != 0) return -1;
  return sqlExec(conn,
                 "INSERT INTO e23_s VALUES "
                 "(1,'k1'),(2,'k1'),(3,'k2'),(4,'k2'),(5,'k3'),"
                 "(6,'k3'),(7,'k4'),(8,'k4'),(9,'k5'),(10,'k5')");
}

/* After a query that failed (Tests 30-31 with 20023, Tests 36-39 with
 * a refused key or GROUP BY value): every data node is still STARTED
 * with the connection count it had in `before` (a stop changes it,
 * even one followed by an automatic restart), and DBTC and DBSPJ hold
 * nothing of the query. */
static int
e23CheckDataNodes(NdbRestarter &restarter,
                  const std::map<int, int> &before, const char *label)
{
  std::map<int, int> after;
  if (!readStartedNodeConnections(restarter, after, label)) {
    printf("FAILED (%s: a data node is not started)\n", label);
    return -1;
  }
  if (after != before) {
    printf("FAILED (%s: a data node stopped or restarted)\n", label);
    return -1;
  }
  if (joinAggCheckLeaks(nullptr, restarter, label, E23_LEAK_DUMPS,
                        NDB_ARRAY_SIZE(E23_LEAK_DUMPS),
                        /*settleMs=*/500, /*timeoutMs=*/30000) != 0) {
    printf("FAILED (%s: DBTC/DBSPJ leak check)\n", label);
    return -1;
  }
  return 0;
}

/*
 * runE23CteLookup — runs
 *   WITH c AS (SELECT v, COUNT(*) AS n FROM <cteTabName> GROUP BY v)
 *   SELECT COUNT(*) FROM <mainTabName> m JOIN c ON c.v = m.v
 * CTE body: scan + readTuple self-join on id with the CTE aggregator;
 * main: scan of mainTabName + inner CTE_LOOKUP leaf with COUNT(*).
 *
 * The CTE virtual table [v PK, n BIGINT UNSIGNED] is built in memory,
 * as in Test 22: lookupCte binds the key operand to the virtual
 * primary key, which must have the type, length and charset of the
 * parent column, and MySQL cannot create a VARCHAR(4000) or
 * VARCHAR(6000) primary key (3072-byte key limit).
 *
 * Returns 0 with *countOut set when the query succeeded, 1 with
 * *errorOut set when it failed, -1 when it could not be built (the
 * reason is printed).
 */
static int
runE23CteLookup(Ndb *ndb, const char *cteTabName, const char *mainTabName,
                const char *label, Int64 *countOut, int *errorOut)
{
  *countOut = -1;
  *errorOut = 0;

  NdbDictionary::Dictionary *dict = ndb->getDictionary();
  dict->invalidateTable(cteTabName);
  dict->invalidateTable(mainTabName);
  const NdbDictionary::Table *cteTab = dict->getTable(cteTabName);
  const NdbDictionary::Table *mainTab = dict->getTable(mainTabName);
  if (cteTab == nullptr || mainTab == nullptr) {
    printf("FAILED (%s table lookup: %s)\n", label,
           dict->getNdbError().message);
    return -1;
  }
  const NdbDictionary::Column *keySrc = cteTab->getColumn("v");
  if (keySrc == nullptr || mainTab->getColumn("v") == nullptr) {
    printf("FAILED (%s column lookup: v)\n", label);
    return -1;
  }

  NdbDictionary::Table virtTabSyn("__cte_e23_virt");
  {
    NdbDictionary::Column vCol;
    vCol.setName("v");
    vCol.setType(keySrc->getType());
    vCol.setLength(keySrc->getLength());
    vCol.setPrecision(keySrc->getPrecision());
    vCol.setScale(keySrc->getScale());
    vCol.setCharset(keySrc->getCharset());
    vCol.setPrimaryKey(true);
    vCol.setNullable(false);
    virtTabSyn.addColumn(vCol);

    NdbDictionary::Column nCol;
    nCol.setName("n");
    nCol.setType(NdbDictionary::Column::Bigunsigned);
    nCol.setLength(1);
    nCol.setPrimaryKey(false);
    nCol.setNullable(true);
    virtTabSyn.addColumn(nCol);
  }
  {
    NdbError vtErr;
    if (virtTabSyn.aggregate(vtErr) != 0) {
      printf("FAILED (%s virtTab aggregate: %d %s)\n", label,
             vtErr.code, vtErr.message);
      return -1;
    }
  }
  const NdbDictionary::Table *virtTab = &virtTabSyn;

  NdbAggregator cteAgg(cteTab);
  if (!cteAgg.GroupBy("v") ||
      !cteAgg.LoadUint64(1, 0) ||
      !cteAgg.Count(0, 0) ||
      !cteAgg.Finalize()) {
    printf("FAILED (%s cteAgg: %s)\n", label, cteAgg.GetError().err_msg_);
    return -1;
  }

  NdbAggregator mainAgg(mainTab);
  if (!mainAgg.LoadUint64(1, 0) ||
      !mainAgg.Count(0, 0) ||
      !mainAgg.Finalize()) {
    printf("FAILED (%s mainAgg: %s)\n", label,
           mainAgg.GetError().err_msg_);
    return -1;
  }

  NdbQueryBuilder *qb = NdbQueryBuilder::create();
  if (qb == nullptr) { printf("FAILED (%s create)\n", label); return -1; }

  qb->beginCteSubtree(0);
  const NdbQueryTableScanOperationDef *cteScanOp = qb->scanTable(cteTab);
  if (cteScanOp == nullptr) {
    printf("FAILED (%s CTE scan: %s)\n", label, qb->getNdbError().message);
    qb->destroy();
    return -1;
  }
  const NdbQueryOperand *cteJoinKey[] = {
      qb->linkedValue(cteScanOp, "id"), nullptr
  };
  NdbQueryOptions cteLeafOpts;
  cteLeafOpts.setMatchType(NdbQueryOptions::MatchNonNull);
  cteLeafOpts.setAggregation(cteAgg);
  if (qb->readTuple(cteTab, cteJoinKey, &cteLeafOpts) == nullptr) {
    printf("FAILED (%s CTE leaf: %s)\n", label, qb->getNdbError().message);
    qb->destroy();
    return -1;
  }
  qb->endCteSubtree();
  if (qb->defineCte(0, cteTab, cteAgg) != 0) {
    printf("FAILED (%s defineCte: %s)\n", label, qb->getNdbError().message);
    qb->destroy();
    return -1;
  }

  const NdbQueryTableScanOperationDef *mainScanOp = qb->scanTable(mainTab);
  if (mainScanOp == nullptr) {
    printf("FAILED (%s main scan: %s)\n", label, qb->getNdbError().message);
    qb->destroy();
    return -1;
  }
  const NdbQueryOperand *cteKey[] = {
      qb->linkedValue(mainScanOp, "v"), nullptr
  };
  NdbQueryOptions cteLookupOpts;
  cteLookupOpts.setMatchType(NdbQueryOptions::MatchNonNull);
  cteLookupOpts.setAggregation(mainAgg);
  if (qb->lookupCte(0, 2, virtTab, cteKey, &cteLookupOpts) == nullptr) {
    printf("FAILED (%s lookupCte: %s)\n", label, qb->getNdbError().message);
    qb->destroy();
    return -1;
  }

  const NdbQueryDef *queryDef = qb->prepare(ndb);
  if (queryDef == nullptr) {
    printf("FAILED (%s prepare: %s)\n", label, qb->getNdbError().message);
    qb->destroy();
    return -1;
  }
  qb->destroy();

  NdbTransaction *trans = ndb->startTransaction();
  if (trans == nullptr) {
    printf("FAILED (%s startTransaction: %s)\n", label,
           ndb->getNdbError().message);
    queryDef->destroy();
    return -1;
  }
  NdbQuery *query = trans->createQuery(queryDef);
  if (query == nullptr) {
    printf("FAILED (%s createQuery: %s)\n", label,
           trans->getNdbError().message);
    trans->close();
    queryDef->destroy();
    return -1;
  }

  bool sawError = false;
  int errorCode = 0;
  if (trans->execute(NdbTransaction::NoCommit) != 0) {
    sawError = true;
    errorCode = trans->getNdbError().code;
    V("\n  %s execute error: %d: %s", label, errorCode,
      trans->getNdbError().message);
  } else {
    NdbQuery::NextResultOutcome outcome;
    while ((outcome = query->nextResult(true)) ==
           NdbQuery::NextResult_gotRow) {
      /* nothing: the main aggregator carries the count */
    }
    if (outcome == NdbQuery::NextResult_error) {
      sawError = true;
      errorCode = query->getNdbError().code;
      V("\n  %s drain error: %d: %s", label, errorCode,
        query->getNdbError().message);
    }
  }

  Int64 count = -1;
  if (!sawError) {
    NdbAggregator *resultAgg = query->getAggregator();
    if (resultAgg != nullptr) {
      NdbAggregator::ResultRecord rec = resultAgg->FetchResultRecord();
      if (!rec.end()) {
        NdbAggregator::Result countRes = rec.FetchAggregationResult();
        count = countRes.data_int64();
      }
    }
  }

  query->close();
  trans->close();
  queryDef->destroy();

  if (sawError) {
    *errorOut = errorCode;
    return 1;
  }
  *countOut = count;
  return 0;
}

/* ------------------------------------------------------------------ */
/* Test 30: E-23 group key, the redistribution sender                  */
/*                                                                     */
/* e23_g: ids 1..40, 20 distinct 5000-byte values (the 4-digit number  */
/* (id - 1) % 20, then 4996 'x'), two rows each, spread over the       */
/* fragments by id.  e23_n: the same values cut to 3990 bytes, in a    */
/* VARCHAR(4000).  e23_s: 'k1'..'k5', two rows each.                   */
/*   (a) control: CTE over e23_n (20 groups of 999-word keys), main    */
/*       scan e23_n: every row finds its group -> COUNT = 40.          */
/*   (b) CTE over e23_g, main scan e23_s: the group keys are 1252      */
/*       words -> the redistribution aborts the CTE with 20023.  The   */
/*       probe keys are short and match no group (COUNT = 0 had the    */
/*       CTE been built), so the error cannot come from                */
/*       cte_lookup_send.                                              */
/*       Before the fix: both data nodes stopped on                    */
/*       ndbrequire(keyWords <= MAX_KEY_SIZE_IN_WORDS), DblqhMain.cpp. */
/*   (c) all data nodes up and not restarted, no DBTC/DBSPJ leak, and  */
/*       (a) again gives COUNT = 40.                                   */
/* ------------------------------------------------------------------ */

static int
testCteE23WideGroupKey(Ndb *ndb, MYSQL *conn)
{
  const int keyTooLong = DbspjErr::CteKeyTooLong;  /* 20023 */
  printf("Test 30: E-23 CTE group key over 4092 bytes ... ");
  fflush(stdout);

  /* getNumDbNodes() also connects restarter to the management server. */
  NdbRestarter restarter(g_connectString);
  const int dataNodes = restarter.getNumDbNodes();
  if (dataNodes < 0) {
    printf("FAILED (no data node count from the management server)\n");
    return -1;
  }
  if (dataNodes < 2) {
    printf("SKIPPED (needs two data nodes, the cluster has %d)\n",
           dataNodes);
    return 0;
  }

  if (e23SeedGroupTables(conn) != 0 || e23SeedShortTable(conn) != 0) {
    printf("FAILED (seed e23_g, e23_n, e23_s)\n");
    return -1;
  }
  std::map<int, int> nodesBefore;
  if (!readStartedNodeConnections(restarter, nodesBefore, "Test 30")) {
    printf("FAILED (data nodes not started before the test)\n");
    return -1;
  }

  Int64 count = -1;
  int error = 0;

  /* (a) control: 999-word group and probe keys fit. */
  int rc = runE23CteLookup(ndb, E23_NARROW_TABLE, E23_NARROW_TABLE,
                           "control", &count, &error);
  if (rc < 0) return -1;
  if (rc != 0 || count != E23_ROWS) {
    printf("FAILED (control: error %d, COUNT=%lld, expected COUNT=%d)\n",
           error, (long long)count, E23_ROWS);
    return -1;
  }

  /* (b) 1252-word group keys: the redistribution refuses them. */
  rc = runE23CteLookup(ndb, E23_WIDE_TABLE, E23_SHORT_TABLE, "wide",
                       &count, &error);
  if (rc < 0) return -1;
  if (rc == 0) {
    printf("FAILED (wide: the query completed, COUNT=%lld; expected "
           "error %d)\n", (long long)count, keyTooLong);
    return -1;
  }
  if (error != keyTooLong) {
    printf("FAILED (wide: expected error %d, got %d)\n",
           keyTooLong, error);
    return -1;
  }
  V("\n  wide: error %d as expected", error);

  /* (c) no data node stopped, nothing leaked, the control still runs. */
  if (e23CheckDataNodes(restarter, nodesBefore, "Test 30") != 0) return -1;
  rc = runE23CteLookup(ndb, E23_NARROW_TABLE, E23_NARROW_TABLE,
                       "control again", &count, &error);
  if (rc < 0) return -1;
  if (rc != 0 || count != E23_ROWS) {
    printf("FAILED (control again: error %d, COUNT=%lld, expected "
           "COUNT=%d)\n", error, (long long)count, E23_ROWS);
    return -1;
  }

  printf("OK (control COUNT=%d, wide group key error %d, data nodes up)\n",
         E23_ROWS, keyTooLong);
  return 0;
}

/* ------------------------------------------------------------------ */
/* Test 31: E-23 CTE_LOOKUP probe key, DBSPJ cte_lookup_send           */
/*                                                                     */
/* e23_s: 'k1'..'k5', two rows each -> a CTE of 5 short groups, which  */
/* gets past the redistribution.  e23_w: (1,'k1'), (2,'k2').  Both     */
/* columns are VARCHAR(6000) latin1, as a CTE_LOOKUP key operand must  */
/* have the type of the virtual key column.                            */
/*   (a) control: CTE over e23_s, main scan e23_w -> COUNT = 2.        */
/*   (b) e23_w gets three 5000-byte values (ids 3..5, 'w3'.. then      */
/*       4998 'x'): their probe keys are 1252 words -> cte_lookup_send */
/*       fails the query with 20023.                                   */
/*       Before the fix: the data node stopped on the                  */
/*       ndbrequire(keyPtr.sz <= MAX_KEY_SIZE_IN_WORDS) in             */
/*       DbspjMain.cpp.                                                */
/*   (c) all data nodes up and not restarted, no DBTC/DBSPJ leak; with */
/*       the wide rows deleted, (a) again gives COUNT = 2.             */
/* ------------------------------------------------------------------ */

static int
testCteE23WideLookupKey(Ndb *ndb, MYSQL *conn)
{
  const int keyTooLong = DbspjErr::CteKeyTooLong;  /* 20023 */
  const Int64 shortHits = 2;  /* e23_w 'k1' and 'k2' */
  printf("Test 31: E-23 CTE_LOOKUP key over 4092 bytes ... ");
  fflush(stdout);

  /* getNumDbNodes() also connects restarter to the management server. */
  NdbRestarter restarter(g_connectString);
  const int dataNodes = restarter.getNumDbNodes();
  if (dataNodes < 0) {
    printf("FAILED (no data node count from the management server)\n");
    return -1;
  }
  if (dataNodes < 2) {
    printf("SKIPPED (needs two data nodes, the cluster has %d)\n",
           dataNodes);
    return 0;
  }

  if (e23SeedShortTable(conn) != 0 ||
      sqlExec(conn, "DELETE FROM e23_w") != 0 ||
      sqlExec(conn, "INSERT INTO e23_w VALUES (1,'k1'),(2,'k2')") != 0) {
    printf("FAILED (seed e23_s, e23_w)\n");
    return -1;
  }
  std::map<int, int> nodesBefore;
  if (!readStartedNodeConnections(restarter, nodesBefore, "Test 31")) {
    printf("FAILED (data nodes not started before the test)\n");
    return -1;
  }

  Int64 count = -1;
  int error = 0;

  /* (a) control: short probe keys. */
  int rc = runE23CteLookup(ndb, E23_SHORT_TABLE, E23_PROBE_TABLE,
                           "control", &count, &error);
  if (rc < 0) return -1;
  if (rc != 0 || count != shortHits) {
    printf("FAILED (control: error %d, COUNT=%lld, expected COUNT=%lld)\n",
           error, (long long)count, (long long)shortHits);
    return -1;
  }

  /* (b) three parent rows with 1252-word probe keys. */
  if (sqlExec(conn,
              "INSERT INTO e23_w VALUES "
              "(3,CONCAT('w3',REPEAT('x',4998))),"
              "(4,CONCAT('w4',REPEAT('x',4998))),"
              "(5,CONCAT('w5',REPEAT('x',4998)))") != 0) {
    printf("FAILED (insert the wide e23_w rows)\n");
    return -1;
  }
  rc = runE23CteLookup(ndb, E23_SHORT_TABLE, E23_PROBE_TABLE, "wide",
                       &count, &error);
  if (rc < 0) return -1;
  if (rc == 0) {
    printf("FAILED (wide: the query completed, COUNT=%lld; expected "
           "error %d)\n", (long long)count, keyTooLong);
    return -1;
  }
  if (error != keyTooLong) {
    printf("FAILED (wide: expected error %d, got %d)\n",
           keyTooLong, error);
    return -1;
  }
  V("\n  wide: error %d as expected", error);

  /* (c) no data node stopped, nothing leaked, the control still runs. */
  if (e23CheckDataNodes(restarter, nodesBefore, "Test 31") != 0) return -1;
  if (sqlExec(conn, "DELETE FROM e23_w WHERE id >= 3") != 0) {
    printf("FAILED (delete the wide e23_w rows)\n");
    return -1;
  }
  rc = runE23CteLookup(ndb, E23_SHORT_TABLE, E23_PROBE_TABLE,
                       "control again", &count, &error);
  if (rc < 0) return -1;
  if (rc != 0 || count != shortHits) {
    printf("FAILED (control again: error %d, COUNT=%lld, expected "
           "COUNT=%lld)\n", error, (long long)count, (long long)shortHits);
    return -1;
  }

  printf("OK (control COUNT=%lld, wide probe key error %d, data nodes up)\n",
         (long long)shortHits, keyTooLong);
  return 0;
}

/* ------------------------------------------------------------------ */
/* Test 32: CTE_SCAN filter on a scalar CTE (finding K-2)              */
/*                                                                     */
/*   WITH cte0 AS (SELECT SUM(val) AS result FROM cte_src)             */
/*   SELECT result FROM cte0 WHERE result > threshold                  */
/*                                                                     */
/* scanCte(0) is the root.  cte_src is seeded with the baseline rows   */
/* again, so result = 150.                                             */
/*   (a) threshold 149: the filter keeps the row, 1 row of 150.        */
/*   (b) threshold 150: the filter rejects it, 0 rows.                 */
/*                                                                     */
/* The scalar arm of cteScanEmitResults counted its row in             */
/* CTE_SCAN_CONF.numRows also when the filter rejected it.  DBSPJ adds */
/* numRows to the rows the API waits for, so in (b) nextResult waited  */
/* for a row that never came, until the receive timeout failed the     */
/* query.  Test 14 rejects every group of a grouped CTE only.          */
/* ------------------------------------------------------------------ */

/* Run the query above.  Returns 0 with the number of rows and the last
 * result read, or -1 after printing FAILED. */
static int
runScalarCteScanFilter(Ndb *ndb, const char *label, Int64 threshold,
                       Uint32 *rowCount, Int64 *result)
{
  NdbDictionary::Dictionary *dict = ndb->getDictionary();
  const NdbDictionary::Table *srcTab = dict->getTable(CTE_SRC_TABLE);
  const NdbDictionary::Table *virtTab =
      dict->getTable(CTE_SCALAR_VIRTUAL_TABLE);
  if (srcTab == nullptr || virtTab == nullptr) {
    printf("FAILED (%s: table lookup: %s)\n", label,
           dict->getNdbError().message);
    return -1;
  }

  /* CTE 0: SUM(val) without GROUP BY. */
  NdbAggregator cteAgg(srcTab);
  if (!cteAgg.LoadColumn("val", 0) || !cteAgg.Sum(0, 0) ||
      !cteAgg.Finalize()) {
    printf("FAILED (%s: cteAgg)\n", label);
    return -1;
  }

  /* Keep the row when result > threshold: branch_linked_mem_ge branches
   * when the column is <= the value.  A scalar root has no group key
   * and no parent columns, so the result is at linked position 0. */
  Uint32 codeBuf[64];
  NdbInterpretedCode filterCode(virtTab, codeBuf,
                                sizeof(codeBuf) / sizeof(codeBuf[0]));
  const Uint32 REJECT = 0;
  const Uint32 resultAttrId = virtTab->getColumn("result")->getColumnNo();
  if (filterCode.branch_linked_mem_ge(0, virtTab, resultAttrId,
                                       &threshold, sizeof(threshold),
                                       REJECT) != 0 ||
      filterCode.interpret_exit_ok() != 0 ||
      filterCode.def_label(REJECT) != 0 ||
      filterCode.interpret_exit_nok() != 0 ||
      filterCode.finalise() != 0) {
    printf("FAILED (%s: build filter)\n", label);
    return -1;
  }

  NdbQueryBuilder *qb = NdbQueryBuilder::create();
  if (qb == nullptr) {
    printf("FAILED (%s: NdbQueryBuilder::create)\n", label);
    return -1;
  }
  qb->beginCteSubtree(0);
  {
    const NdbQueryTableScanOperationDef *scan = qb->scanTable(srcTab);
    const NdbQueryOperand *key[] = { qb->linkedValue(scan, "pk"), nullptr };
    NdbQueryOptions opts;
    opts.setMatchType(NdbQueryOptions::MatchNonNull);
    opts.setAggregation(cteAgg);
    qb->readTuple(srcTab, key, &opts);
  }
  qb->endCteSubtree();
  qb->defineCte(0, srcTab, cteAgg);

  NdbQueryOptions scanOpts;
  scanOpts.setInterpretedCode(filterCode);
  if (qb->scanCte(0, 1, virtTab, &scanOpts) == nullptr) {
    printf("FAILED (%s: scanCte: %s)\n", label, qb->getNdbError().message);
    qb->destroy();
    return -1;
  }

  const NdbQueryDef *queryDef = qb->prepare(ndb);
  if (queryDef == nullptr) {
    printf("FAILED (%s: prepare: %s)\n", label, qb->getNdbError().message);
    qb->destroy();
    return -1;
  }
  qb->destroy();

  NdbTransaction *trans = ndb->startTransaction();
  if (trans == nullptr) {
    printf("FAILED (%s: startTransaction)\n", label);
    queryDef->destroy();
    return -1;
  }
  NdbQuery *query = trans->createQuery(queryDef);
  if (query == nullptr) {
    printf("FAILED (%s: createQuery: %s)\n", label,
           trans->getNdbError().message);
    trans->close();
    queryDef->destroy();
    return -1;
  }
  const Uint32 mainOpNo = queryDef->getNoOfOperations() - 1;
  NdbQueryOperation *mainOp = query->getQueryOperation(mainOpNo);
  NdbRecAttr *raResult =
      (mainOp != nullptr) ? mainOp->getValue("result") : nullptr;
  if (raResult == nullptr) {
    printf("FAILED (%s: getValue)\n", label);
    trans->close();
    queryDef->destroy();
    return -1;
  }

  if (trans->execute(NdbTransaction::NoCommit) != 0) {
    printf("FAILED (%s: execute: %s)\n", label,
           trans->getNdbError().message);
    trans->close();
    queryDef->destroy();
    return -1;
  }

  *rowCount = 0;
  NdbQuery::NextResultOutcome outcome;
  while ((outcome = query->nextResult(true)) == NdbQuery::NextResult_gotRow) {
    (*rowCount)++;
    *result = raResult->int64_value();
  }
  if (outcome == NdbQuery::NextResult_error) {
    const NdbError &error = query->getNdbError();
    printf("FAILED (%s: nextResult error %d: %s)\n", label, error.code,
           error.message);
    query->close();
    trans->close();
    queryDef->destroy();
    return -1;
  }

  query->close();
  trans->close();
  queryDef->destroy();
  return 0;
}

static int
testCteScanFilterScalar(Ndb *ndb, MYSQL *conn)
{
  printf("Test 32: CTE_SCAN filter on a scalar CTE ... ");
  fflush(stdout);

  /* Earlier tests seed cte_src with other rows. */
  if (sqlExec(conn, "DELETE FROM cte_src") != 0 ||
      sqlExec(conn,
              "INSERT INTO cte_src VALUES "
              "(1,1,10),(2,1,20),(3,2,30),(4,2,40),(5,3,50)") != 0) {
    printf("FAILED (seed)\n");
    return -1;
  }
  NdbDictionary::Dictionary *dict = ndb->getDictionary();
  dict->invalidateTable(CTE_SRC_TABLE);
  dict->invalidateTable(CTE_SCALAR_VIRTUAL_TABLE);

  const Int64 expectedSum = 150;
  Uint32 rows = 0;
  Int64 result = -1;

  /* (a) Control: the filter keeps the row. */
  if (runScalarCteScanFilter(ndb, "keep", expectedSum - 1, &rows,
                             &result) != 0)
    return -1;
  if (rows != 1 || result != expectedSum) {
    printf("FAILED (keep: expected 1 row of %lld, got %u rows, last %lld)\n",
           (long long)expectedSum, rows, (long long)result);
    return -1;
  }

  /* (b) The filter rejects the row: no row, and the scan completes. */
  rows = 0;
  result = -1;
  if (runScalarCteScanFilter(ndb, "reject", expectedSum, &rows,
                             &result) != 0)
    return -1;
  if (rows != 0) {
    printf("FAILED (reject: expected 0 rows, got %u, last %lld)\n",
           rows, (long long)result);
    return -1;
  }

  printf("OK (keep: 1 row of %lld; reject: 0 rows)\n",
         (long long)expectedSum);
  return 0;
}

/* ------------------------------------------------------------------ */
/* Test 33: CTE_LOOKUP filter — inline-type CHAR with charset 0        */
/*                                                                     */
/* The filter of Test 22 with csNumber 0 in its inline type word,      */
/* which NdbInterpretedCode::branch_linked_inline_ne sends as given.   */
/* DBTUP's handleBranchMemOpArgInlineType left the collation nullptr   */
/* for charset 0, and cmpChar dereferenced it when it compared the     */
/* staged group key: a debug data node failed its assert, a release    */
/* one crashed.  The filter now fails with error 40, and DBLQH fails   */
/* the CTE_LOOKUP with ZCTE_LOOKUP_FILTER_ERROR (1268).                */
/*   (a) the query fails with 1268;                                    */
/*   (b) every data node is still started, and none restarted;         */
/*   (c) Test 22's query, with the column's charset, gives COUNT = 2.  */
/* ------------------------------------------------------------------ */

static int
testCteLookupFilterInlineTypeNoCharset(Ndb *ndb, MYSQL * /*conn*/)
{
  const int filterError = 1268;  /* ZCTE_LOOKUP_FILTER_ERROR */
  printf("Test 33: CTE_LOOKUP filter (inline-type CHAR, charset 0) ... ");
  fflush(stdout);

  /* getNumDbNodes() also connects restarter to the management server. */
  NdbRestarter restarter(g_connectString);
  if (restarter.getNumDbNodes() < 0) {
    printf("FAILED (no data node count from the management server)\n");
    return -1;
  }
  std::map<int, int> nodesBefore;
  if (!readStartedNodeConnections(restarter, nodesBefore, "Test 33")) {
    printf("FAILED (data nodes not started before the test)\n");
    return -1;
  }

  const NdbDictionary::Table *srcTab = nullptr;
  CHARSET_INFO *tagCharset = nullptr;
  if (!getFilterSrcTag(ndb, &srcTab, &tagCharset)) return -1;

  /* (a) charset 0 for the CHAR(8) group key */
  Int64 count = -1;
  int error = 0;
  int rc = runInlineCharFilter(ndb, srcTab, tagCharset, 0, "charset 0",
                               &count, &error);
  if (rc < 0) return -1;
  if (rc == 0) {
    printf("FAILED (charset 0: the query completed, COUNT=%lld; expected "
           "error %d)\n", (long long)count, filterError);
    return -1;
  }
  if (error != filterError) {
    printf("FAILED (charset 0: expected error %d, got %d)\n", filterError,
           error);
    return -1;
  }
  V("\n  charset 0: error %d as expected", error);

  /* (b) no data node stopped */
  std::map<int, int> nodesAfter;
  if (!readStartedNodeConnections(restarter, nodesAfter, "Test 33")) {
    printf("FAILED (a data node is not started)\n");
    return -1;
  }
  if (nodesAfter != nodesBefore) {
    printf("FAILED (a data node stopped or restarted)\n");
    return -1;
  }

  /* (c) the same query with the column's charset */
  rc = runInlineCharFilter(ndb, srcTab, tagCharset,
                           (Uint32)tagCharset->number, "control", &count,
                           &error);
  if (rc < 0) return -1;
  if (rc != 0 || count != 2) {
    printf("FAILED (control: error %d, COUNT=%lld, expected COUNT=2)\n",
           rc != 0 ? error : 0, (long long)count);
    return -1;
  }

  printf("OK (charset 0: error %d, data nodes up; control COUNT=2)\n",
         filterError);
  return 0;
}

/* ------------------------------------------------------------------ */
/* Test 34: CTE_LOOKUP filter — BRANCH_LINKED_OP_LINKED, CHAR(8) with  */
/*          CHAR(12)                                                   */
/*                                                                     */
/* CTE: SELECT grp, MIN(t8) AS mn, MAX(t12) AS mx                      */
/*      FROM cmp_len_src GROUP BY grp                                  */
/*   grp=1: mn 'alpha' (CHAR(8)), mx 'alpha' (CHAR(12)) -> equal       */
/*   grp=2: mn 'beta', mx 'delta'                       -> mn < mx     */
/*   grp=3: mn 'gamma', mx 'gamma'                      -> equal       */
/* The main scan of cmp_len_src looks the CTE up by grp, with a filter */
/* that compares positions 1 (mn, 8 bytes) and 2 (mx, 12 bytes) as     */
/* CHAR, sizes 8 and 12 — the shape RonSQL emits for a string          */
/* col-vs-col compare of CHAR columns of different sizes:              */
/*   (a) accept mn = mx (reject via branch_linked_linked_ne): COUNT=3  */
/*   (b) accept mn < mx (reject via branch_linked_linked_le): COUNT=2  */
/* DBTUP's handleBranchLinkedOpLinked passed 8 and 12 to cmpChar,     */
/* which asserts one length: a debug data node stopped on the first    */
/* row.                                                                */
/* The two now compare padded (cmpCharAnyLength), and every data node  */
/* is still started.                                                   */
/* ------------------------------------------------------------------ */

static int
testCteLookupFilterLinkedLinkedCharSizes(Ndb *ndb, MYSQL *conn)
{
  printf("Test 34: CTE_LOOKUP filter (linked-vs-linked CHAR(8) / "
         "CHAR(12)) ... ");
  fflush(stdout);

  /* getNumDbNodes() also connects restarter to the management server. */
  NdbRestarter restarter(g_connectString);
  if (restarter.getNumDbNodes() < 0) {
    printf("FAILED (no data node count from the management server)\n");
    return -1;
  }
  std::map<int, int> nodesBefore;
  if (!readStartedNodeConnections(restarter, nodesBefore, "Test 34")) {
    printf("FAILED (data nodes not started before the test)\n");
    return -1;
  }

  if (sqlExec(conn, "DELETE FROM cmp_len_src") != 0 ||
      sqlExec(conn,
              "INSERT INTO cmp_len_src VALUES "
              "(1,1,'alpha','alpha'),(2,1,'beta','alpha'),"
              "(3,2,'beta','delta'),(4,2,'beta','beta'),"
              "(5,3,'gamma','gamma')") != 0) {
    printf("FAILED (seed cmp_len_src)\n");
    return -1;
  }

  NdbDictionary::Dictionary *dict = ndb->getDictionary();
  dict->invalidateTable(CMP_LEN_TABLE);
  const NdbDictionary::Table *srcTab = dict->getTable(CMP_LEN_TABLE);
  if (srcTab == nullptr) {
    printf("FAILED (cmp_len_src lookup: %s)\n", dict->getNdbError().message);
    return -1;
  }
  const NdbDictionary::Column *t8Col = srcTab->getColumn("t8");
  const NdbDictionary::Column *t12Col = srcTab->getColumn("t12");
  if (t8Col == nullptr || t12Col == nullptr ||
      t8Col->getCharset() == nullptr || t12Col->getCharset() == nullptr) {
    printf("FAILED (cmp_len_src.t8 / t12 or their charset)\n");
    return -1;
  }
  CHARSET_INFO *charset = t8Col->getCharset();
  const Uint32 csNumber = (Uint32)charset->number;
  const Uint32 size8 = (Uint32)t8Col->getLength();
  const Uint32 size12 = (Uint32)t12Col->getLength();
  if (size8 != 8 || size12 != 12) {
    printf("FAILED (t8 / t12 have %u / %u bytes, expected 8 / 12)\n",
           size8, size12);
    return -1;
  }

  /* In-memory virt table: [grp INT PK, mn CHAR(8), mx CHAR(12)], as
   * Test 24. */
  NdbDictionary::Table virtTabSyn("__cte_charsizes_virt");
  {
    NdbDictionary::Column grpCol;
    grpCol.setName("grp");
    grpCol.setType(NdbDictionary::Column::Int);
    grpCol.setLength(1);
    grpCol.setPrimaryKey(true);
    grpCol.setNullable(false);
    virtTabSyn.addColumn(grpCol);

    NdbDictionary::Column mnCol;
    mnCol.setName("mn");
    mnCol.setType(NdbDictionary::Column::Char);
    mnCol.setLength(size8);
    mnCol.setCharset(charset);
    mnCol.setPrimaryKey(false);
    mnCol.setNullable(true);
    virtTabSyn.addColumn(mnCol);

    NdbDictionary::Column mxCol;
    mxCol.setName("mx");
    mxCol.setType(NdbDictionary::Column::Char);
    mxCol.setLength(size12);
    mxCol.setCharset(charset);
    mxCol.setPrimaryKey(false);
    mxCol.setNullable(true);
    virtTabSyn.addColumn(mxCol);
  }
  {
    NdbError vtErr;
    if (virtTabSyn.aggregate(vtErr) != 0) {
      printf("FAILED (virtTab aggregate: %d %s)\n",
             vtErr.code, vtErr.message);
      return -1;
    }
  }
  const NdbDictionary::Table *virtTab = &virtTabSyn;

  struct SubCase {
    const char *name;
    bool useLe;      /* true: reject via _le (accept mn < mx) */
    Int64 expected;
  };
  const SubCase cases[] = {
      { "mn=mx", false, 3 },
      { "mn<mx", true, 2 },
  };

  for (const SubCase &sc : cases) {
    /* CTE 0 = GROUP BY grp, MIN(t8), MAX(t12). */
    NdbAggregator cteAgg(srcTab);
    if (!cteAgg.GroupBy("grp") ||
        !cteAgg.LoadColumn(t8Col->getAttrId(), 0) ||
        !cteAgg.LoadColumn(t12Col->getAttrId(), 1) ||
        !cteAgg.Min(0, 0) ||
        !cteAgg.Max(1, 1) ||
        !cteAgg.Finalize()) {
      printf("FAILED (%s cteAgg: %s)\n", sc.name,
             cteAgg.GetError().err_msg_);
      return -1;
    }

    /* Main aggregator: COUNT(*) over surviving main rows. */
    NdbAggregator mainAgg(srcTab);
    if (!mainAgg.LoadUint64(1, 0) ||
        !mainAgg.Count(0, 0) ||
        !mainAgg.Finalize()) {
      printf("FAILED (%s mainAgg: %s)\n", sc.name,
             mainAgg.GetError().err_msg_);
      return -1;
    }

    /* Filter: one BRANCH_LINKED_OP_LINKED comparing buffer positions
     * 1 (mn, 8 bytes) and 2 (mx, 12 bytes); position 0 is the GB key. */
    Uint32 codeBuf[64];
    NdbInterpretedCode filterCode(/*table=*/nullptr, codeBuf,
                                  sizeof(codeBuf) / sizeof(codeBuf[0]));
    const Uint32 REJECT = 0;
    const Uint32 typeId =
        static_cast<Uint32>(NdbDictionary::Column::Char);
    int rc = sc.useLe
        ? filterCode.branch_linked_linked_le(1, 2, typeId, csNumber,
                                             size8, size12, REJECT)
        : filterCode.branch_linked_linked_ne(1, 2, typeId, csNumber,
                                             size8, size12, REJECT);
    if (rc != 0 ||
        filterCode.interpret_exit_ok() != 0 ||
        filterCode.def_label(REJECT) != 0 ||
        filterCode.interpret_exit_nok() != 0 ||
        filterCode.finalise() != 0) {
      printf("FAILED (%s build filter: %s)\n", sc.name,
             filterCode.getNdbError().message);
      return -1;
    }

    NdbQueryBuilder *qb = NdbQueryBuilder::create();
    if (qb == nullptr) { printf("FAILED (%s create)\n", sc.name); return -1; }

    qb->beginCteSubtree(0);
    const NdbQueryTableScanOperationDef *cteScanOp = qb->scanTable(srcTab);
    if (cteScanOp == nullptr) {
      printf("FAILED (%s CTE scan: %s)\n", sc.name,
             qb->getNdbError().message);
      qb->destroy();
      return -1;
    }
    const NdbQueryOperand *cteJoinKey[] = {
        qb->linkedValue(cteScanOp, "pk"), nullptr
    };
    NdbQueryOptions cteLeafOpts;
    cteLeafOpts.setMatchType(NdbQueryOptions::MatchNonNull);
    cteLeafOpts.setAggregation(cteAgg);
    if (qb->readTuple(srcTab, cteJoinKey, &cteLeafOpts) == nullptr) {
      printf("FAILED (%s CTE leaf: %s)\n", sc.name,
             qb->getNdbError().message);
      qb->destroy();
      return -1;
    }
    qb->endCteSubtree();
    if (qb->defineCte(0, srcTab, cteAgg) != 0) {
      printf("FAILED (%s defineCte)\n", sc.name);
      qb->destroy();
      return -1;
    }

    /* Main: scan cmp_len_src; lookupCte by grp with the filter. */
    const NdbQueryTableScanOperationDef *mainScanOp = qb->scanTable(srcTab);
    if (mainScanOp == nullptr) {
      printf("FAILED (%s main scan: %s)\n", sc.name,
             qb->getNdbError().message);
      qb->destroy();
      return -1;
    }
    const NdbQueryOperand *cteKey[] = {
        qb->linkedValue(mainScanOp, "grp"), nullptr
    };
    NdbQueryOptions cteLookupOpts;
    cteLookupOpts.setMatchType(NdbQueryOptions::MatchNonNull);
    cteLookupOpts.setInterpretedCode(filterCode);
    cteLookupOpts.setAggregation(mainAgg);
    if (qb->lookupCte(0, 3, virtTab, cteKey, &cteLookupOpts) == nullptr) {
      printf("FAILED (%s lookupCte: %s)\n", sc.name,
             qb->getNdbError().message);
      qb->destroy();
      return -1;
    }

    const NdbQueryDef *queryDef = qb->prepare(ndb);
    if (queryDef == nullptr) {
      printf("FAILED (%s prepare: %s)\n", sc.name,
             qb->getNdbError().message);
      qb->destroy();
      return -1;
    }
    qb->destroy();

    NdbTransaction *trans = ndb->startTransaction();
    if (trans == nullptr) {
      printf("FAILED (%s startTransaction)\n", sc.name);
      queryDef->destroy();
      return -1;
    }
    NdbQuery *query = trans->createQuery(queryDef);
    if (query == nullptr) {
      printf("FAILED (%s createQuery: %s)\n", sc.name,
             trans->getNdbError().message);
      trans->close();
      queryDef->destroy();
      return -1;
    }

    if (trans->execute(NdbTransaction::NoCommit) != 0) {
      const NdbError &tErr = trans->getNdbError();
      const NdbError &qErr = query->getNdbError();
      printf("FAILED (%s execute: trans %d:%s, query %d:%s)\n", sc.name,
             tErr.code, tErr.message, qErr.code, qErr.message);
      trans->close();
      queryDef->destroy();
      return -1;
    }

    NdbQuery::NextResultOutcome outcome;
    while ((outcome = query->nextResult(true)) ==
           NdbQuery::NextResult_gotRow) {
      /* nothing — main aggregator carries the count */
    }
    if (outcome == NdbQuery::NextResult_error) {
      printf("FAILED (%s nextResult drain: %d: %s)\n", sc.name,
             query->getNdbError().code, query->getNdbError().message);
      query->close();
      trans->close();
      queryDef->destroy();
      return -1;
    }

    NdbAggregator *resultAgg = query->getAggregator();
    if (resultAgg == nullptr) {
      printf("FAILED (%s getAggregator)\n", sc.name);
      query->close();
      trans->close();
      queryDef->destroy();
      return -1;
    }
    Int64 count = -1;
    NdbAggregator::ResultRecord rec = resultAgg->FetchResultRecord();
    if (!rec.end()) {
      NdbAggregator::Result countRes = rec.FetchAggregationResult();
      count = countRes.data_int64();
    }

    query->close();
    trans->close();
    queryDef->destroy();

    if (count != sc.expected) {
      printf("FAILED (%s: expected COUNT=%lld, got %lld)\n", sc.name,
             (long long)sc.expected, (long long)count);
      return -1;
    }
  }

  std::map<int, int> nodesAfter;
  if (!readStartedNodeConnections(restarter, nodesAfter, "Test 34")) {
    printf("FAILED (a data node is not started)\n");
    return -1;
  }
  if (nodesAfter != nodesBefore) {
    printf("FAILED (a data node stopped or restarted)\n");
    return -1;
  }

  printf("OK (mn=mx COUNT=3, mn<mx COUNT=2, data nodes up)\n");
  return 0;
}

/* ------------------------------------------------------------------ */
/* Test 35: CTE_LOOKUP filter — inline-type compare at other lengths   */
/*          than the staged CHAR(8) group key                          */
/*                                                                     */
/* The query of Test 22 (tag = 'beta' on the CHAR(8) group key), with  */
/* the inline type word and constant changed:                          */
/*   (a) CHAR, column size 12, the 4-byte constant 'beta'.  DBTUP's    */
/*       handleBranchMemOpArgInlineType passed 12 and 4 to cmpChar,    */
/*       which asserts one length (a debug data node stopped), and     */
/*       read 4 bytes past the staged key.  It now compares no more    */
/*       than was staged, CHAR values padded: COUNT = 2.               */
/*   (b) VARCHAR, column size 8, the constant [4]'beta'.  The staged   */
/*       key is CHAR data, so its first byte, read as a VARCHAR length */
/*       ('a' = 97), runs past the 8 bytes: cmpVarchar's require       */
/*       stopped any data node.  NdbSqlUtil::check_compare_values now  */
/*       refuses the compare, DBTUP fails the filter with error 40 and */
/*       DBLQH the CTE_LOOKUP with ZCTE_LOOKUP_FILTER_ERROR (1268).    */
/*   (c) every data node is still started, and none restarted.         */
/* ------------------------------------------------------------------ */

static int
testCteLookupFilterInlineTypeLengths(Ndb *ndb, MYSQL * /*conn*/)
{
  const int filterError = 1268;  /* ZCTE_LOOKUP_FILTER_ERROR */
  printf("Test 35: CTE_LOOKUP filter (inline-type, other lengths than "
         "the staged key) ... ");
  fflush(stdout);

  /* getNumDbNodes() also connects restarter to the management server. */
  NdbRestarter restarter(g_connectString);
  if (restarter.getNumDbNodes() < 0) {
    printf("FAILED (no data node count from the management server)\n");
    return -1;
  }
  std::map<int, int> nodesBefore;
  if (!readStartedNodeConnections(restarter, nodesBefore, "Test 35")) {
    printf("FAILED (data nodes not started before the test)\n");
    return -1;
  }

  const NdbDictionary::Table *srcTab = nullptr;
  CHARSET_INFO *tagCharset = nullptr;
  if (!getFilterSrcTag(ndb, &srcTab, &tagCharset)) return -1;
  const Uint32 csNumber = (Uint32)tagCharset->number;

  /* (a) CHAR, column size 12, constant 'beta' of 4 bytes.  Every seed
   * of filter_src has two 'beta' rows. */
  const InlineCompare charLonger = {
      static_cast<Uint32>(NdbDictionary::Column::Char), 12, csNumber,
      "beta", 4};
  Int64 count = -1;
  int error = 0;
  int rc = runInlineFilter(ndb, srcTab, tagCharset, charLonger,
                           "CHAR size 12", &count, &error);
  if (rc < 0) return -1;
  if (rc != 0 || count != 2) {
    printf("FAILED (CHAR size 12: error %d, COUNT=%lld, expected "
           "COUNT=2)\n", rc != 0 ? error : 0, (long long)count);
    return -1;
  }
  V("\n  CHAR size 12: COUNT=%lld as expected", (long long)count);

  /* (b) VARCHAR, column size 8, constant [4]'beta' */
  const char varcharBeta[] = {4, 'b', 'e', 't', 'a'};
  const InlineCompare varcharOnChar = {
      static_cast<Uint32>(NdbDictionary::Column::Varchar), 8, csNumber,
      varcharBeta, sizeof(varcharBeta)};
  rc = runInlineFilter(ndb, srcTab, tagCharset, varcharOnChar,
                       "VARCHAR on CHAR", &count, &error);
  if (rc < 0) return -1;
  if (rc == 0) {
    printf("FAILED (VARCHAR: the query completed, COUNT=%lld; expected "
           "error %d)\n", (long long)count, filterError);
    return -1;
  }
  if (error != filterError) {
    printf("FAILED (VARCHAR: expected error %d, got %d)\n", filterError,
           error);
    return -1;
  }
  V("\n  VARCHAR on CHAR: error %d as expected", error);

  /* (c) no data node stopped */
  std::map<int, int> nodesAfter;
  if (!readStartedNodeConnections(restarter, nodesAfter, "Test 35")) {
    printf("FAILED (a data node is not started)\n");
    return -1;
  }
  if (nodesAfter != nodesBefore) {
    printf("FAILED (a data node stopped or restarted)\n");
    return -1;
  }

  printf("OK (CHAR size 12: COUNT=2; VARCHAR: error %d; data nodes up)\n",
         filterError);
  return 0;
}

/* ------------------------------------------------------------------ */
/* Tests 36-39: CTE keys and GROUP BY values that the compare function */
/*              of their type cannot take (RONDB-1124, e226cead16a)    */
/*                                                                     */
/* DBLQH and DBSPJ type the key of a CTE_LOOKUP as the CTE's GROUP BY  */
/* columns.  The NDB API binds a key operand to the key column of the  */
/* virtual table, which must have the type of the parent column, but   */
/* nothing compares that type with the CTE's GROUP BY type.  So a      */
/* BINARY(n) parent column reaches the kernel as the value of a        */
/* VARCHAR or LONGVARCHAR GROUP BY column whose length prefix is the   */
/* client's bytes.  ck_probe holds one row (pk 1):                     */
/*   good5 BINARY(5) X'0461626364'    as VARCHAR: [4]'abcd'            */
/*   bad5  BINARY(5) X'FF61626364'    length byte 255 in 5 bytes       */
/*   good6 BINARY(6) X'040061626364'  as LONGVARCHAR: [4]'abcd'        */
/*   bad1  BINARY(1) X'41'            1 byte, no room for the 2-byte   */
/*                                    length                           */
/* ck_src (pk, v VARCHAR(10) latin1, lv VARCHAR(300) latin1, which NDB */
/* stores as a LONGVARCHAR): (1,'abcd','abcd'), (2,'abcd','abcd'),     */
/* (3,'wxyz','wxyz'); ck_srow: (1,'abcd','abcd'), the body of a        */
/* single-row CTE.                                                     */
/*                                                                     */
/* Query shape (runCkQuery):                                           */
/*   WITH c AS (SELECT <col>, COUNT(*) FROM <cte table> GROUP BY <col> */
/*              [ORDER BY <col> DESC] [LIMIT n])                       */
/*   SELECT COUNT(*) FROM <main table> m JOIN c ON c.<col> = m.<key>   */
/* CTE body: scan + readTuple self-join on pk carrying the CTE         */
/* aggregator (a single-row CTE: one scan with a GROUP BY-only         */
/* projection program); main: scan + inner CTE_LOOKUP aggregate leaf   */
/* with COUNT(*).  The virtual table is built in memory, as in         */
/* runE23CteLookup: [k, the type of m.<key>; n BIGINT UNSIGNED].       */
/* ------------------------------------------------------------------ */

/* ZCTE_LOOKUP_ATTRINFO_MALFORMED: DBLQH refuses a CTE_LOOKUP key */
static const int CK_LOOKUP_MALFORMED = 1265;
/* ZAGG_OTHER_ERROR: DBTUP refuses a row whose GROUP BY key cannot be
 * a group */
static const int CK_AGG_OTHER_ERROR = 1869;
/* The LIMIT of CK_CTE_LIMIT_ALL: above the two groups of ck_src */
static const Uint32 CK_LIMIT_ALL = 10;
/* A single-row probe binds projected column 0 */
static const Uint32 CK_SINGLE_ROW_KEY_POSITIONS[] = {0};
/* The ck_nan row that Test 39 writes through the NDB API */
static const Int32 CK_NAN_PK = 7;

/* The CTE of a query of Tests 36-39 */
enum CkCteShape {
  /* GROUP BY; a group lives on the data node its key hashes to, and
   * DBSPJ hashes the key of a probe the same way when there is more
   * than one data node */
  CK_CTE_GROUPED,
  /* GROUP BY with a LIMIT above the number of groups: CTE_LIMIT puts
   * every group on the DBTC node, and DBSPJ sends every probe there
   * without hashing its key */
  CK_CTE_LIMIT_ALL,
  /* GROUP BY, ORDER BY the GROUP BY column DESC, LIMIT 1 */
  CK_CTE_ORDER_DESC_LIMIT_1,
  /* single-row CTE (CTE_SINGLE_ROW), probed through
   * setCteKeyColumns */
  CK_CTE_SINGLE_ROW
};

struct CkQuery {
  const char *label;
  CkCteShape shape;
  const char *cteTabName;   /* the CTE body reads it */
  const char *cteCol;       /* the CTE's GROUP BY (projected) column */
  const char *mainTabName;  /* the main query scans it */
  const char *keyCol;       /* the main row's column that is the key */
};

/* Run the query of q.  Returns 0 with *countOut set when it succeeded,
 * 1 with *errorOut set when it failed, -1 when it could not be built
 * (the reason is printed). */
static int
runCkQuery(Ndb *ndb, const CkQuery &q, Int64 *countOut, int *errorOut)
{
  *countOut = -1;
  *errorOut = 0;
  const bool singleRow = (q.shape == CK_CTE_SINGLE_ROW);

  NdbDictionary::Dictionary *dict = ndb->getDictionary();
  const NdbDictionary::Table *cteTab = dict->getTable(q.cteTabName);
  const NdbDictionary::Table *mainTab = dict->getTable(q.mainTabName);
  if (cteTab == nullptr || mainTab == nullptr) {
    printf("FAILED (%s table lookup: %s)\n", q.label,
           dict->getNdbError().message);
    return -1;
  }
  const NdbDictionary::Column *keySrc = mainTab->getColumn(q.keyCol);
  if (keySrc == nullptr) {
    printf("FAILED (%s column lookup: %s)\n", q.label, q.keyCol);
    return -1;
  }

  /* lookupCte binds the key operand to the virtual primary key, which
   * must have the type, length and charset of the parent column. */
  NdbDictionary::Table virtTabSyn("__cte_ck_virt");
  {
    NdbDictionary::Column kCol;
    kCol.setName("k");
    kCol.setType(keySrc->getType());
    kCol.setLength(keySrc->getLength());
    kCol.setPrecision(keySrc->getPrecision());
    kCol.setScale(keySrc->getScale());
    kCol.setCharset(keySrc->getCharset());
    kCol.setPrimaryKey(true);
    kCol.setNullable(false);
    virtTabSyn.addColumn(kCol);

    NdbDictionary::Column nCol;
    nCol.setName("n");
    nCol.setType(NdbDictionary::Column::Bigunsigned);
    nCol.setLength(1);
    nCol.setPrimaryKey(false);
    nCol.setNullable(true);
    virtTabSyn.addColumn(nCol);
  }
  {
    NdbError vtErr;
    if (virtTabSyn.aggregate(vtErr) != 0) {
      printf("FAILED (%s virtTab aggregate: %d %s)\n", q.label,
             vtErr.code, vtErr.message);
      return -1;
    }
  }
  const NdbDictionary::Table *virtTab = &virtTabSyn;

  NdbAggregator cteAgg(cteTab);
  bool built = false;
  if (singleRow) {
    cteAgg.SetSingleRowMode();
    built = cteAgg.GroupBy(q.cteCol) && cteAgg.Finalize();
  } else {
    built = cteAgg.GroupBy(q.cteCol) &&
            cteAgg.LoadUint64(1, 0) &&
            cteAgg.Count(0, 0);
    if (built && q.shape == CK_CTE_LIMIT_ALL) {
      built = cteAgg.Limit(CK_LIMIT_ALL);
    } else if (built && q.shape == CK_CTE_ORDER_DESC_LIMIT_1) {
      built = cteAgg.OrderBy(0, /*is_agg_result=*/false,
                             /*descending=*/true) &&
              cteAgg.Limit(1);
    }
    built = built && cteAgg.Finalize();
  }
  if (!built) {
    printf("FAILED (%s cteAgg: %s)\n", q.label, cteAgg.GetError().err_msg_);
    return -1;
  }

  NdbAggregator mainAgg(mainTab);
  if (!mainAgg.LoadUint64(1, 0) ||
      !mainAgg.Count(0, 0) ||
      !mainAgg.Finalize()) {
    printf("FAILED (%s mainAgg: %s)\n", q.label,
           mainAgg.GetError().err_msg_);
    return -1;
  }

  NdbQueryBuilder *qb = NdbQueryBuilder::create();
  if (qb == nullptr) { printf("FAILED (%s create)\n", q.label); return -1; }

  qb->beginCteSubtree(0);
  if (singleRow) {
    NdbQueryOptions bodyOpts;
    bodyOpts.setAggregation(cteAgg);
    if (qb->scanTable(cteTab, &bodyOpts) == nullptr) {
      printf("FAILED (%s CTE scan: %s)\n", q.label,
             qb->getNdbError().message);
      qb->destroy();
      return -1;
    }
  } else {
    const NdbQueryTableScanOperationDef *cteScanOp = qb->scanTable(cteTab);
    if (cteScanOp == nullptr) {
      printf("FAILED (%s CTE scan: %s)\n", q.label,
             qb->getNdbError().message);
      qb->destroy();
      return -1;
    }
    const NdbQueryOperand *cteJoinKey[] = {
        qb->linkedValue(cteScanOp, "pk"), nullptr
    };
    NdbQueryOptions cteLeafOpts;
    cteLeafOpts.setMatchType(NdbQueryOptions::MatchNonNull);
    cteLeafOpts.setAggregation(cteAgg);
    if (qb->readTuple(cteTab, cteJoinKey, &cteLeafOpts) == nullptr) {
      printf("FAILED (%s CTE leaf: %s)\n", q.label,
             qb->getNdbError().message);
      qb->destroy();
      return -1;
    }
  }
  qb->endCteSubtree();
  Uint32 cteFlags = 0;
  if (singleRow) {
    cteFlags = QN_CteSubtreeNode::CTE_SINGLE_ROW;
  } else if (q.shape != CK_CTE_GROUPED) {
    cteFlags = QN_CteSubtreeNode::CTE_LIMIT;
  }
  if (qb->defineCte(0, cteTab, cteAgg, /*depMask=*/0, cteFlags) != 0) {
    printf("FAILED (%s defineCte: %s)\n", q.label, qb->getNdbError().message);
    qb->destroy();
    return -1;
  }

  const NdbQueryTableScanOperationDef *mainScanOp = qb->scanTable(mainTab);
  if (mainScanOp == nullptr) {
    printf("FAILED (%s main scan: %s)\n", q.label, qb->getNdbError().message);
    qb->destroy();
    return -1;
  }
  const NdbQueryOperand *cteKey[] = {
      qb->linkedValue(mainScanOp, q.keyCol), nullptr
  };
  NdbQueryOptions cteLookupOpts;
  cteLookupOpts.setMatchType(NdbQueryOptions::MatchNonNull);
  cteLookupOpts.setAggregation(mainAgg);
  if (singleRow &&
      cteLookupOpts.setCteKeyColumns(
          CK_SINGLE_ROW_KEY_POSITIONS,
          NDB_ARRAY_SIZE(CK_SINGLE_ROW_KEY_POSITIONS)) != 0) {
    printf("FAILED (%s setCteKeyColumns)\n", q.label);
    qb->destroy();
    return -1;
  }
  /* The CTE's columns: the GROUP BY column and COUNT(*), or the one
   * projected column of the single-row CTE. */
  const Uint32 numResultCols = singleRow ? 1 : 2;
  if (qb->lookupCte(0, numResultCols, virtTab, cteKey, &cteLookupOpts) ==
      nullptr) {
    printf("FAILED (%s lookupCte: %s)\n", q.label, qb->getNdbError().message);
    qb->destroy();
    return -1;
  }

  const NdbQueryDef *queryDef = qb->prepare(ndb);
  if (queryDef == nullptr) {
    printf("FAILED (%s prepare: %s)\n", q.label, qb->getNdbError().message);
    qb->destroy();
    return -1;
  }
  qb->destroy();

  NdbTransaction *trans = ndb->startTransaction();
  if (trans == nullptr) {
    printf("FAILED (%s startTransaction: %s)\n", q.label,
           ndb->getNdbError().message);
    queryDef->destroy();
    return -1;
  }
  NdbQuery *query = trans->createQuery(queryDef);
  if (query == nullptr) {
    printf("FAILED (%s createQuery: %s)\n", q.label,
           trans->getNdbError().message);
    trans->close();
    queryDef->destroy();
    return -1;
  }

  bool sawError = false;
  int errorCode = 0;
  if (trans->execute(NdbTransaction::NoCommit) != 0) {
    sawError = true;
    errorCode = trans->getNdbError().code;
    V("\n  %s execute error: %d: %s", q.label, errorCode,
      trans->getNdbError().message);
  } else {
    NdbQuery::NextResultOutcome outcome;
    while ((outcome = query->nextResult(true)) ==
           NdbQuery::NextResult_gotRow) {
      /* nothing: the main aggregator carries the count */
    }
    if (outcome == NdbQuery::NextResult_error) {
      sawError = true;
      errorCode = query->getNdbError().code;
      V("\n  %s drain error: %d: %s", q.label, errorCode,
        query->getNdbError().message);
    }
  }

  Int64 count = -1;
  if (!sawError) {
    NdbAggregator *resultAgg = query->getAggregator();
    if (resultAgg != nullptr) {
      NdbAggregator::ResultRecord rec = resultAgg->FetchResultRecord();
      if (!rec.end()) {
        NdbAggregator::Result countRes = rec.FetchAggregationResult();
        count = countRes.data_int64();
      }
    }
  }

  query->close();
  trans->close();
  queryDef->destroy();

  if (sawError) {
    *errorOut = errorCode;
    return 1;
  }
  *countOut = count;
  return 0;
}

/* The probes of Tests 36-38: for a VARCHAR and a LONGVARCHAR GROUP BY
 * column, a control, whose key is the group 'abcd' (the one ck_probe
 * row finds it: COUNT = 1), and a key whose length prefix runs past
 * its value. */
struct CkProbe {
  const char *label;
  const char *cteCol;   /* GROUP BY (projected) column of the CTE */
  const char *keyCol;   /* ck_probe column that is the key */
  bool malformed;
};
static const CkProbe CK_PROBES[] = {
    {"VARCHAR [4]'abcd'", "v", "good5", false},
    {"VARCHAR length byte 255 in 5 bytes", "v", "bad5", true},
    {"LONGVARCHAR [4]'abcd'", "lv", "good6", false},
    {"LONGVARCHAR of 1 byte", "lv", "bad1", true},
};

static int
ckSeedProbeTables(MYSQL *conn)
{
  if (sqlExec(conn, "DELETE FROM ck_src") != 0 ||
      sqlExec(conn,
              "INSERT INTO ck_src VALUES "
              "(1,'abcd','abcd'),(2,'abcd','abcd'),(3,'wxyz','wxyz')") != 0 ||
      sqlExec(conn, "DELETE FROM ck_srow") != 0 ||
      sqlExec(conn, "INSERT INTO ck_srow VALUES (1,'abcd','abcd')") != 0 ||
      sqlExec(conn, "DELETE FROM ck_probe") != 0 ||
      sqlExec(conn,
              "INSERT INTO ck_probe VALUES "
              "(1,X'0461626364',X'FF61626364',X'040061626364',X'41')") != 0) {
    return -1;
  }
  return 0;
}

static CkQuery
ckProbeQuery(CkCteShape shape, const CkProbe &p)
{
  const CkQuery q = {
      p.label, shape,
      shape == CK_CTE_SINGLE_ROW ? CK_SROW_TABLE : CK_SRC_TABLE,
      p.cteCol, CK_PROBE_TABLE, p.keyCol};
  return q;
}

/* Run CK_PROBES against a CTE of the given shape.  Each control must
 * give COUNT = 1, each malformed key must fail the query with
 * expectedOneNode on one data node and with expectedMultiNode on more
 * (*expectedOut is set to the one that applies).  Afterwards every data
 * node is still started with its connection count, DBTC and DBSPJ hold
 * nothing of the queries, and the first control gives COUNT = 1 again.
 * Returns 0, or -1 after printing FAILED. */
static int
runCkProbeSet(Ndb *ndb, MYSQL *conn, const char *testName,
              CkCteShape shape, int expectedOneNode, int expectedMultiNode,
              int *expectedOut)
{
  /* getNumDbNodes() also connects restarter to the management server. */
  NdbRestarter restarter(g_connectString);
  const int dataNodes = restarter.getNumDbNodes();
  if (dataNodes < 0) {
    printf("FAILED (no data node count from the management server)\n");
    return -1;
  }
  const int expected = dataNodes > 1 ? expectedMultiNode : expectedOneNode;
  *expectedOut = expected;

  if (ckSeedProbeTables(conn) != 0) {
    printf("FAILED (seed ck_src, ck_srow, ck_probe)\n");
    return -1;
  }
  NdbDictionary::Dictionary *dict = ndb->getDictionary();
  dict->invalidateTable(CK_SRC_TABLE);
  dict->invalidateTable(CK_SROW_TABLE);
  dict->invalidateTable(CK_PROBE_TABLE);

  std::map<int, int> nodesBefore;
  if (!readStartedNodeConnections(restarter, nodesBefore, testName)) {
    printf("FAILED (data nodes not started before the test)\n");
    return -1;
  }

  for (const CkProbe &p : CK_PROBES) {
    Int64 count = -1;
    int error = 0;
    const int rc = runCkQuery(ndb, ckProbeQuery(shape, p), &count, &error);
    if (rc < 0) return -1;
    if (!p.malformed) {
      if (rc != 0 || count != 1) {
        printf("FAILED (%s: error %d, COUNT=%lld, expected COUNT=1)\n",
               p.label, error, (long long)count);
        return -1;
      }
      V("\n  %s: COUNT=%lld as expected", p.label, (long long)count);
      continue;
    }
    if (rc == 0) {
      printf("FAILED (%s: the query completed, COUNT=%lld; expected "
             "error %d)\n", p.label, (long long)count, expected);
      return -1;
    }
    if (error != expected) {
      printf("FAILED (%s: expected error %d, got %d)\n", p.label, expected,
             error);
      return -1;
    }
    V("\n  %s: error %d as expected", p.label, error);
  }

  /* No data node stopped, nothing leaked, the first control still
   * runs. */
  if (e23CheckDataNodes(restarter, nodesBefore, testName) != 0) return -1;
  Int64 count = -1;
  int error = 0;
  const int rc =
      runCkQuery(ndb, ckProbeQuery(shape, CK_PROBES[0]), &count, &error);
  if (rc < 0) return -1;
  if (rc != 0 || count != 1) {
    printf("FAILED (%s again: error %d, COUNT=%lld, expected COUNT=1)\n",
           CK_PROBES[0].label, error, (long long)count);
    return -1;
  }
  return 0;
}

/* ------------------------------------------------------------------ */
/* Test 36: CTE_LOOKUP key whose length prefix runs past it, grouped   */
/*          CTE                                                        */
/*                                                                     */
/* CTE: SELECT <v | lv>, COUNT(*) FROM ck_src GROUP BY <v | lv>; the   */
/* main scan of ck_probe looks it up by good5 / bad5 / good6 / bad1.   */
/*   (a) the controls give COUNT = 1;                                  */
/*   (b) the keys bad5 and bad1 fail the query.  On one data node      */
/*       DBSPJ sends the probe to the local DBLQH as it is, and         */
/*       JoinGBHashTable::checkKey refuses it: CTE_LOOKUP_REF 1265.     */
/*       On more, DBSPJ hashes the key to choose the owner node, and    */
/*       cte_lookup_hash_key refuses it: the query fails with 20002.    */
/*   (c) every data node is still started, and none restarted; no      */
/*       DBTC / DBSPJ leak; control (a) again.                         */
/* Before e226cead16a get_var_length's result was ignored: DBLQH's     */
/* hashKeyFull, and DBSPJ's hash, had strnxfrm_hash read the length    */
/* the prefix gave (255 bytes, or for the 1-byte LONGVARCHAR a length  */
/* never set) from past the key's copy, and findInBucket compared the  */
/* key with a group of the bucket it reached in cmpVarchar /           */
/* cmpLongvarchar, whose require stops the node.  The probe missed (an */
/* inner join, so COUNT = 0) or stopped the data node; it never failed */
/* the query.                                                          */
/* ------------------------------------------------------------------ */

static int
testCteLookupKeyPrefixPastValue(Ndb *ndb, MYSQL *conn)
{
  printf("Test 36: CTE_LOOKUP key whose length prefix runs past it "
         "(grouped CTE) ... ");
  fflush(stdout);
  int expected = 0;
  if (runCkProbeSet(ndb, conn, "Test 36", CK_CTE_GROUPED,
                    CK_LOOKUP_MALFORMED, DbspjErr::InvalidRequest,
                    &expected) != 0)
    return -1;
  printf("OK (controls COUNT=1, malformed keys error %d, data nodes up)\n",
         expected);
  return 0;
}

/* ------------------------------------------------------------------ */
/* Test 37: the same keys against a CTE whose groups all live on the   */
/*          DBTC node                                                  */
/*                                                                     */
/* The CTE of Test 36 with LIMIT 10 (more than its two groups, so it   */
/* drops none) and CTE_LIMIT: DBSPJ sends every probe to the DBTC node */
/* without hashing its key, so DBLQH's checkKey refuses the malformed  */
/* keys with 1265 on any number of data nodes.  The controls give      */
/* COUNT = 1; the data nodes keep running.  Before e226cead16a the     */
/* probe missed or stopped the data node, as in Test 36.               */
/* ------------------------------------------------------------------ */

static int
testCteLookupKeyPrefixPastValueOneOwner(Ndb *ndb, MYSQL *conn)
{
  printf("Test 37: CTE_LOOKUP key whose length prefix runs past it "
         "(LIMIT CTE, one owner) ... ");
  fflush(stdout);
  int expected = 0;
  if (runCkProbeSet(ndb, conn, "Test 37", CK_CTE_LIMIT_ALL,
                    CK_LOOKUP_MALFORMED, CK_LOOKUP_MALFORMED,
                    &expected) != 0)
    return -1;
  printf("OK (controls COUNT=1, malformed keys error %d, data nodes up)\n",
         expected);
  return 0;
}

/* ------------------------------------------------------------------ */
/* Test 38: single-row CTE probe whose value's length prefix runs past */
/*          it                                                         */
/*                                                                     */
/* CTE: the one row of ck_srow, projecting v (VARCHAR) or lv           */
/* (LONGVARCHAR), defined CTE_SINGLE_ROW; the main scan of ck_probe    */
/* binds projected column 0 to good5 / bad5 / good6 / bad1.  DBSPJ     */
/* sends the probe to the DBTC node, where DBLQH's singleRowCteProbe   */
/* compares the value with the stored row:                             */
/*   (a) the controls match it: COUNT = 1;                             */
/*   (b) NdbSqlUtil::check_compare_values refuses bad5 and bad1: the   */
/*       query fails with 1265 on any number of data nodes;            */
/*   (c) every data node is still started, and none restarted; no      */
/*       DBTC / DBSPJ leak; control (a) again.                         */
/* Before e226cead16a the value went to cmpVarchar / cmpLongvarchar as */
/* it was, whose require stopped the data node on the first probe.     */
/* ------------------------------------------------------------------ */

static int
testCteSingleRowProbePrefixPastValue(Ndb *ndb, MYSQL *conn)
{
  printf("Test 38: single-row CTE probe whose length prefix runs past "
         "it ... ");
  fflush(stdout);
  int expected = 0;
  if (runCkProbeSet(ndb, conn, "Test 38", CK_CTE_SINGLE_ROW,
                    CK_LOOKUP_MALFORMED, CK_LOOKUP_MALFORMED,
                    &expected) != 0)
    return -1;
  printf("OK (controls COUNT=1, malformed values error %d, data nodes "
         "up)\n", expected);
  return 0;
}

/* ------------------------------------------------------------------ */
/* Test 39: CTE ORDER BY / LIMIT over a NaN GROUP BY value             */
/*                                                                     */
/* CTE: SELECT <d | f>, COUNT(*) FROM ck_nan GROUP BY <d | f>          */
/*      ORDER BY <d | f> DESC LIMIT 1                                  */
/* ck_nan (pk, d DOUBLE, f FLOAT): (1,1,1), (2,2,2), (3,2,2), (4,3,3), */
/* (5,3,3), (6,3,3); the main scan of ck_nan looks the CTE up by d     */
/* (f), so only the rows of the kept group 3 find it.                  */
/*   (a) controls, DOUBLE and FLOAT: COUNT = 3;                        */
/*   (b) the row (7, NaN, NaN), written through the NDB API (mysqld    */
/*       cannot store a NaN): JoinAggInterpreter::checkGroupKey        */
/*       refuses its GROUP BY value, as a value of the ORDER BY that   */
/*       cmpDouble / cmpFloat cannot take, and the query fails with    */
/*       1869, for DOUBLE and for FLOAT;                               */
/*   (c) every data node is still started, and none restarted; no      */
/*       DBTC / DBSPJ leak; with the row deleted, (a) again for        */
/*       DOUBLE.                                                       */
/* Before e226cead16a the NaN became a group, and the top-N select of  */
/* the owner node (compareGroupsByOrderSpec, LIMIT 1 below the four    */
/* groups) compared it with another group in cmpDouble / cmpFloat,     */
/* whose require stopped that data node.                               */
/* ------------------------------------------------------------------ */

/* Insert (insert == true) or delete the row CK_NAN_PK of ck_nan.  The
 * inserted row has a NaN in d and in f.  Returns 0, or -1 after
 * printing FAILED. */
static int
ckWriteNanRow(Ndb *ndb, bool insert)
{
  const char *what = insert ? "insert" : "delete";
  const NdbDictionary::Table *tab =
      ndb->getDictionary()->getTable(CK_NAN_TABLE);
  if (tab == nullptr) {
    printf("FAILED (%s the NaN row: table lookup: %s)\n", what,
           ndb->getDictionary()->getNdbError().message);
    return -1;
  }
  NdbTransaction *trans = ndb->startTransaction();
  if (trans == nullptr) {
    printf("FAILED (%s the NaN row: startTransaction: %s)\n", what,
           ndb->getNdbError().message);
    return -1;
  }
  NdbOperation *op = trans->getNdbOperation(tab);
  bool ok = op != nullptr &&
            (insert ? op->insertTuple() : op->deleteTuple()) == 0 &&
            op->equal("pk", CK_NAN_PK) == 0;
  if (ok && insert) {
    ok = op->setValue("d", std::numeric_limits<double>::quiet_NaN()) == 0 &&
         op->setValue("f", std::numeric_limits<float>::quiet_NaN()) == 0;
  }
  ok = ok && trans->execute(NdbTransaction::Commit) == 0;
  if (!ok) {
    printf("FAILED (%s the NaN row: %d: %s)\n", what,
           trans->getNdbError().code, trans->getNdbError().message);
  }
  trans->close();
  return ok ? 0 : -1;
}

static int
testCteOrderByNanGroupKey(Ndb *ndb, MYSQL *conn)
{
  const Int64 keptRows = 3;  /* the rows of group 3, the one kept */
  printf("Test 39: CTE ORDER BY / LIMIT over a NaN GROUP BY value ... ");
  fflush(stdout);

  /* getNumDbNodes() also connects restarter to the management server. */
  NdbRestarter restarter(g_connectString);
  if (restarter.getNumDbNodes() < 0) {
    printf("FAILED (no data node count from the management server)\n");
    return -1;
  }
  if (sqlExec(conn, "DELETE FROM ck_nan") != 0 ||
      sqlExec(conn,
              "INSERT INTO ck_nan VALUES "
              "(1,1,1),(2,2,2),(3,2,2),(4,3,3),(5,3,3),(6,3,3)") != 0) {
    printf("FAILED (seed ck_nan)\n");
    return -1;
  }
  ndb->getDictionary()->invalidateTable(CK_NAN_TABLE);
  std::map<int, int> nodesBefore;
  if (!readStartedNodeConnections(restarter, nodesBefore, "Test 39")) {
    printf("FAILED (data nodes not started before the test)\n");
    return -1;
  }

  const CkQuery queries[] = {
      {"DOUBLE", CK_CTE_ORDER_DESC_LIMIT_1, CK_NAN_TABLE, "d", CK_NAN_TABLE,
       "d"},
      {"FLOAT", CK_CTE_ORDER_DESC_LIMIT_1, CK_NAN_TABLE, "f", CK_NAN_TABLE,
       "f"},
  };
  Int64 count = -1;
  int error = 0;

  /* (a) controls */
  for (const CkQuery &q : queries) {
    const int rc = runCkQuery(ndb, q, &count, &error);
    if (rc < 0) return -1;
    if (rc != 0 || count != keptRows) {
      printf("FAILED (%s control: error %d, COUNT=%lld, expected "
             "COUNT=%lld)\n", q.label, error, (long long)count,
             (long long)keptRows);
      return -1;
    }
    V("\n  %s control: COUNT=%lld as expected", q.label, (long long)count);
  }

  /* (b) a NaN group key in the ORDER BY */
  if (ckWriteNanRow(ndb, true) != 0) return -1;
  for (const CkQuery &q : queries) {
    const int rc = runCkQuery(ndb, q, &count, &error);
    if (rc < 0) return -1;
    if (rc == 0) {
      printf("FAILED (%s NaN: the query completed, COUNT=%lld; expected "
             "error %d)\n", q.label, (long long)count, CK_AGG_OTHER_ERROR);
      return -1;
    }
    if (error != CK_AGG_OTHER_ERROR) {
      printf("FAILED (%s NaN: expected error %d, got %d)\n", q.label,
             CK_AGG_OTHER_ERROR, error);
      return -1;
    }
    V("\n  %s NaN: error %d as expected", q.label, error);
  }

  /* (c) no data node stopped, nothing leaked, the control still runs. */
  if (e23CheckDataNodes(restarter, nodesBefore, "Test 39") != 0) return -1;
  if (ckWriteNanRow(ndb, false) != 0) return -1;
  const int rc = runCkQuery(ndb, queries[0], &count, &error);
  if (rc < 0) return -1;
  if (rc != 0 || count != keptRows) {
    printf("FAILED (%s control again: error %d, COUNT=%lld, expected "
           "COUNT=%lld)\n", queries[0].label, error, (long long)count,
           (long long)keptRows);
    return -1;
  }

  printf("OK (controls COUNT=%lld, NaN error %d, data nodes up)\n",
         (long long)keptRows, CK_AGG_OTHER_ERROR);
  return 0;
}

/* ------------------------------------------------------------------ */
/* Test 40: CTE_SCAN filter that reads the result of a scalar CTE      */
/*          (RONDB-1124, NdbQueryOptions::setCteScanLinkedCte)         */
/*                                                                     */
/*   WITH cte0 AS (SELECT grp, SUM(val) AS total FROM cte_src          */
/*                 GROUP BY grp),                                      */
/*        cte1 AS (SELECT SUM(total) AS result FROM cte0)              */
/*   SELECT grp, total FROM cte0 WHERE total > result * fraction       */
/*                                                                     */
/* The shape of TPC-H Q11 with its subquery as a CTE.  cte1 has no     */
/* GROUP BY and is defined with CTE_EXPORT_SCALAR: its DBLQH owner on  */
/* the DBTC node sends the result in JOIN_AGG_COMPLETE_CONF, DBTC      */
/* sends it on to every DBSPJ worker with the READY signals, and       */
/* DBSPJ appends it to the AttrInfo of the scan of cte0.  The filter   */
/* then has result at linked position 0 and cte0's grp and total at 1  */
/* and 2.                                                              */
/*                                                                     */
/* cte_src: 40 groups, one row each, val = grp, so total = grp and     */
/* result = 820.                                                       */
/*   (a) fraction 0.025: the limit is 20.5, groups 21 to 40;           */
/*   (b) fraction 0.05:  the limit is 41, no group;                    */
/*   (c) fraction 0:     the limit is 0, all 40 groups;                */
/*   (d) as (a), with the filtered scan in the body of a third CTE     */
/*       that depends on cte0 and cte1 and is fed by the scan (the     */
/*       filter is then kept by DBLQH between the signals of the       */
/*       feed):                                                        */
/*         cte2 AS (SELECT grp, SUM(total) AS total FROM cte0          */
/*                  WHERE total > result * 0.025 GROUP BY grp)         */
/*         SELECT grp, total FROM cte2                                 */
/*   (e) cte1 reads no group (its own scan of cte0 rejects them all):  */
/*       result is NULL, travels as a NULL entry, and the filter's     */
/*       NULL guard rejects every group;                               */
/*   (f) cte1 defined without CTE_EXPORT_SCALAR: the API refuses the   */
/*       query with 4579;                                              */
/*   (g) cte_src empty: no group, no row, no error.                    */
/* After the cases every data node is still started and DBTC and DBSPJ */
/* hold nothing: the result travels in sections that each block must   */
/* release.                                                            */
/* ------------------------------------------------------------------ */

struct LinkedCteCase {
  const char *label;
  double fraction;
  bool viaCte2;      /* the filtered scan feeds a third CTE */
  bool nullResult;   /* cte1 aggregates no group */
  bool exportFlag;   /* cte1 defined with CTE_EXPORT_SCALAR */
};

static const int Err_LinkedCteNotScalar = 4579;

/* Run one case.  Returns 0 with the rows read (each checked: total =
 * grp, no group twice, groups marked in seen[1..numGroups]), 1 with
 * *errorOut set when the query failed, -1 when it could not be built or
 * a row was wrong (the reason is printed). */
static int
runLinkedCteScanFilter(Ndb *ndb, const LinkedCteCase &tc, int numGroups,
                       bool *seen, Uint32 *rowCount, int *errorOut)
{
  *rowCount = 0;
  *errorOut = 0;
  NdbDictionary::Dictionary *dict = ndb->getDictionary();
  const NdbDictionary::Table *srcTab = dict->getTable(CTE_SRC_TABLE);
  const NdbDictionary::Table *virtTab = dict->getTable(CTE_VIRTUAL_TABLE);
  const NdbDictionary::Table *scalarTab =
      dict->getTable(CTE_SCALAR_VIRTUAL_TABLE);
  if (srcTab == nullptr || virtTab == nullptr || scalarTab == nullptr) {
    printf("FAILED (%s: table lookup: %s)\n", tc.label,
           dict->getNdbError().message);
    return -1;
  }
  const NdbDictionary::Column *grpCol = virtTab->getColumn("grp");
  const NdbDictionary::Column *totalCol = virtTab->getColumn("total");

  /* cte0: grp, SUM(val). */
  NdbAggregator cte0Agg(srcTab);
  if (!cte0Agg.GroupBy("grp") || !cte0Agg.LoadColumn("val", 0) ||
      !cte0Agg.Sum(0, 0) || !cte0Agg.Finalize()) {
    printf("FAILED (%s: cte0Agg)\n", tc.label);
    return -1;
  }
  /* cte1: SUM(total) over cte0, no GROUP BY. */
  NdbAggregator cte1Agg(virtTab);
  if (!cte1Agg.LoadLinkedColumn(1, 0, totalCol) || !cte1Agg.Sum(0, 0) ||
      !cte1Agg.Finalize()) {
    printf("FAILED (%s: cte1Agg)\n", tc.label);
    return -1;
  }
  /* cte2 (case d): grp, SUM(total) over the groups of cte0 that pass. */
  NdbAggregator cte2Agg(virtTab);
  if (!cte2Agg.GroupByLinked(0, grpCol) ||
      !cte2Agg.LoadLinkedColumn(1, 0, totalCol) || !cte2Agg.Sum(0, 0) ||
      !cte2Agg.Finalize()) {
    printf("FAILED (%s: cte2Agg)\n", tc.label);
    return -1;
  }

  /* total > result * fraction.  cte1 has one aggregate, so result is at
   * linked position 0, and cte0's own columns follow: grp at 1, total
   * at 2.  A NULL result rejects the group (the load of a NULL entry
   * into a register is an error).  The register branches are not
   * inverted: branch_le rejects when total <= result * fraction. */
  const Uint32 REJECT = 0;
  const Uint32 posResult = 0;
  const Uint32 posTotal = 2;
  Uint32 codeBuf[64];
  NdbInterpretedCode filterCode(virtTab, codeBuf,
                                sizeof(codeBuf) / sizeof(codeBuf[0]));
  if (filterCode.branch_linked_isnull(posResult, REJECT) != 0 ||
      filterCode.read_linked_column_to_reg(
          1, posTotal, Uint32(NdbDictionary::Column::Bigint)) != 0 ||
      filterCode.read_linked_column_to_reg(
          2, posResult, Uint32(NdbDictionary::Column::Bigint)) != 0 ||
      filterCode.load_double_const(3, tc.fraction) != 0 ||
      filterCode.mul_reg(2, 2, 3) != 0 ||
      filterCode.branch_le(1, 2, REJECT) != 0 ||
      filterCode.interpret_exit_ok() != 0 ||
      filterCode.def_label(REJECT) != 0 ||
      filterCode.interpret_exit_nok() != 0 ||
      filterCode.finalise() != 0) {
    printf("FAILED (%s: build filter: %s)\n", tc.label,
           filterCode.getNdbError().message);
    return -1;
  }
  /* Case (e): cte1's own scan of cte0 rejects every group.  Two words:
   * DBLQH takes a filter of one word for the ExitOK stub of a scan
   * without a filter and does not run it (runCteFilter). */
  Uint32 rejectBuf[16];
  NdbInterpretedCode rejectAll(virtTab, rejectBuf,
                               sizeof(rejectBuf) / sizeof(rejectBuf[0]));
  if (rejectAll.load_const_u16(1, 0) != 0 ||
      rejectAll.interpret_exit_nok() != 0 || rejectAll.finalise() != 0) {
    printf("FAILED (%s: build reject-all filter)\n", tc.label);
    return -1;
  }

  NdbQueryBuilder *qb = NdbQueryBuilder::create();
  if (qb == nullptr) {
    printf("FAILED (%s: NdbQueryBuilder::create)\n", tc.label);
    return -1;
  }
  qb->beginCteSubtree(0);
  {
    const NdbQueryTableScanOperationDef *scan = qb->scanTable(srcTab);
    const NdbQueryOperand *key[] = { qb->linkedValue(scan, "pk"), nullptr };
    NdbQueryOptions opts;
    opts.setMatchType(NdbQueryOptions::MatchNonNull);
    opts.setAggregation(cte0Agg);
    qb->readTuple(srcTab, key, &opts);
  }
  qb->endCteSubtree();
  qb->defineCte(0, srcTab, cte0Agg);

  qb->beginCteSubtree(1);
  {
    NdbQueryOptions opts;
    opts.setAggregation(cte1Agg);
    if (tc.nullResult) {
      opts.setInterpretedCode(rejectAll);
    }
    qb->scanCte(0, 2, virtTab, &opts);
  }
  qb->endCteSubtree();
  qb->defineCte(1, virtTab, cte1Agg, /*depMask=*/(1ULL << 0),
                tc.exportFlag ? Uint32(QN_CteSubtreeNode::CTE_EXPORT_SCALAR)
                              : 0);

  NdbQueryOptions filterOpts;
  if (filterOpts.setInterpretedCode(filterCode) != 0 ||
      filterOpts.setCteScanLinkedCte(1) != 0) {
    printf("FAILED (%s: filter options)\n", tc.label);
    qb->destroy();
    return -1;
  }
  if (tc.viaCte2) {
    qb->beginCteSubtree(2);
    {
      filterOpts.setAggregation(cte2Agg);
      qb->scanCte(0, 2, virtTab, &filterOpts);
    }
    qb->endCteSubtree();
    qb->defineCte(2, virtTab, cte2Agg,
                  /*depMask=*/(1ULL << 0) | (1ULL << 1));
    if (qb->scanCte(2, 2, virtTab) == nullptr) {
      printf("FAILED (%s: main scanCte(2): %s)\n", tc.label,
             qb->getNdbError().message);
      qb->destroy();
      return -1;
    }
  } else if (qb->scanCte(0, 2, virtTab, &filterOpts) == nullptr) {
    printf("FAILED (%s: main scanCte(0): %s)\n", tc.label,
           qb->getNdbError().message);
    qb->destroy();
    return -1;
  }

  const NdbQueryDef *queryDef = qb->prepare(ndb);
  if (queryDef == nullptr) {
    printf("FAILED (%s: prepare: %s)\n", tc.label,
           qb->getNdbError().message);
    qb->destroy();
    return -1;
  }
  qb->destroy();

  NdbTransaction *trans = ndb->startTransaction();
  if (trans == nullptr) {
    printf("FAILED (%s: startTransaction)\n", tc.label);
    queryDef->destroy();
    return -1;
  }
  NdbQuery *query = trans->createQuery(queryDef);
  if (query == nullptr) {
    printf("FAILED (%s: createQuery: %s)\n", tc.label,
           trans->getNdbError().message);
    trans->close();
    queryDef->destroy();
    return -1;
  }
  const Uint32 mainOpNo = queryDef->getNoOfOperations() - 1;
  NdbQueryOperation *mainOp = query->getQueryOperation(mainOpNo);
  NdbRecAttr *raGrp = (mainOp != nullptr) ? mainOp->getValue("grp") : nullptr;
  NdbRecAttr *raTotal =
      (mainOp != nullptr) ? mainOp->getValue("total") : nullptr;
  if (raGrp == nullptr || raTotal == nullptr) {
    printf("FAILED (%s: getValue)\n", tc.label);
    trans->close();
    queryDef->destroy();
    return -1;
  }

  if (trans->execute(NdbTransaction::NoCommit) != 0) {
    /* The API's checks of the option report here. */
    int code = query->getNdbError().code;
    if (code == 0) code = trans->getNdbError().code;
    *errorOut = code;
    query->close();
    trans->close();
    queryDef->destroy();
    return 1;
  }

  for (int g = 0; g <= numGroups; g++) seen[g] = false;
  NdbQuery::NextResultOutcome outcome;
  while ((outcome = query->nextResult(true)) == NdbQuery::NextResult_gotRow) {
    (*rowCount)++;
    const Int32 g = raGrp->int32_value();
    const Int64 t = raTotal->int64_value();
    if (g < 1 || g > numGroups || seen[g] || t != Int64(g)) {
      printf("FAILED (%s: bad row grp=%d total=%lld at row %u)\n",
             tc.label, g, (long long)t, *rowCount);
      query->close();
      trans->close();
      queryDef->destroy();
      return -1;
    }
    seen[g] = true;
  }
  int rc = 0;
  if (outcome == NdbQuery::NextResult_error) {
    *errorOut = query->getNdbError().code;
    rc = 1;
  }
  query->close();
  trans->close();
  queryDef->destroy();
  return rc;
}

static int
testCteScanFilterLinkedCte(Ndb *ndb, MYSQL *conn)
{
  const int NUM_GROUPS = 40;
  printf("Test 40: CTE_SCAN filter that reads a scalar CTE ... ");
  fflush(stdout);

  /* getNumDbNodes() also connects restarter to the management server. */
  NdbRestarter restarter(g_connectString);
  if (restarter.getNumDbNodes() < 0) {
    printf("FAILED (no data node count from the management server)\n");
    return -1;
  }

  /* Earlier tests seed cte_src with other rows. */
  if (sqlExec(conn, "DELETE FROM cte_src") != 0) {
    printf("FAILED (delete)\n");
    return -1;
  }
  {
    char sql[2048];
    int pos = snprintf(sql, sizeof(sql), "INSERT INTO cte_src VALUES ");
    for (int g = 1; g <= NUM_GROUPS; g++) {
      pos += snprintf(sql + pos, sizeof(sql) - pos, "%s(%d,%d,%d)",
                      (g == 1) ? "" : ",", g, g, g);
    }
    if (sqlExec(conn, sql) != 0) {
      printf("FAILED (seed)\n");
      return -1;
    }
  }
  NdbDictionary::Dictionary *dict = ndb->getDictionary();
  dict->invalidateTable(CTE_SRC_TABLE);
  dict->invalidateTable(CTE_VIRTUAL_TABLE);
  dict->invalidateTable(CTE_SCALAR_VIRTUAL_TABLE);

  std::map<int, int> nodesBefore;
  if (!readStartedNodeConnections(restarter, nodesBefore, "Test 40")) {
    printf("FAILED (data nodes not started before the test)\n");
    return -1;
  }

  /* result = 820.  firstKept: the first group that passes, groups from
   * it to NUM_GROUPS pass; NUM_GROUPS + 1 when none does. */
  struct Expect {
    LinkedCteCase tc;
    int firstKept;
  };
  static const Expect cases[] = {
      {{"a: fraction 0.025", 0.025, false, false, true}, 21},
      {{"b: fraction 0.05", 0.05, false, false, true}, NUM_GROUPS + 1},
      {{"c: fraction 0", 0.0, false, false, true}, 1},
      {{"d: in a CTE body", 0.025, true, false, true}, 21},
      {{"e: NULL result", 0.0, false, true, true}, NUM_GROUPS + 1},
  };
  bool seen[NUM_GROUPS + 1];
  Uint32 rows = 0;
  int error = 0;
  for (size_t i = 0; i < sizeof(cases) / sizeof(cases[0]); i++) {
    const Expect &e = cases[i];
    const int rc =
        runLinkedCteScanFilter(ndb, e.tc, NUM_GROUPS, seen, &rows, &error);
    if (rc < 0) return -1;
    if (rc != 0) {
      printf("FAILED (%s: error %d)\n", e.tc.label, error);
      return -1;
    }
    const Uint32 expected = Uint32(NUM_GROUPS + 1 - e.firstKept);
    if (rows != expected) {
      printf("FAILED (%s: expected %u rows, got %u)\n", e.tc.label,
             expected, rows);
      return -1;
    }
    for (int g = 1; g <= NUM_GROUPS; g++) {
      if (seen[g] != (g >= e.firstKept)) {
        printf("FAILED (%s: group %d %s)\n", e.tc.label, g,
               seen[g] ? "passed the filter" : "is missing");
        return -1;
      }
    }
  }

  /* (f) Without CTE_EXPORT_SCALAR on cte1 the API refuses the query. */
  {
    const LinkedCteCase tc = {"f: no CTE_EXPORT_SCALAR", 0.025, false, false,
                              false};
    const int rc =
        runLinkedCteScanFilter(ndb, tc, NUM_GROUPS, seen, &rows, &error);
    if (rc < 0) return -1;
    if (rc != 1 || error != Err_LinkedCteNotScalar) {
      printf("FAILED (%s: expected error %d, got %s%d, %u rows)\n",
             tc.label, Err_LinkedCteNotScalar, (rc == 1) ? "error " : "rc ",
             (rc == 1) ? error : rc, rows);
      return -1;
    }
  }

  /* (g) No rows: cte0 has no group, cte1's result is NULL. */
  if (sqlExec(conn, "DELETE FROM cte_src") != 0) {
    printf("FAILED (delete for the empty case)\n");
    return -1;
  }
  {
    const LinkedCteCase tc = {"g: empty table", 0.0, false, false, true};
    const int rc =
        runLinkedCteScanFilter(ndb, tc, NUM_GROUPS, seen, &rows, &error);
    if (rc < 0) return -1;
    if (rc != 0 || rows != 0) {
      printf("FAILED (%s: expected no row and no error, got error %d, "
             "%u rows)\n", tc.label, error, rows);
      return -1;
    }
  }

  if (e23CheckDataNodes(restarter, nodesBefore, "Test 40") != 0) return -1;

  printf("OK (20, 0 and 40 of 40 groups; in a CTE body 20; NULL result 0; "
         "error %d without the flag; empty table 0; data nodes up)\n",
         Err_LinkedCteNotScalar);
  return 0;
}

/* ------------------------------------------------------------------ */
/* Test 41: CTE_LOOKUP filter that reads a column of the scanned CTE   */
/*          above it (RONDB-1124)                                      */
/*                                                                     */
/*   WITH cte0 AS (SELECT grp, SUM(a) AS total FROM cvc_src            */
/*                 GROUP BY grp),                                      */
/*        cte1 AS (SELECT grp, SUM(b) AS total FROM cvc_src            */
/*                 GROUP BY grp)                                       */
/*   SELECT cte0.grp, cte0.total, cte1.total                           */
/*   FROM cte0 JOIN cte1 ON cte1.grp = cte0.grp                        */
/*   WHERE cte0.total > cte1.total          (also = and <)             */
/*                                                                     */
/* The main query scans cte0 and looks up cte1 by grp.  The lookup     */
/* takes cte0.total as a linked projection (addLinkedProjection), and  */
/* its filter compares that value with cte1.total.  DBSPJ expands the  */
/* projection from the row of the scan, as it does for a stored        */
/* parent, and DBLQH puts it in front of the group's own columns in    */
/* the filter's linked buffer.  With one projection cte0.total is at   */
/* position 0 and cte1's grp and total at 1 and 2; with cte0.grp       */
/* projected first, at 1, and 2 and 3.                                 */
/*                                                                     */
/* This is what a comparison between the outputs of two CTEs in        */
/* RonSQL needs from the data nodes and the NDB API (the shape of      */
/* TPC-H Q17 and Q2 without their third CTE).  No other test has a     */
/* lookup's filter read a column of a scanned CTE; testCteNdbApi Test  */
/* 21 reads one in an aggregation.                                     */
/*                                                                     */
/* cvc_src: 40 groups, one row each.  With c = grp modulo 5:           */
/*   c = 0: a = grp,     b = grp      cte0.total = cte1.total          */
/*   c = 1: a = 2 * grp, b = grp      cte0.total > cte1.total          */
/*   c = 2: a = grp,     b = 2 * grp  cte0.total < cte1.total          */
/*   c = 3: a = NULL,    b = grp      cte0.total is NULL               */
/*   c = 4: a = grp,     b = NULL     cte1.total is NULL               */
/* Each operator keeps the 8 groups of its class; a NULL on either     */
/* side passes none (the filter guards both entries before it loads    */
/* them into registers).                                               */
/*   (a) >, one projection, rows to the API;                           */
/*   (b) =, one projection, rows to the API;                           */
/*   (c) <, two projections, rows to the API;                          */
/*   (d) >, two projections, the lookup is the aggregation leaf:       */
/*       COUNT(*), SUM(cte0.total), SUM(cte1.total) over what passes;  */
/*   (e) <, one projection, the lookup is the aggregation leaf.        */
/* After the cases every data node is still started and DBTC and DBSPJ */
/* hold nothing.                                                       */
/* ------------------------------------------------------------------ */

struct CteVsCteCase {
  const char *label;
  int op;              /* 1: cte0.total > cte1.total, 0: =, -1: < */
  bool twoProjections; /* cte0.grp is projected before cte0.total */
  bool aggregate;      /* the lookup is the aggregation leaf */
};

static const int CVC_NUM_GROUPS = 40;

/* The class of a group that the operator keeps. */
static int
cvcKeptClass(int op)
{
  return (op > 0) ? 1 : ((op == 0) ? 0 : 2);
}

/* cte0.total and cte1.total of a group whose totals are not NULL. */
static Int64
cvcTotalA(int grp)
{
  return (grp % 5 == 1) ? Int64(2) * grp : Int64(grp);
}

static Int64
cvcTotalB(int grp)
{
  return (grp % 5 == 2) ? Int64(2) * grp : Int64(grp);
}

/* Run one case.  Returns 0 when the query ran: for a case with rows,
 * *rowCount rows, each checked (its group is of the kept class and not
 * seen before, both totals are right); for an aggregating case the
 * three results in agg[0..2].  Returns 1 with *errorOut set when the
 * query failed, -1 when it could not be built or a row was wrong (the
 * reason is printed). */
static int
runCteLookupFilterParentCte(Ndb *ndb, const CteVsCteCase &tc,
                            Uint32 *rowCount, Int64 *agg, int *errorOut)
{
  *rowCount = 0;
  *errorOut = 0;
  agg[0] = agg[1] = agg[2] = -1;
  NdbDictionary::Dictionary *dict = ndb->getDictionary();
  const NdbDictionary::Table *srcTab = dict->getTable("cvc_src");
  const NdbDictionary::Table *virtTab = dict->getTable("cvc_virtual");
  if (srcTab == nullptr || virtTab == nullptr) {
    printf("FAILED (%s: table lookup: %s)\n", tc.label,
           dict->getNdbError().message);
    return -1;
  }
  const NdbDictionary::Column *totalCol = virtTab->getColumn("total");

  /* cte0: grp, SUM(a).  cte1: grp, SUM(b). */
  NdbAggregator cte0Agg(srcTab);
  if (!cte0Agg.GroupBy("grp") || !cte0Agg.LoadColumn("a", 0) ||
      !cte0Agg.Sum(0, 0) || !cte0Agg.Finalize()) {
    printf("FAILED (%s: cte0Agg: %s)\n", tc.label,
           cte0Agg.GetError().err_msg_);
    return -1;
  }
  NdbAggregator cte1Agg(srcTab);
  if (!cte1Agg.GroupBy("grp") || !cte1Agg.LoadColumn("b", 0) ||
      !cte1Agg.Sum(0, 0) || !cte1Agg.Finalize()) {
    printf("FAILED (%s: cte1Agg: %s)\n", tc.label,
           cte1Agg.GetError().err_msg_);
    return -1;
  }

  /* Positions in the linked buffer of the lookup: the projections of
   * the parent first, in the order they are added, then cte1's own grp
   * and total. */
  const Uint32 numProjections = tc.twoProjections ? 2 : 1;
  const Uint32 posParentTotal = numProjections - 1;
  const Uint32 posOwnTotal = numProjections + 1;

  /* The register branches are not inverted: branch_le(1, 2) rejects
   * when cte0.total <= cte1.total, which keeps >. */
  const Uint32 REJECT = 0;
  Uint32 codeBuf[64];
  NdbInterpretedCode filterCode(virtTab, codeBuf,
                                sizeof(codeBuf) / sizeof(codeBuf[0]));
  int rcBuild = 0;
  rcBuild |= filterCode.branch_linked_isnull(posParentTotal, REJECT);
  rcBuild |= filterCode.branch_linked_isnull(posOwnTotal, REJECT);
  rcBuild |= filterCode.read_linked_column_to_reg(
      1, posParentTotal, Uint32(NdbDictionary::Column::Bigint));
  rcBuild |= filterCode.read_linked_column_to_reg(
      2, posOwnTotal, Uint32(NdbDictionary::Column::Bigint));
  if (tc.op > 0) {
    rcBuild |= filterCode.branch_le(1, 2, REJECT);
  } else if (tc.op == 0) {
    rcBuild |= filterCode.branch_ne(1, 2, REJECT);
  } else {
    rcBuild |= filterCode.branch_ge(1, 2, REJECT);
  }
  rcBuild |= filterCode.interpret_exit_ok();
  rcBuild |= filterCode.def_label(REJECT);
  rcBuild |= filterCode.interpret_exit_nok();
  rcBuild |= filterCode.finalise();
  if (rcBuild != 0) {
    printf("FAILED (%s: build filter: %s)\n", tc.label,
           filterCode.getNdbError().message);
    return -1;
  }

  /* COUNT(*), SUM(cte0.total), SUM(cte1.total) on the lookup.  Both
   * totals are not NULL in a row that passed the filter, so the count
   * of the first is the count of the rows.  Built for every case and
   * attached in the aggregating ones. */
  NdbAggregator mainAgg(virtTab);
  if (!mainAgg.LoadLinkedColumn(posParentTotal, 0, totalCol) ||
      !mainAgg.LoadLinkedColumn(posOwnTotal, 1, totalCol) ||
      !mainAgg.Count(0, 0) || !mainAgg.Sum(1, 0) || !mainAgg.Sum(2, 1) ||
      !mainAgg.Finalize()) {
    printf("FAILED (%s: mainAgg: %s)\n", tc.label,
           mainAgg.GetError().err_msg_);
    return -1;
  }

  NdbQueryBuilder *qb = NdbQueryBuilder::create();
  if (qb == nullptr) {
    printf("FAILED (%s: NdbQueryBuilder::create)\n", tc.label);
    return -1;
  }
  qb->beginCteSubtree(0);
  {
    const NdbQueryTableScanOperationDef *scan = qb->scanTable(srcTab);
    const NdbQueryOperand *key[] = { qb->linkedValue(scan, "pk"), nullptr };
    NdbQueryOptions opts;
    opts.setMatchType(NdbQueryOptions::MatchNonNull);
    opts.setAggregation(cte0Agg);
    qb->readTuple(srcTab, key, &opts);
  }
  qb->endCteSubtree();
  qb->defineCte(0, srcTab, cte0Agg);

  qb->beginCteSubtree(1);
  {
    const NdbQueryTableScanOperationDef *scan = qb->scanTable(srcTab);
    const NdbQueryOperand *key[] = { qb->linkedValue(scan, "pk"), nullptr };
    NdbQueryOptions opts;
    opts.setMatchType(NdbQueryOptions::MatchNonNull);
    opts.setAggregation(cte1Agg);
    qb->readTuple(srcTab, key, &opts);
  }
  qb->endCteSubtree();
  qb->defineCte(1, srcTab, cte1Agg);

  /* Main query: scan of cte0, lookup of cte1 by grp below it. */
  const NdbQueryCteScanOperationDef *mainRoot = qb->scanCte(0, 2, virtTab);
  if (mainRoot == nullptr) {
    printf("FAILED (%s: main scanCte(0): %s)\n", tc.label,
           qb->getNdbError().message);
    qb->destroy();
    return -1;
  }
  const NdbLinkedOperand *linkedGrp = qb->linkedValue(mainRoot, "grp");
  const NdbLinkedOperand *linkedTotal = qb->linkedValue(mainRoot, "total");
  if (linkedGrp == nullptr || linkedTotal == nullptr) {
    printf("FAILED (%s: linkedValue: %s)\n", tc.label,
           qb->getNdbError().message);
    qb->destroy();
    return -1;
  }
  const NdbQueryOperand *lookupKey[] = { linkedGrp, nullptr };
  NdbQueryOptions lookupOpts;
  lookupOpts.setMatchType(NdbQueryOptions::MatchNonNull);
  if (lookupOpts.setInterpretedCode(filterCode) != 0 ||
      (tc.twoProjections && lookupOpts.addLinkedProjection(linkedGrp) != 0) ||
      lookupOpts.addLinkedProjection(linkedTotal) != 0 ||
      (tc.aggregate && lookupOpts.setAggregation(mainAgg) != 0)) {
    printf("FAILED (%s: lookup options)\n", tc.label);
    qb->destroy();
    return -1;
  }
  if (qb->lookupCte(1, 2, virtTab, lookupKey, &lookupOpts) == nullptr) {
    printf("FAILED (%s: lookupCte(1): %s)\n", tc.label,
           qb->getNdbError().message);
    qb->destroy();
    return -1;
  }

  const NdbQueryDef *queryDef = qb->prepare(ndb);
  if (queryDef == nullptr) {
    printf("FAILED (%s: prepare: %s)\n", tc.label,
           qb->getNdbError().message);
    qb->destroy();
    return -1;
  }
  qb->destroy();

  NdbTransaction *trans = ndb->startTransaction();
  if (trans == nullptr) {
    printf("FAILED (%s: startTransaction)\n", tc.label);
    queryDef->destroy();
    return -1;
  }
  NdbQuery *query = trans->createQuery(queryDef);
  if (query == nullptr) {
    printf("FAILED (%s: createQuery: %s)\n", tc.label,
           trans->getNdbError().message);
    trans->close();
    queryDef->destroy();
    return -1;
  }

  /* Rows to the API: read both operations.  An aggregating query takes
   * no getValue (the aggregator carries the result). */
  NdbRecAttr *raGrp = nullptr;
  NdbRecAttr *raTotalA = nullptr;
  NdbRecAttr *raTotalB = nullptr;
  if (!tc.aggregate) {
    const Uint32 numOps = queryDef->getNoOfOperations();
    NdbQueryOperation *rootOp = query->getQueryOperation(numOps - 2);
    NdbQueryOperation *lookupOp = query->getQueryOperation(numOps - 1);
    if (rootOp != nullptr) {
      raGrp = rootOp->getValue("grp");
      raTotalA = rootOp->getValue("total");
    }
    if (lookupOp != nullptr) {
      (void)lookupOp->getValue("grp");
      raTotalB = lookupOp->getValue("total");
    }
    if (raGrp == nullptr || raTotalA == nullptr || raTotalB == nullptr) {
      printf("FAILED (%s: getValue)\n", tc.label);
      trans->close();
      queryDef->destroy();
      return -1;
    }
  }

  if (trans->execute(NdbTransaction::NoCommit) != 0) {
    int code = query->getNdbError().code;
    if (code == 0) code = trans->getNdbError().code;
    *errorOut = code;
    query->close();
    trans->close();
    queryDef->destroy();
    return 1;
  }

  bool seen[CVC_NUM_GROUPS + 1];
  for (int g = 0; g <= CVC_NUM_GROUPS; g++) seen[g] = false;
  const int keptClass = cvcKeptClass(tc.op);
  NdbQuery::NextResultOutcome outcome;
  while ((outcome = query->nextResult(true)) == NdbQuery::NextResult_gotRow) {
    if (tc.aggregate) continue;
    (*rowCount)++;
    const Int32 g = raGrp->int32_value();
    const bool bad =
        g < 1 || g > CVC_NUM_GROUPS || seen[g] || (g % 5) != keptClass ||
        raTotalA->isNULL() != 0 || raTotalB->isNULL() != 0 ||
        raTotalA->int64_value() != cvcTotalA(g) ||
        raTotalB->int64_value() != cvcTotalB(g);
    if (bad) {
      printf("FAILED (%s: bad row grp=%d cte0.total=%lld%s "
             "cte1.total=%lld%s at row %u)\n",
             tc.label, g, (long long)raTotalA->int64_value(),
             (raTotalA->isNULL() != 0) ? " (NULL)" : "",
             (long long)raTotalB->int64_value(),
             (raTotalB->isNULL() != 0) ? " (NULL)" : "", *rowCount);
      query->close();
      trans->close();
      queryDef->destroy();
      return -1;
    }
    seen[g] = true;
  }
  int rc = 0;
  if (outcome == NdbQuery::NextResult_error) {
    *errorOut = query->getNdbError().code;
    rc = 1;
  } else if (tc.aggregate) {
    NdbAggregator *resultAgg = query->getAggregator();
    if (resultAgg == nullptr) {
      printf("FAILED (%s: getAggregator)\n", tc.label);
      rc = -1;
    } else {
      NdbAggregator::ResultRecord rec = resultAgg->FetchResultRecord();
      if (rec.end()) {
        printf("FAILED (%s: no aggregation result)\n", tc.label);
        rc = -1;
      } else {
        for (int i = 0; i < 3; i++) {
          NdbAggregator::Result res = rec.FetchAggregationResult();
          agg[i] = res.is_null() ? -1 : res.data_int64();
        }
      }
    }
  }
  query->close();
  trans->close();
  queryDef->destroy();
  return rc;
}

static int
testCteLookupFilterParentCte(Ndb *ndb, MYSQL *conn)
{
  printf("Test 41: CTE_LOOKUP filter that reads the scanned CTE above "
         "it ... ");
  fflush(stdout);

  /* getNumDbNodes() also connects restarter to the management server. */
  NdbRestarter restarter(g_connectString);
  if (restarter.getNumDbNodes() < 0) {
    printf("FAILED (no data node count from the management server)\n");
    return -1;
  }

  if (sqlExec(conn, "DELETE FROM cvc_src") != 0) {
    printf("FAILED (delete)\n");
    return -1;
  }
  {
    char sql[4096];
    int pos = snprintf(sql, sizeof(sql), "INSERT INTO cvc_src VALUES ");
    for (int g = 1; g <= CVC_NUM_GROUPS; g++) {
      const char *sep = (g == 1) ? "" : ",";
      const int c = g % 5;
      if (c == 3) {
        pos += snprintf(sql + pos, sizeof(sql) - pos, "%s(%d,%d,NULL,%d)",
                        sep, g, g, g);
      } else if (c == 4) {
        pos += snprintf(sql + pos, sizeof(sql) - pos, "%s(%d,%d,%d,NULL)",
                        sep, g, g, g);
      } else {
        pos += snprintf(sql + pos, sizeof(sql) - pos, "%s(%d,%d,%lld,%lld)",
                        sep, g, g, (long long)cvcTotalA(g),
                        (long long)cvcTotalB(g));
      }
    }
    if (sqlExec(conn, sql) != 0) {
      printf("FAILED (seed)\n");
      return -1;
    }
  }
  NdbDictionary::Dictionary *dict = ndb->getDictionary();
  dict->invalidateTable("cvc_src");
  dict->invalidateTable("cvc_virtual");

  std::map<int, int> nodesBefore;
  if (!readStartedNodeConnections(restarter, nodesBefore, "Test 41")) {
    printf("FAILED (data nodes not started before the test)\n");
    return -1;
  }

  static const CteVsCteCase cases[] = {
      {"a: >, one projection, rows", 1, false, false},
      {"b: =, one projection, rows", 0, false, false},
      {"c: <, two projections, rows", -1, true, false},
      {"d: >, two projections, aggregated", 1, true, true},
      {"e: <, one projection, aggregated", -1, false, true},
  };
  const Uint32 keptRows = Uint32(CVC_NUM_GROUPS / 5);
  for (size_t i = 0; i < sizeof(cases) / sizeof(cases[0]); i++) {
    const CteVsCteCase &tc = cases[i];
    Uint32 rows = 0;
    Int64 agg[3];
    int error = 0;
    const int rc = runCteLookupFilterParentCte(ndb, tc, &rows, agg, &error);
    if (rc < 0) return -1;
    if (rc != 0) {
      printf("FAILED (%s: error %d)\n", tc.label, error);
      return -1;
    }
    if (!tc.aggregate) {
      /* Each row was checked; all groups of the class must be there. */
      if (rows != keptRows) {
        printf("FAILED (%s: expected %u rows, got %u)\n", tc.label,
               keptRows, rows);
        return -1;
      }
      continue;
    }
    Int64 sumA = 0;
    Int64 sumB = 0;
    const int keptClass = cvcKeptClass(tc.op);
    for (int g = 1; g <= CVC_NUM_GROUPS; g++) {
      if (g % 5 != keptClass) continue;
      sumA += cvcTotalA(g);
      sumB += cvcTotalB(g);
    }
    if (agg[0] != Int64(keptRows) || agg[1] != sumA || agg[2] != sumB) {
      printf("FAILED (%s: expected COUNT=%u SUM(cte0.total)=%lld "
             "SUM(cte1.total)=%lld, got %lld, %lld, %lld)\n",
             tc.label, keptRows, (long long)sumA, (long long)sumB,
             (long long)agg[0], (long long)agg[1], (long long)agg[2]);
      return -1;
    }
  }

  if (e23CheckDataNodes(restarter, nodesBefore, "Test 41") != 0) return -1;

  printf("OK (8 of 40 groups for each of >, = and <, with one and two "
         "projections, as rows and aggregated; data nodes up)\n");
  return 0;
}

/* ------------------------------------------------------------------ */
/* main                                                                */
/* ------------------------------------------------------------------ */

struct TestEntry {
  int number;
  int (*fn)(Ndb *, MYSQL *);
};

static const TestEntry g_tests[] = {
    { 1, testScanFilterAcceptAll },
    { 2, testScanFilterSingleCol },
    { 3, testScanFilterTwoCol },
    { 4, testScanFilterStringEq },
    { 5, testScanFilterRejectAll },
    { 6, testCteLookupFilterSingleCol },
    { 7, testCteLookupFilterNoMatch },
    { 8, testCteLookupFilterBranchOpcode },
    { 9, testCteLookupFilterInAggFeed },
    { 10, testCteLookupFilterLeftJoin },
    { 11, testCteLookupFilterMultipleCte },
    { 12, testCteScanFilterRoot },
    { 13, testCteScanFilterAggFeed },
    { 14, testCteScanFilterEmptyResult },
    { 15, testCteScanFilterBatchBoundary },
    { 16, testCteScanRootLargeResult },
    { 17, testCteScanRootSmallBatch },
    { 18, testCteScanRootEarlyClose },
    { 19, testCteLookupMainMultiBatch },
    { 20, testCteChainedMultiBatch },
    { 21, testCteLookupFilterInlineTypeNumeric },
    { 22, testCteLookupFilterInlineTypeChar },
    { 23, testCteLookupFilterInlineTypeMax },
    { 24, testCteLookupFilterLinkedLinkedString },
    { 25, testCteLookupAvg },
    { 26, testCteLookupAvgLarge },
    { 27, testCteOrderByLimit },
    { 28, testCteSingleGroup },
    { 29, testCteLookupRowCache },
    { 30, testCteE23WideGroupKey },
    { 31, testCteE23WideLookupKey },
    { 32, testCteScanFilterScalar },
    { 33, testCteLookupFilterInlineTypeNoCharset },
    { 34, testCteLookupFilterLinkedLinkedCharSizes },
    { 35, testCteLookupFilterInlineTypeLengths },
    { 36, testCteLookupKeyPrefixPastValue },
    { 37, testCteLookupKeyPrefixPastValueOneOwner },
    { 38, testCteSingleRowProbePrefixPastValue },
    { 39, testCteOrderByNanGroupKey },
    { 40, testCteScanFilterLinkedCte },
    { 41, testCteLookupFilterParentCte },
};
static const size_t g_test_count = sizeof(g_tests) / sizeof(g_tests[0]);

int main(int argc, char **argv)
{
  const char *connectString = "localhost:1186";
  int mysqlPort = 3306;
  int onlyTest = -1;

  for (int i = 1; i < argc; i++) {
    if (strcmp(argv[i], "-c") == 0 && i + 1 < argc)
      connectString = argv[++i];
    else if (strcmp(argv[i], "-m") == 0 && i + 1 < argc)
      mysqlPort = atoi(argv[++i]);
    else if (strcmp(argv[i], "-v") == 0 || strcmp(argv[i], "--verbose") == 0)
      verbose = true;
    else if (strcmp(argv[i], "--only") == 0 && i + 1 < argc)
      onlyTest = atoi(argv[++i]);
    else if (strcmp(argv[i], "-h") == 0 || strcmp(argv[i], "--help") == 0) {
      printf("Usage: %s -c <connect_string> -m <mysql_port> [-v] "
             "[--only N]\n", argv[0]);
      printf("  --only N    run only test number N\n");
      return 0;
    }
  }
  /* NdbRestarter in Tests 30-31, 33-40 */
  g_connectString = connectString;

  if (onlyTest != -1) {
    bool found = false;
    for (size_t i = 0; i < g_test_count; i++) {
      if (g_tests[i].number == onlyTest) { found = true; break; }
    }
    if (!found) {
      fprintf(stderr, "No such test: %d (valid: 1..%zu)\n",
              onlyTest, g_test_count);
      return 1;
    }
  }

  printf("=== testCteNdbApiFilter ===\n");
  printf("Connect: %s, MySQL port: %d\n", connectString, mysqlPort);
  if (onlyTest != -1) printf("Filter: --only %d\n", onlyTest);
  printf("\n");

  /* Redirect stdout to stderr; only PASSED/FAILED goes to real stdout */
  int mtr_fd = dup(fileno(stdout));
  dup2(fileno(stderr), fileno(stdout));

  ndb_init();
  int exitCode = 0;

  {
    Ndb_cluster_connection clusterConn(connectString);
    if (clusterConn.connect(30, 5, 1) != 0) {
      fprintf(stderr, "Cannot connect to cluster: %s\n",
              clusterConn.get_latest_error_msg());
      exitCode = 1;
    }
    else if (clusterConn.wait_until_ready(30, 0) < 0) {
      fprintf(stderr, "Cluster not ready\n");
      exitCode = 1;
    }
    else {
      MYSQL *conn = connectMysql(mysqlPort);
      if (conn == nullptr) {
        exitCode = 1;
      } else {
        Ndb ndb(&clusterConn, TEST_DB);
        if (ndb.init() != 0) {
          fprintf(stderr, "Ndb::init failed: %s\n",
                  ndb.getNdbError().message);
          exitCode = 1;
        }
        else if (createTestTables(conn) != 0 ||
                 insertTestData(conn) != 0) {
          exitCode = 1;
        }
        else {
          for (size_t i = 0; i < g_test_count; i++) {
            if (onlyTest != -1 && g_tests[i].number != onlyTest) continue;
            if (g_tests[i].fn(&ndb, conn) != 0) exitCode = 1;
          }
        }

        dropTestTables(conn);
        mysql_close(conn);
      }
    }
  }

  ndb_end(0);

  if (exitCode == 0) {
    ssize_t written = write(mtr_fd, "PASSED\n", 7);
    if (written != 7) exitCode = 1;
  }
  close(mtr_fd);

  return exitCode;
}
