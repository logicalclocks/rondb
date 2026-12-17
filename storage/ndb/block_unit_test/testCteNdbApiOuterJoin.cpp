/*
   Copyright (c) 2026, 2026, Hopsworks and/or its affiliates.

   This program is free software; you can redistribute it and/or modify
   it under the terms of the GNU General Public License, version 2.0,
   as published by the Free Software Foundation.

   This program is distributed in the hope that it will be useful,
   but WITHOUT ANY WARRANTY; without even the implied warranty of
   MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
   GNU General Public License, version 2.0, for more details.

   You should have received a copy of the GNU General Public License
   along with this program; if not, write to the Free Software
   Foundation, Inc., 51 Franklin St, Fifth Floor, Boston, MA 02110-1301  USA
*/

/*
 * testCteNdbApiOuterJoin — CTE operations participating in outer joins.
 *
 * Consolidated coverage of the outer-join shapes shipped for CTEs:
 *   Phase 1  — main SELECT scanTable LEFT JOIN lookupCte (API auto-fills
 *              NULL for unmatched parents via NdbResultStream).
 *   Phase 2  — scanCte as LEFT-side parent (cross-combination with the
 *              regular readTuple child NULL-row machinery).
 *   Phase 3  — dropped (CTE_SCAN as outer-join child — see
 *              cte_outer_join_phase_3.md).
 *
 * Phase E.1K extension (Test 6): scanCte parent + readTuple child +
 *   main aggregator on the child leaf with GROUP BY on a CTE virtual
 *   column.  Drives the DBSPJ appendFromParent CTE-marker writer and
 *   the JoinAggInterpreter::initGBTypes inline-type decoder
 *   (cte_filter_phase_e1k.md).
 *
 * RONDB-1120 LK-2 (Test 7, node_failure_test_plan.md section 5.2): the
 *   Test 5 shape over oj_rhs_nk, whose join column is nullable.  A NULL
 *   key skips the probe and injects the NULL-extended row through
 *   JOIN_AGG_NULL_ROW_REQ, a miss injects it from the CTE_LOOKUP_REF
 *   arm.  With error insert 5132 on every data node the first injection
 *   a node sees is answered JOIN_AGG_NULL_ROW_REF 1253: DBSPJ must retire
 *   that reply and fail the query with 1253 instead of hanging
 *   (84f15ad6454); the join-agg pools are clean afterwards and the
 *   control query succeeds again.
 *
 * Batched CTE lookups (Tests 8-10, RONDB-1124, cte_lookup_batch_plan.md):
 *   a CTE lookup that is the aggregation leaf, INNER or LEFT, over 3000
 *   parent rows read in root batches of 64 rows, with hits and misses,
 *   with and without a parent column in the GROUP BY (per-key AttrInfo).
 *   DBSPJ sends the keys of a parent batch per owner node in
 *   CTE_LOOKUP_BATCH_REQ and the owner feeds the NULL rows of the LEFT
 *   misses.  Test 8 is the main query's aggregation, Test 9 a CTE lookup
 *   in a CTE body feeding that CTE (not batched in v1, a later step: it
 *   checks the per-row path), Test 10 both with DBSPJ error insert
 *   17543, which sends a batch at 2 keys (several batches per owner per
 *   parent batch).  Expected results are computed from the data.
 *
 * Batched CTE lookups in the middle of a chain (Tests 11-13, RONDB-1124,
 *   cte_lookup_batch_intermediate_plan.md): oj_bt_parent -> cte0 (the
 *   middle lookup) -> cte1 (the aggregation leaf), the shape RonSQL
 *   gives two CTE joins.  The middle lookup's rows come back in the
 *   CTE_LOOKUP_CONF of each batch and drive the leaf.  Test 11: INNER
 *   and LEFT (OUTER_CHAIN NULL rows) middle, an INNER leaf that always
 *   hits and a LEFT leaf that misses with the middle; Test 12 the same
 *   with a filter on the middle that compares a parent column (per-key
 *   AttrInfo); Test 13 both under DBSPJ error insert 17543.
 *
 * A real-table leaf below an INNER CTE lookup (Tests 14-17, RONDB-1124,
 *   star_schema_chain_plan.md §4.5, Phase 3): oj_bt_parent -> cte0 (the
 *   middle lookup, which removes the parent rows whose ref has no group)
 *   -> oj_bt_src, the aggregation reading cte0's total through the
 *   middle lookup's rows, the tree RonSQL makes when a table is joined
 *   below a CTE lookup.  Test 14: an INNER leaf keyed from the CTE
 *   lookup's output and one keyed from the parent; Test 15: a LEFT leaf
 *   keyed from the parent, whose misses get NULL rows; Test 16: a LEFT
 *   lookup between the CTE lookup and a LEFT leaf.  The NULL rows of
 *   that lookup come from DBSPJ's sweep of the parent rows
 *   (handleAggAncestorComplete), which must wait for the batched CTE
 *   lookup's last batches and skip the parent rows it removed (both
 *   wrong before 1688adcbaa1).  Test 17 runs them under DBSPJ error
 *   insert 17543.
 *
 * A CTE lookup moved below a real-table lookup (Tests 18-22, RONDB-1124,
 *   star_schema_chain_plan.md §4.5, Phase 3, the second half): the CTE
 *   lookup is keyed on a column of the root two levels up and its parent
 *   is a lookup, oj_bt_src keyed on p.id.  Test 18: the CTE lookup is the
 *   leaf (p -> d -> m); Test 19: a real lookup between two CTE lookups
 *   (p -> m1 -> d -> m2); Test 20: the CTE lookup in the middle, a real
 *   leaf below it (p -> d -> m -> x); each INNER and LEFT.  Test 21: Tests
 *   18 and 20 on a single-group CTE, whose lookups go one per row; Test 22
 *   Tests 18-20 under DBSPJ error insert 17543.
 *
 * The chains in the body of a CTE (Tests 23-29, RONDB-1124,
 *   star_schema_chain_plan.md §4.6, Phase 4): the trees above and those
 *   of testJoinAggScanBelowLookup as the body of a CTE that the main
 *   query scans, its leaf grouping by p.cls and reading every table
 *   above it.  Test 23 a lookup below a lookup, Test 24 an index scan
 *   below a lookup, Test 25 a lookup below an index scan, Test 26 an
 *   index scan below an index scan, Test 27 a LEFT lookup between an
 *   index scan and a LEFT leaf (its NULL rows come from DBSPJ's sweep),
 *   Test 28 a lookup below a CTE lookup, Test 29 a CTE lookup below a
 *   lookup; each but Test 27 with the leaf INNER and LEFT.  The keys
 *   come from the body's root two levels up.
 *
 * The same with a CTE scan for root (Tests 30-33, RONDB-1124, §4.6): the
 *   scan of pcte (oj_bt_parent grouped by id, 3000 rows), a lookup of
 *   oj_bt_parent below it, and a lookup keyed from the CTE scan below
 *   that one (Tests 30 and 32, INNER and LEFT) or a LEFT lookup in the
 *   middle with a LEFT leaf keyed from it (Tests 31 and 33).  Tests 30
 *   and 31 aggregate in the main query, Tests 32 and 33 in the body of a
 *   second CTE.  DBSPJ's sweep for a LEFT lookup in the middle read the
 *   state of a fragment scan for its scan ancestor, here a CTE scan.
 *   Tests 34 and 35: the same where the CTE scan reads CTE 1, a copy of
 *   pcte; Tests 36 and 37: where the lookup of oj_bt_parent, INNER, has
 *   a filter that drops rows, reading CTE 0 and CTE 1.
 *   Tests 38 and 39 (RONDB-1124, ronsql_release_plan.md A1, A3): an
 *   index scan below the CTE scan, of oj_bt_src on grp = m.grp below the
 *   lookup of oj_bt_parent, INNER and LEFT, in the main query and in the
 *   body of a CTE.  The CTE scan takes several batches; DBSPJ ran the
 *   index scan only for the CTE rows of the last one.
 *
 * The sweep and congestion control (Tests 40-41, RONDB-1124): Test 40
 *   the tree of ronsql_cte_dd_joins J23 as the body of a CTE, a LEFT
 *   lookup keyed on the body's scan with a LEFT leaf below it.  Test 41
 *   runs it and the trees of Tests 16, 27, 31 and 33, each with a LEFT
 *   lookup in the middle, under DBSPJ error insert 17549, which holds
 *   back the rows of a scan with lookup children at 8 outstanding
 *   signals instead of 256.  The sweep gave a held-back row a NULL row
 *   before its lookup was sent (08ea7126831).
 *
 * Schema (created via MySQL):
 *   oj_cte_src(pk INT PK, grp INT, val BIGINT)         -- CTE source
 *   oj_cte_virtual(grp INT PK, total BIGINT)           -- virtual table
 *                                                        for lookupCte/scanCte
 *   oj_rhs(id INT PK, label CHAR(8))                   -- outer-join RHS
 *   oj_rhs_nk(id INT PK, grp_ref INT NULL)             -- nullable join key
 *   oj_bt_src(pk INT PK, grp INT, val BIGINT)          -- Tests 8-10 CTE
 *                                     source; ordered index on grp for
 *                                     the scans of Tests 23-29
 *   oj_bt_virtual(grp INT PK, total BIGINT)            -- its virtual table
 *   oj_bt_parent(id INT PK, ref INT, cls INT)          -- 3000 parent rows
 *   oj_bt_cte1_virtual(cls INT PK, s BIGINT NULL)      -- Test 9/10 CTE 1
 *   oj_bt_body_virtual(cls INT PK, cnt, c0, s0, c1, s1, c2, s2
 *                      BIGINT NULL)                    -- Tests 23-29
 *
 * Test data:
 *   oj_cte_src: (1,1,10),(2,1,20),(3,2,30),(4,2,40),(5,3,50)
 *   → CTE0 (GROUP BY grp, SUM(val))
 *     = {(grp=1,total=30),(grp=2,total=70),(grp=3,total=50)}
 *   oj_rhs:     (1,'one'),(3,'three'),(5,'five')
 *               -- id=1,3 match CTE groups; id=5 does NOT, so LEFT JOIN
 *               -- against CTE must NULL-fill cte cols for id=5.
 *   oj_rhs_nk:  (1,1),(2,NULL),(3,3),(4,7)
 *               -- id=1,3 match; id=2 has a NULL key; id=4 misses.
 *
 * Usage: testCteNdbApiOuterJoin -c <connect_string> -m <mysql_port> [-v]
 *                               [--only N]
 */

#include <ndb_global.h>
#include <ndb_opts.h>
#include <NdbApi.hpp>
#include <signaldata/QueryTree.hpp>
#include <NdbAggregator.hpp>
#include <NdbSleep.h>
#include "NdbQueryBuilder.hpp"
#include "NdbQueryBuilderImpl.hpp"
#include "NdbQueryOperation.hpp"

#include <mysql.h>
#include "JoinAggTestUtil.hpp"

#include <climits>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <string>

static bool verbose = false;
#define V(...) do { if (verbose) printf(__VA_ARGS__); } while(0)

static const char *TEST_DB         = "test";
static const char *CTE_SRC_TABLE   = "oj_cte_src";
static const char *CTE_VIRT_TABLE  = "oj_cte_virtual";
static const char *RHS_TABLE       = "oj_rhs";
static const char *RHS_NK_TABLE    = "oj_rhs_nk";
static const char *BT_SRC_TABLE    = "oj_bt_src";
static const char *BT_VIRT_TABLE   = "oj_bt_virtual";
static const char *BT_PARENT_TABLE = "oj_bt_parent";
static const char *BT_CTE1_VIRT_TABLE = "oj_bt_cte1_virtual";
static const char *BT_BODY_VIRT_TABLE = "oj_bt_body_virtual";
static const char *BT_SRC_GRP_INDEX = "ix_bt_src_grp";
/* Test 7 needs the management server: set from -c in main. */
static const char *g_connectString = "localhost:1186";
static const Uint32 ZJOIN_AGG_INTERPRETER_ERROR = 1253;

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
  sqlExec(conn, "DROP TABLE IF EXISTS oj_cte_src");
  sqlExec(conn, "DROP TABLE IF EXISTS oj_cte_virtual");
  sqlExec(conn, "DROP TABLE IF EXISTS oj_rhs");
  sqlExec(conn, "DROP TABLE IF EXISTS oj_rhs_nk");
  sqlExec(conn, "DROP TABLE IF EXISTS oj_bt_src");
  sqlExec(conn, "DROP TABLE IF EXISTS oj_bt_virtual");
  sqlExec(conn, "DROP TABLE IF EXISTS oj_bt_parent");
  sqlExec(conn, "DROP TABLE IF EXISTS oj_bt_cte1_virtual");
  sqlExec(conn, "DROP TABLE IF EXISTS oj_bt_body_virtual");

  if (sqlExec(conn,
      "CREATE TABLE oj_cte_src ("
      "  pk INT NOT NULL PRIMARY KEY,"
      "  grp INT NOT NULL,"
      "  val BIGINT NOT NULL"
      ") ENGINE=NDB") != 0) return -1;

  if (sqlExec(conn,
      "CREATE TABLE oj_cte_virtual ("
      "  grp INT NOT NULL PRIMARY KEY,"
      "  total BIGINT NOT NULL"
      ") ENGINE=NDB") != 0) return -1;

  if (sqlExec(conn,
      "CREATE TABLE oj_rhs ("
      "  id INT NOT NULL PRIMARY KEY,"
      "  label CHAR(8) NOT NULL"
      ") ENGINE=NDB DEFAULT CHARSET=latin1") != 0) return -1;

  if (sqlExec(conn,
      "CREATE TABLE oj_rhs_nk ("
      "  id INT NOT NULL PRIMARY KEY,"
      "  grp_ref INT NULL"
      ") ENGINE=NDB") != 0) return -1;

  /* Tests 8-10: batched CTE lookups */
  if (sqlExec(conn,
      "CREATE TABLE oj_bt_src ("
      "  pk INT NOT NULL PRIMARY KEY,"
      "  grp INT NOT NULL,"
      "  val BIGINT NOT NULL,"
      "  KEY ix_bt_src_grp (grp)"
      ") ENGINE=NDB") != 0) return -1;

  if (sqlExec(conn,
      "CREATE TABLE oj_bt_virtual ("
      "  grp INT NOT NULL PRIMARY KEY,"
      "  total BIGINT NOT NULL"
      ") ENGINE=NDB") != 0) return -1;

  if (sqlExec(conn,
      "CREATE TABLE oj_bt_parent ("
      "  id INT NOT NULL PRIMARY KEY,"
      "  ref INT NOT NULL,"
      "  cls INT NOT NULL"
      ") ENGINE=NDB") != 0) return -1;

  if (sqlExec(conn,
      "CREATE TABLE oj_bt_cte1_virtual ("
      "  cls INT NOT NULL PRIMARY KEY,"
      "  s BIGINT NULL"
      ") ENGINE=NDB") != 0) return -1;

  /* Tests 23-29: the output of the CTE whose body is a chain */
  if (sqlExec(conn,
      "CREATE TABLE oj_bt_body_virtual ("
      "  cls INT NOT NULL PRIMARY KEY,"
      "  cnt BIGINT NULL,"
      "  c0 BIGINT NULL, s0 BIGINT NULL,"
      "  c1 BIGINT NULL, s1 BIGINT NULL,"
      "  c2 BIGINT NULL, s2 BIGINT NULL"
      ") ENGINE=NDB") != 0) return -1;

  return 0;
}

/* ------------------------------------------------------------------ */
/* Tests 8-10 data: batched CTE lookups                                */
/*                                                                     */
/*   oj_bt_src:    pk 0..999, grp = pk % 500, val = pk                 */
/*                 CTE 0 = SELECT grp, SUM(val) GROUP BY grp:           */
/*                 500 groups, total(grp) = grp + (grp + 500)          */
/*   oj_bt_parent: id 0..2999, cls = id % 8,                           */
/*                 ref = id % 550 for cls 0..6 (refs 500..549 miss),   */
/*                 ref = 600 + id % 50 for cls 7 (every row misses)    */
/* ------------------------------------------------------------------ */

static const Uint32 BT_SRC_ROWS = 1000;
static const Uint32 BT_GROUPS = 500;
static const Uint32 BT_PARENT_ROWS = 3000;
static const Uint32 BT_CLASSES = 8;
static const Uint32 BT_ROOT_BATCH = 64;
/* DBSPJ: send a batch of CTE lookups at 2 keys (ERROR_codes.txt) */
static const int ERR_CTE_BATCH_CAP_2 = 17543;

static Int32
btParentRef(Uint32 id)
{
  const Uint32 cls = id % BT_CLASSES;
  if (cls == BT_CLASSES - 1) return Int32(600 + id % 50);
  return Int32(id % 550);
}

static Int64
btTotal(Int32 grp)
{
  return Int64(grp) + Int64(grp) + Int64(BT_GROUPS);
}

/* Per class of oj_bt_parent (all rows in [0] for a query without GROUP
 * BY): COUNT(*), COUNT(c.total) and SUM(c.total) (sumNull: NULL). */
struct BtResult {
  Int64 rows;
  Int64 hits;
  Int64 sum;
  bool sumNull;
  bool seen;
};

static void
btClear(BtResult res[BT_CLASSES])
{
  for (Uint32 c = 0; c < BT_CLASSES; c++) {
    res[c].rows = 0;
    res[c].hits = 0;
    res[c].sum = 0;
    res[c].sumNull = true;
    res[c].seen = false;
  }
}

/* The expected result of [p.cls,] COUNT(*), COUNT(c.total), SUM(c.total)
 * FROM oj_bt_parent p [LEFT] JOIN cte0 c ON c.grp = p.ref
 * [GROUP BY p.cls]. */
static void
btExpected(bool leftJoin, bool groupByParent, BtResult exp[BT_CLASSES])
{
  btClear(exp);
  for (Uint32 id = 0; id < BT_PARENT_ROWS; id++) {
    const Int32 ref = btParentRef(id);
    const bool hit = ref >= 0 && ref < Int32(BT_GROUPS);
    if (!hit && !leftJoin) continue;
    BtResult &r = exp[groupByParent ? id % BT_CLASSES : 0];
    r.seen = true;
    r.rows++;
    if (hit) {
      r.hits++;
      r.sum += btTotal(ref);
      r.sumNull = false;
    }
  }
}

static int
btCompare(const char *what, const BtResult exp[BT_CLASSES],
          const BtResult act[BT_CLASSES], bool compareCounts)
{
  for (Uint32 c = 0; c < BT_CLASSES; c++) {
    if (exp[c].seen != act[c].seen ||
        (exp[c].seen &&
         ((compareCounts &&
           (exp[c].rows != act[c].rows || exp[c].hits != act[c].hits)) ||
          exp[c].sumNull != act[c].sumNull ||
          (!exp[c].sumNull && exp[c].sum != act[c].sum)))) {
      printf("FAILED (%s: class %u: expected seen=%d rows=%lld hits=%lld "
             "sum=%lld%s, got seen=%d rows=%lld hits=%lld sum=%lld%s)\n",
             what, c, exp[c].seen ? 1 : 0, (long long)exp[c].rows,
             (long long)exp[c].hits, (long long)exp[c].sum,
             exp[c].sumNull ? "(NULL)" : "", act[c].seen ? 1 : 0,
             (long long)act[c].rows, (long long)act[c].hits,
             (long long)act[c].sum, act[c].sumNull ? "(NULL)" : "");
      return -1;
    }
  }
  return 0;
}

static int
insertBatchTestData(MYSQL *conn)
{
  std::string sql;
  for (Uint32 pk = 0; pk < BT_SRC_ROWS; pk++) {
    if (sql.empty()) sql = "INSERT INTO oj_bt_src VALUES ";
    else sql += ",";
    char row[64];
    snprintf(row, sizeof(row), "(%u,%u,%u)", pk, pk % BT_GROUPS, pk);
    sql += row;
    if ((pk + 1) % 250 == 0 || pk + 1 == BT_SRC_ROWS) {
      if (sqlExec(conn, sql.c_str()) != 0) return -1;
      sql.clear();
    }
  }
  for (Uint32 id = 0; id < BT_PARENT_ROWS; id++) {
    if (sql.empty()) sql = "INSERT INTO oj_bt_parent VALUES ";
    else sql += ",";
    char row[64];
    snprintf(row, sizeof(row), "(%u,%d,%u)", id, btParentRef(id),
             id % BT_CLASSES);
    sql += row;
    if ((id + 1) % 250 == 0 || id + 1 == BT_PARENT_ROWS) {
      if (sqlExec(conn, sql.c_str()) != 0) return -1;
      sql.clear();
    }
  }
  return 0;
}

static int
insertTestData(MYSQL *conn)
{
  /* CTE 0 = SELECT grp, SUM(val) FROM oj_cte_src GROUP BY grp
   *        = {(1,30),(2,70),(3,50)} */
  if (sqlExec(conn,
      "INSERT INTO oj_cte_src VALUES "
      "(1,1,10),(2,1,20),(3,2,30),(4,2,40),(5,3,50)") != 0) return -1;

  /* id=1,3 match CTE groups; id=5 does NOT (CTE has no grp=5).
   * Tests 1/2 drive scanCte vs oj_rhs (grp=2 unmatched on rhs side);
   * Tests 3/4 drive scanTable(oj_rhs) vs lookupCte (id=5 unmatched on
   * CTE side). */
  if (sqlExec(conn,
      "INSERT INTO oj_rhs VALUES (1,'one'),(3,'three'),(5,'five')") != 0)
    return -1;

  /* Test 7: id=1,3 match CTE groups, id=2 has a NULL key, id=4 misses. */
  if (sqlExec(conn,
      "INSERT INTO oj_rhs_nk VALUES (1,1),(2,NULL),(3,3),(4,7)") != 0)
    return -1;

  return insertBatchTestData(conn);
}

static void
dropTestTables(MYSQL *conn)
{
  sqlExec(conn, "DROP TABLE IF EXISTS oj_cte_src");
  sqlExec(conn, "DROP TABLE IF EXISTS oj_cte_virtual");
  sqlExec(conn, "DROP TABLE IF EXISTS oj_rhs");
  sqlExec(conn, "DROP TABLE IF EXISTS oj_rhs_nk");
  sqlExec(conn, "DROP TABLE IF EXISTS oj_bt_src");
  sqlExec(conn, "DROP TABLE IF EXISTS oj_bt_virtual");
  sqlExec(conn, "DROP TABLE IF EXISTS oj_bt_parent");
  sqlExec(conn, "DROP TABLE IF EXISTS oj_bt_cte1_virtual");
  sqlExec(conn, "DROP TABLE IF EXISTS oj_bt_body_virtual");
}

/* ------------------------------------------------------------------ */
/* Shared CTE 0 aggregator builder                                     */
/* ------------------------------------------------------------------ */

static bool
buildCteAgg(NdbAggregator &agg)
{
  return agg.GroupBy("grp") &&
         agg.LoadColumn("val", 0) &&
         agg.Sum(0, 0) &&
         agg.Finalize();
}

/* ------------------------------------------------------------------ */
/* Test 1 (Phase 2 baseline):                                          */
/*   scanCte(0) INNER JOIN readTuple(oj_rhs, id = cte.grp)             */
/*                                                                     */
/* CTE 0 materialises to 3 groups {1,2,3}; oj_rhs has id={1,3}.        */
/* With MatchNonNull on the child, only grp=1 and grp=3 survive the    */
/* join → 2 rows expected.                                             */
/*                                                                     */
/* Proves the scanCte-as-parent plumbing is correct without NULL-row   */
/* synthesis in the mix.                                               */
/* ------------------------------------------------------------------ */

static int
testScanCteInnerJoin(Ndb *ndb, MYSQL * /*conn*/)
{
  printf("Test 1: scanCte INNER JOIN readTuple ... ");
  fflush(stdout);

  NdbDictionary::Dictionary *dict = ndb->getDictionary();
  dict->invalidateTable(CTE_SRC_TABLE);
  dict->invalidateTable(CTE_VIRT_TABLE);
  dict->invalidateTable(RHS_TABLE);
  const NdbDictionary::Table *srcTab  = dict->getTable(CTE_SRC_TABLE);
  const NdbDictionary::Table *virtTab = dict->getTable(CTE_VIRT_TABLE);
  const NdbDictionary::Table *rhsTab  = dict->getTable(RHS_TABLE);
  if (srcTab == nullptr || virtTab == nullptr || rhsTab == nullptr) {
    printf("FAILED (table lookup)\n");
    return -1;
  }

  NdbAggregator cteAgg(srcTab);
  if (!buildCteAgg(cteAgg)) {
    printf("FAILED (cteAgg build)\n");
    return -1;
  }

  NdbQueryBuilder *qb = NdbQueryBuilder::create();

  /* Build CTE 0: scanTable -> readTuple(pk) aggregate-leaf. */
  qb->beginCteSubtree(0);
  {
    const NdbQueryTableScanOperationDef *scan = qb->scanTable(srcTab);
    const NdbQueryOperand *key[] = { qb->linkedValue(scan, "pk"), nullptr };
    NdbQueryOptions leafOpts;
    leafOpts.setMatchType(NdbQueryOptions::MatchNonNull);
    leafOpts.setAggregation(cteAgg);
    qb->readTuple(srcTab, key, &leafOpts);
  }
  qb->endCteSubtree();
  qb->defineCte(0, srcTab, cteAgg);

  /* Main: scanCte(0) INNER JOIN readTuple(oj_rhs, id = cte.grp). */
  const NdbQueryCteScanOperationDef *cteScanOp =
      qb->scanCte(0, 2, virtTab, nullptr);
  if (cteScanOp == nullptr) {
    printf("FAILED (scanCte: %s)\n", qb->getNdbError().message);
    qb->destroy();
    return -1;
  }
  const NdbQueryOperand *rhsKey[] = {
      qb->linkedValue(cteScanOp, "grp"), nullptr
  };
  NdbQueryOptions innerOpts;
  innerOpts.setMatchType(NdbQueryOptions::MatchNonNull);
  if (qb->readTuple(rhsTab, rhsKey, &innerOpts) == nullptr) {
    printf("FAILED (readTuple: %s)\n", qb->getNdbError().message);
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
  const Uint32 nOps = queryDef->getNoOfOperations();
  NdbQueryOperation *cteOp = query->getQueryOperation(nOps - 2);
  NdbQueryOperation *rhsOp = query->getQueryOperation(nOps - 1);
  NdbRecAttr *raGrp   = cteOp ? cteOp->getValue("grp")   : nullptr;
  NdbRecAttr *raTotal = cteOp ? cteOp->getValue("total") : nullptr;
  NdbRecAttr *raLabel = rhsOp ? rhsOp->getValue("label") : nullptr;

  if (trans->execute(NdbTransaction::NoCommit) != 0) {
    printf("FAILED (execute: %s)\n", trans->getNdbError().message);
    trans->close(); queryDef->destroy();
    return -1;
  }

  Uint32 rowCount = 0;
  NdbQuery::NextResultOutcome outcome;
  while ((outcome = query->nextResult(true)) == NdbQuery::NextResult_gotRow) {
    rowCount++;
    Int32 g = raGrp ? raGrp->int32_value() : -1;
    Int64 t = raTotal ? raTotal->int64_value() : -1;
    V("  row %u: grp=%d total=%lld label=%s\n",
      rowCount, g, (long long)t,
      (raLabel && raLabel->isNULL() == 0) ? raLabel->aRef() : "<NULL>");
    if (g == 2) {
      printf("FAILED (grp=2 should have been dropped by INNER JOIN)\n");
      query->close(); trans->close(); queryDef->destroy();
      return -1;
    }
  }
  if (outcome == NdbQuery::NextResult_error) {
    printf("FAILED (nextResult: %s)\n", query->getNdbError().message);
    query->close(); trans->close(); queryDef->destroy();
    return -1;
  }

  query->close();
  trans->close();
  queryDef->destroy();

  if (rowCount != 2) {
    printf("FAILED (expected 2 rows, got %u)\n", rowCount);
    return -1;
  }
  printf("OK (%u rows)\n", rowCount);
  return 0;
}

/* ------------------------------------------------------------------ */
/* Test 2 (Phase 2):                                                   */
/*   scanCte(0) LEFT JOIN readTuple(oj_rhs, id = cte.grp)              */
/*                                                                     */
/* Same shape as Test 1 but child built without setMatchType →         */
/* MatchAll (LEFT JOIN).  All 3 CTE groups must survive; grp=2 has no  */
/* matching oj_rhs row and must come back with a NULL label.           */
/*                                                                     */
/* Verifies that scanCte-driven parent rows integrate with the         */
/* existing scanFrag + lookup-child NULL-row machinery (API            */
/* NdbResultStream auto-fill path, same as Phase 1).                   */
/* ------------------------------------------------------------------ */

static int
testScanCteLeftJoin(Ndb *ndb, MYSQL * /*conn*/)
{
  printf("Test 2: scanCte LEFT JOIN readTuple ... ");
  fflush(stdout);

  NdbDictionary::Dictionary *dict = ndb->getDictionary();
  dict->invalidateTable(CTE_SRC_TABLE);
  dict->invalidateTable(CTE_VIRT_TABLE);
  dict->invalidateTable(RHS_TABLE);
  const NdbDictionary::Table *srcTab  = dict->getTable(CTE_SRC_TABLE);
  const NdbDictionary::Table *virtTab = dict->getTable(CTE_VIRT_TABLE);
  const NdbDictionary::Table *rhsTab  = dict->getTable(RHS_TABLE);
  if (srcTab == nullptr || virtTab == nullptr || rhsTab == nullptr) {
    printf("FAILED (table lookup)\n");
    return -1;
  }

  NdbAggregator cteAgg(srcTab);
  if (!buildCteAgg(cteAgg)) {
    printf("FAILED (cteAgg build)\n");
    return -1;
  }

  NdbQueryBuilder *qb = NdbQueryBuilder::create();

  qb->beginCteSubtree(0);
  {
    const NdbQueryTableScanOperationDef *scan = qb->scanTable(srcTab);
    const NdbQueryOperand *key[] = { qb->linkedValue(scan, "pk"), nullptr };
    NdbQueryOptions leafOpts;
    leafOpts.setMatchType(NdbQueryOptions::MatchNonNull);
    leafOpts.setAggregation(cteAgg);
    qb->readTuple(srcTab, key, &leafOpts);
  }
  qb->endCteSubtree();
  qb->defineCte(0, srcTab, cteAgg);

  const NdbQueryCteScanOperationDef *cteScanOp =
      qb->scanCte(0, 2, virtTab, nullptr);
  if (cteScanOp == nullptr) {
    printf("FAILED (scanCte: %s)\n", qb->getNdbError().message);
    qb->destroy();
    return -1;
  }
  const NdbQueryOperand *rhsKey[] = {
      qb->linkedValue(cteScanOp, "grp"), nullptr
  };
  /* No setMatchType → default MatchAll = LEFT JOIN. */
  if (qb->readTuple(rhsTab, rhsKey, nullptr) == nullptr) {
    printf("FAILED (readTuple: %s)\n", qb->getNdbError().message);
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
  const Uint32 nOps = queryDef->getNoOfOperations();
  NdbQueryOperation *cteOp = query->getQueryOperation(nOps - 2);
  NdbQueryOperation *rhsOp = query->getQueryOperation(nOps - 1);
  NdbRecAttr *raGrp   = cteOp ? cteOp->getValue("grp")   : nullptr;
  NdbRecAttr *raTotal = cteOp ? cteOp->getValue("total") : nullptr;
  NdbRecAttr *raLabel = rhsOp ? rhsOp->getValue("label") : nullptr;

  if (trans->execute(NdbTransaction::NoCommit) != 0) {
    printf("FAILED (execute: %s)\n", trans->getNdbError().message);
    trans->close(); queryDef->destroy();
    return -1;
  }

  Uint32 rowCount = 0;
  Uint32 grp2NullLabel = 0;
  bool seenGrp[4] = { false, false, false, false };
  NdbQuery::NextResultOutcome outcome;
  while ((outcome = query->nextResult(true)) == NdbQuery::NextResult_gotRow) {
    rowCount++;
    Int32 g = raGrp ? raGrp->int32_value() : -1;
    Int64 t = raTotal ? raTotal->int64_value() : -1;
    /* Outer-join unmatched-child detection is operation-level
     * (isRowNULL()), not column-level: readTuple has no MATCH the
     * NdbRecAttr was never populated for. */
    const bool rhsIsNull = (rhsOp == nullptr || rhsOp->isRowNULL());
    V("  row %u: grp=%d total=%lld label=%s\n",
      rowCount, g, (long long)t,
      rhsIsNull ? "<NULL>" : raLabel->aRef());
    if (g < 1 || g > 3 || seenGrp[g]) {
      printf("FAILED (unexpected grp=%d at row %u)\n", g, rowCount);
      query->close(); trans->close(); queryDef->destroy();
      return -1;
    }
    seenGrp[g] = true;
    if (g == 2 && rhsIsNull) grp2NullLabel++;
    if (g != 2 && rhsIsNull) {
      printf("FAILED (grp=%d unexpectedly had NULL rhs row)\n", g);
      query->close(); trans->close(); queryDef->destroy();
      return -1;
    }
  }
  if (outcome == NdbQuery::NextResult_error) {
    printf("FAILED (nextResult: %s)\n", query->getNdbError().message);
    query->close(); trans->close(); queryDef->destroy();
    return -1;
  }

  query->close();
  trans->close();
  queryDef->destroy();

  if (rowCount != 3) {
    printf("FAILED (expected 3 rows, got %u)\n", rowCount);
    return -1;
  }
  if (grp2NullLabel != 1) {
    printf("FAILED (expected grp=2 with NULL label, got %u)\n",
           grp2NullLabel);
    return -1;
  }
  printf("OK (%u rows, grp=2 null-padded)\n", rowCount);
  return 0;
}

/* ------------------------------------------------------------------ */
/* Test 3 (Phase 1):                                                   */
/*   scanTable(oj_rhs) LEFT JOIN lookupCte(0, grp = rhs.id)            */
/*                                                                     */
/* oj_rhs has id={1,3,5}. CTE 0 has groups {1,2,3}. Every rhs row      */
/* survives the LEFT JOIN; id=5 has no CTE match so its CTE columns    */
/* come back NULL (detected via cteOp->isRowNULL()).                   */
/* ------------------------------------------------------------------ */

static int
testMainLookupCteLeftJoin(Ndb *ndb, MYSQL * /*conn*/, Uint32 batchSize)
{
  printf("Test %s: scanTable LEFT JOIN lookupCte%s ... ",
         batchSize == 1 ? "4" : "3",
         batchSize == 1 ? " (batchSize=1)" : "");
  fflush(stdout);

  NdbDictionary::Dictionary *dict = ndb->getDictionary();
  dict->invalidateTable(CTE_SRC_TABLE);
  dict->invalidateTable(CTE_VIRT_TABLE);
  dict->invalidateTable(RHS_TABLE);
  const NdbDictionary::Table *srcTab  = dict->getTable(CTE_SRC_TABLE);
  const NdbDictionary::Table *virtTab = dict->getTable(CTE_VIRT_TABLE);
  const NdbDictionary::Table *rhsTab  = dict->getTable(RHS_TABLE);
  if (srcTab == nullptr || virtTab == nullptr || rhsTab == nullptr) {
    printf("FAILED (table lookup)\n");
    return -1;
  }

  NdbAggregator cteAgg(srcTab);
  if (!buildCteAgg(cteAgg)) {
    printf("FAILED (cteAgg build)\n");
    return -1;
  }

  NdbQueryBuilder *qb = NdbQueryBuilder::create();

  qb->beginCteSubtree(0);
  {
    const NdbQueryTableScanOperationDef *scan = qb->scanTable(srcTab);
    const NdbQueryOperand *key[] = { qb->linkedValue(scan, "pk"), nullptr };
    NdbQueryOptions leafOpts;
    leafOpts.setMatchType(NdbQueryOptions::MatchNonNull);
    leafOpts.setAggregation(cteAgg);
    qb->readTuple(srcTab, key, &leafOpts);
  }
  qb->endCteSubtree();
  qb->defineCte(0, srcTab, cteAgg);

  /* Main: scanTable(oj_rhs) LEFT JOIN lookupCte(0, id). */
  const NdbQueryTableScanOperationDef *mainScan = qb->scanTable(rhsTab);
  if (mainScan == nullptr) {
    printf("FAILED (scanTable: %s)\n", qb->getNdbError().message);
    qb->destroy();
    return -1;
  }
  const NdbQueryOperand *cteKey[] = {
      qb->linkedValue(mainScan, "id"), nullptr
  };
  /* No setMatchType → default MatchAll (LEFT JOIN). */
  if (qb->lookupCte(0, 2, virtTab, cteKey, nullptr) == nullptr) {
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
  NdbQuery *query = trans->createQuery(queryDef);
  const Uint32 nOps = queryDef->getNoOfOperations();
  NdbQueryOperation *mainOp = query->getQueryOperation(nOps - 2);
  NdbQueryOperation *cteOp  = query->getQueryOperation(nOps - 1);
  NdbRecAttr *raId    = mainOp ? mainOp->getValue("id")    : nullptr;
  NdbRecAttr *raGrp   = cteOp  ? cteOp->getValue("grp")    : nullptr;
  NdbRecAttr *raTotal = cteOp  ? cteOp->getValue("total")  : nullptr;

  if (batchSize > 0 && mainOp->setBatchSize(batchSize) != 0) {
    printf("FAILED (setBatchSize: %s)\n", query->getNdbError().message);
    trans->close(); queryDef->destroy();
    return -1;
  }

  if (trans->execute(NdbTransaction::NoCommit) != 0) {
    printf("FAILED (execute: %s)\n", trans->getNdbError().message);
    trans->close(); queryDef->destroy();
    return -1;
  }

  Uint32 rowCount = 0;
  Uint32 id5NullCte = 0;
  bool seenId[6] = { false, false, false, false, false, false };
  NdbQuery::NextResultOutcome outcome;
  while ((outcome = query->nextResult(true)) == NdbQuery::NextResult_gotRow) {
    rowCount++;
    Int32 i = raId ? raId->int32_value() : -1;
    const bool cteIsNull = (cteOp == nullptr || cteOp->isRowNULL());
    Int32 g = (!cteIsNull && raGrp)   ? raGrp->int32_value()   : -1;
    Int64 t = (!cteIsNull && raTotal) ? raTotal->int64_value() : -1;
    V("  row %u: id=%d cte=%s grp=%d total=%lld\n",
      rowCount, i, cteIsNull ? "<NULL>" : "", g, (long long)t);
    if (i < 1 || i > 5 || seenId[i]) {
      printf("FAILED (unexpected id=%d at row %u)\n", i, rowCount);
      query->close(); trans->close(); queryDef->destroy();
      return -1;
    }
    seenId[i] = true;
    if (i == 5 && cteIsNull) id5NullCte++;
    if (i != 5 && cteIsNull) {
      printf("FAILED (id=%d unexpectedly had NULL cte row)\n", i);
      query->close(); trans->close(); queryDef->destroy();
      return -1;
    }
  }
  if (outcome == NdbQuery::NextResult_error) {
    printf("FAILED (nextResult: %s)\n", query->getNdbError().message);
    query->close(); trans->close(); queryDef->destroy();
    return -1;
  }

  query->close();
  trans->close();
  queryDef->destroy();

  if (rowCount != 3) {
    printf("FAILED (expected 3 rows, got %u)\n", rowCount);
    return -1;
  }
  if (id5NullCte != 1) {
    printf("FAILED (expected id=5 with NULL cte row, got %u)\n", id5NullCte);
    return -1;
  }
  printf("OK (%u rows, id=5 null-padded)\n", rowCount);
  return 0;
}

static int
testMainLookupCteLeftJoinDefaultBatch(Ndb *ndb, MYSQL *conn)
{
  return testMainLookupCteLeftJoin(ndb, conn, 0);
}

static int
testMainLookupCteLeftJoinSmallBatch(Ndb *ndb, MYSQL *conn)
{
  return testMainLookupCteLeftJoin(ndb, conn, 1);
}

/* ------------------------------------------------------------------ */
/* Test 5 (Phase 5 — CTE-subtree agg-feed NULL injection):             */
/*   WITH cte0 AS (SELECT grp, SUM(val) FROM oj_cte_src GROUP BY grp)  */
/*   SELECT COUNT(*), SUM(cte0.total)                                  */
/*     FROM oj_rhs LEFT JOIN cte0 ON cte0.grp = oj_rhs.id;             */
/*                                                                     */
/* scalar main aggregation — no GROUP BY.                              */
/* oj_rhs: id={1,3,5}; cte0 groups={1,2,3}.                            */
/*   id=1 → cte0.total=30,  contributes count=1, sum=30                */
/*   id=3 → cte0.total=50,  contributes count=1, sum=50                */
/*   id=5 → no match — LEFT JOIN must inject NULL row:                 */
/*                          contributes count=1, sum=0 (NULL ignored)  */
/*                                                                     */
/* Expected with fix:        COUNT=3, SUM=80.                          */
/* Without fix (regression): COUNT=2, SUM=80 (id=5 silently dropped).  */
/*                                                                     */
/* COUNT(*) is built via LoadUint64(1) → register 0 = constant 1       */
/* which never NULLs even on an outer-join null row — same trick as    */
/* testOuterJoinAggNdbApi's scalar-count tests.                        */
/* ------------------------------------------------------------------ */

static int
testCteSubtreeLeftJoinAggFeed(Ndb *ndb, MYSQL * /*conn*/)
{
  printf("Test 5: CTE subtree LEFT JOIN agg-feed ... ");
  fflush(stdout);

  NdbDictionary::Dictionary *dict = ndb->getDictionary();
  dict->invalidateTable(CTE_SRC_TABLE);
  dict->invalidateTable(CTE_VIRT_TABLE);
  dict->invalidateTable(RHS_TABLE);
  const NdbDictionary::Table *srcTab  = dict->getTable(CTE_SRC_TABLE);
  const NdbDictionary::Table *virtTab = dict->getTable(CTE_VIRT_TABLE);
  const NdbDictionary::Table *rhsTab  = dict->getTable(RHS_TABLE);
  if (srcTab == nullptr || virtTab == nullptr || rhsTab == nullptr) {
    printf("FAILED (table lookup)\n");
    return -1;
  }

  /* CTE 0: GROUP BY grp, SUM(val) → {(1,30),(2,70),(3,50)} */
  NdbAggregator cteAgg(srcTab);
  if (!buildCteAgg(cteAgg)) {
    printf("FAILED (cteAgg build)\n");
    return -1;
  }

  /* Main scalar aggregator over virtTab:
   *   LoadUint64(1, 0)         → reg 0 = constant 1 (survives NULL rows)
   *   LoadLinkedColumn(1, 1)   → reg 1 = cte0.total (NULL when unmatched)
   *   Count(0, 0)              → agg[0] = COUNT(*)
   *   Sum(1, 1)                → agg[1] = SUM(cte0.total)
   */
  const NdbDictionary::Column *totalCol = virtTab->getColumn("total");
  NdbAggregator mainAgg(virtTab);
  if (!mainAgg.LoadUint64(1, 0) ||
      !mainAgg.LoadLinkedColumn(1, 1, totalCol) ||
      !mainAgg.Count(0, 0) ||
      !mainAgg.Sum(1, 1) ||
      !mainAgg.Finalize()) {
    printf("FAILED (mainAgg: %s)\n", mainAgg.GetError().err_msg_);
    return -1;
  }

  NdbQueryBuilder *qb = NdbQueryBuilder::create();

  /* CTE 0 subtree */
  qb->beginCteSubtree(0);
  {
    const NdbQueryTableScanOperationDef *scan = qb->scanTable(srcTab);
    const NdbQueryOperand *key[] = { qb->linkedValue(scan, "pk"), nullptr };
    NdbQueryOptions leafOpts;
    leafOpts.setMatchType(NdbQueryOptions::MatchNonNull);
    leafOpts.setAggregation(cteAgg);
    qb->readTuple(srcTab, key, &leafOpts);
  }
  qb->endCteSubtree();
  qb->defineCte(0, srcTab, cteAgg);

  /* Main: scanTable(oj_rhs) LEFT JOIN lookupCte(0, grp=id) + mainAgg. */
  const NdbQueryTableScanOperationDef *mainScan = qb->scanTable(rhsTab);
  if (mainScan == nullptr) {
    printf("FAILED (scanTable: %s)\n", qb->getNdbError().message);
    qb->destroy();
    return -1;
  }
  const NdbQueryOperand *cteKey[] = {
      qb->linkedValue(mainScan, "id"), nullptr
  };
  NdbQueryOptions cteLookupOpts;
  /* No setMatchType → MatchAll (LEFT JOIN). */
  cteLookupOpts.setAggregation(mainAgg);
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
  NdbQuery *query = trans->createQuery(queryDef);
  if (trans->execute(NdbTransaction::NoCommit) != 0) {
    printf("FAILED (execute: %s)\n", trans->getNdbError().message);
    trans->close(); queryDef->destroy();
    return -1;
  }

  NdbQuery::NextResultOutcome outcome;
  while ((outcome = query->nextResult(true)) == NdbQuery::NextResult_gotRow) {}
  if (outcome == NdbQuery::NextResult_error) {
    printf("FAILED (nextResult: %s)\n", query->getNdbError().message);
    query->close(); trans->close(); queryDef->destroy();
    return -1;
  }

  NdbAggregator *resultAgg = query->getAggregator();
  if (resultAgg == nullptr) {
    printf("FAILED (getAggregator)\n");
    query->close(); trans->close(); queryDef->destroy();
    return -1;
  }
  NdbAggregator::ResultRecord rec = resultAgg->FetchResultRecord();
  if (rec.end()) {
    printf("FAILED (no result rows)\n");
    query->close(); trans->close(); queryDef->destroy();
    return -1;
  }
  Int64 count = rec.FetchAggregationResult().data_int64();
  Int64 sum = rec.FetchAggregationResult().data_int64();

  query->close();
  trans->close();
  queryDef->destroy();

  V("  count=%lld sum=%lld\n", (long long)count, (long long)sum);

  if (count == 3 && sum == 80) {
    printf("OK (COUNT=%lld, SUM=%lld)\n", (long long)count, (long long)sum);
    return 0;
  }
  printf("FAILED (expected COUNT=3 SUM=80, got COUNT=%lld SUM=%lld)\n",
         (long long)count, (long long)sum);
  return -1;
}

/* ------------------------------------------------------------------ */
/* Test 6 (Phase E.1K kernel CTE virt-col linked-attr support):        */
/*   scanCte(0) INNER JOIN readTuple(oj_rhs, id=grp)                   */
/*     + main aggregator on the child leaf,                            */
/*       GROUP BY <CTE.grp>, SUM(<CTE.total>).                         */
/*                                                                     */
/* Drives the same kernel path as the deferred ronsql_cte_scan.test    */
/* block reinstated in Phase E.1K: a CTE_SCAN parent feeds CTE virt-   */
/* column values via DBSPJ's appendFromParent (Path 2) into the main   */
/* aggregator's linked-attr buffer.  Without the inline-type encoding  */
/* this fails with ZINVALID_SCHEMA_VERSION (1227) at initGBTypes.      */
/*                                                                     */
/* Expected: 2 groups (grp=1 → SUM=30, grp=3 → SUM=50);                */
/* grp=2 is dropped by the INNER JOIN.                                 */
/* ------------------------------------------------------------------ */

static int
testScanCteParentMainAgg(Ndb *ndb, MYSQL * /*conn*/)
{
  printf("Test 6: scanCte parent + main agg ... ");
  fflush(stdout);

  NdbDictionary::Dictionary *dict = ndb->getDictionary();
  dict->invalidateTable(CTE_SRC_TABLE);
  dict->invalidateTable(CTE_VIRT_TABLE);
  dict->invalidateTable(RHS_TABLE);
  const NdbDictionary::Table *srcTab  = dict->getTable(CTE_SRC_TABLE);
  const NdbDictionary::Table *virtTab = dict->getTable(CTE_VIRT_TABLE);
  const NdbDictionary::Table *rhsTab  = dict->getTable(RHS_TABLE);
  if (srcTab == nullptr || virtTab == nullptr || rhsTab == nullptr) {
    printf("FAILED (table lookup)\n");
    return -1;
  }

  /* CTE 0: GROUP BY grp, SUM(val) → {(1,30),(2,70),(3,50)} */
  NdbAggregator cteAgg(srcTab);
  if (!buildCteAgg(cteAgg)) {
    printf("FAILED (cteAgg build)\n");
    return -1;
  }

  /* Main aggregator on the rhs leaf:
   *   GroupByLinked(pos=0, virt.grp) → grouping key linked from the CTE
   *                                    parent at position 0
   *   LoadLinkedColumn(pos=1, reg=0) → reg 0 = cte.total (virt position 1)
   *   Sum(reg=0, agg=0)              → agg[0] = SUM(cte.total)
   */
  const NdbDictionary::Column *grpCol   = virtTab->getColumn("grp");
  const NdbDictionary::Column *totalCol = virtTab->getColumn("total");
  NdbAggregator mainAgg(rhsTab);
  if (!mainAgg.GroupByLinked(0, grpCol) ||
      !mainAgg.LoadLinkedColumn(1, 0, totalCol) ||
      !mainAgg.Sum(0, 0) ||
      !mainAgg.Finalize()) {
    printf("FAILED (mainAgg: %s)\n", mainAgg.GetError().err_msg_);
    return -1;
  }

  NdbQueryBuilder *qb = NdbQueryBuilder::create();

  /* Build CTE 0: scanTable -> readTuple(pk) aggregate-leaf. */
  qb->beginCteSubtree(0);
  {
    const NdbQueryTableScanOperationDef *scan = qb->scanTable(srcTab);
    const NdbQueryOperand *key[] = { qb->linkedValue(scan, "pk"), nullptr };
    NdbQueryOptions leafOpts;
    leafOpts.setMatchType(NdbQueryOptions::MatchNonNull);
    leafOpts.setAggregation(cteAgg);
    qb->readTuple(srcTab, key, &leafOpts);
  }
  qb->endCteSubtree();
  qb->defineCte(0, srcTab, cteAgg);

  /* Main: scanCte(0) INNER JOIN readTuple(oj_rhs, id = cte.grp)
   * with the main aggregator attached to the leaf. */
  const NdbQueryCteScanOperationDef *cteScanOp =
      qb->scanCte(0, 2, virtTab, nullptr);
  if (cteScanOp == nullptr) {
    printf("FAILED (scanCte: %s)\n", qb->getNdbError().message);
    qb->destroy();
    return -1;
  }
  const NdbQueryOperand *rhsKey[] = {
      qb->linkedValue(cteScanOp, "grp"), nullptr
  };
  /* Linked projections from the CTE parent that the main aggregator
   * needs in its linked-attr buffer.  Order MUST match the position
   * args of GroupByLinked / LoadLinkedColumn (grp at 0, total at 1). */
  const NdbLinkedOperand *grpLink   = qb->linkedValue(cteScanOp, "grp");
  const NdbLinkedOperand *totalLink = qb->linkedValue(cteScanOp, "total");
  if (grpLink == nullptr || totalLink == nullptr) {
    printf("FAILED (linkedValue: %s)\n", qb->getNdbError().message);
    qb->destroy();
    return -1;
  }
  NdbQueryOptions innerOpts;
  innerOpts.setMatchType(NdbQueryOptions::MatchNonNull);
  innerOpts.setAggregation(mainAgg);
  innerOpts.addLinkedProjection(grpLink);
  innerOpts.addLinkedProjection(totalLink);
  if (qb->readTuple(rhsTab, rhsKey, &innerOpts) == nullptr) {
    printf("FAILED (readTuple: %s)\n", qb->getNdbError().message);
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
    trans->close(); queryDef->destroy();
    return -1;
  }

  NdbQuery::NextResultOutcome outcome;
  while ((outcome = query->nextResult(true)) == NdbQuery::NextResult_gotRow) {}
  if (outcome == NdbQuery::NextResult_error) {
    printf("FAILED (nextResult: %s)\n", query->getNdbError().message);
    query->close(); trans->close(); queryDef->destroy();
    return -1;
  }

  NdbAggregator *resultAgg = query->getAggregator();
  if (resultAgg == nullptr) {
    printf("FAILED (getAggregator)\n");
    query->close(); trans->close(); queryDef->destroy();
    return -1;
  }

  Uint32 numGroups = 0;
  Int64 sumGrp1 = -1, sumGrp3 = -1;
  bool sawGrp2 = false;
  NdbAggregator::ResultRecord rec = resultAgg->FetchResultRecord();
  for (; !rec.end(); rec = resultAgg->FetchResultRecord()) {
    Int32 grp = rec.FetchGroupbyColumn().data_int32();
    Int64 sum = rec.FetchAggregationResult().data_int64();
    V("  group: grp=%d sum=%lld\n", grp, (long long)sum);
    if (grp == 1) sumGrp1 = sum;
    else if (grp == 2) sawGrp2 = true;
    else if (grp == 3) sumGrp3 = sum;
    numGroups++;
  }

  query->close();
  trans->close();
  queryDef->destroy();

  if (sawGrp2) {
    printf("FAILED (grp=2 should have been dropped by INNER JOIN)\n");
    return -1;
  }
  if (numGroups != 2 || sumGrp1 != 30 || sumGrp3 != 50) {
    printf("FAILED (expected 2 groups grp1=30 grp3=50, got %u groups "
           "grp1=%lld grp3=%lld)\n",
           numGroups, (long long)sumGrp1, (long long)sumGrp3);
    return -1;
  }
  printf("OK (%u groups: grp1=%lld grp3=%lld)\n",
         numGroups, (long long)sumGrp1, (long long)sumGrp3);
  return 0;
}

/* ------------------------------------------------------------------ */
/* Test 7 (RONDB-1120 LK-2, node_failure_test_plan.md section 5.2):    */
/*   WITH cte0 AS (SELECT grp, SUM(val) FROM oj_cte_src GROUP BY grp)  */
/*   SELECT COUNT(*), SUM(cte0.total)                                  */
/*     FROM oj_rhs_nk LEFT JOIN cte0 ON cte0.grp = oj_rhs_nk.grp_ref;  */
/*                                                                     */
/* oj_rhs_nk: (1,1),(2,NULL),(3,3),(4,7); cte0 groups={1,2,3}.          */
/*   id=1 → total=30, id=3 → total=50: count 2, sum 80                 */
/*   id=2 → NULL key: DBSPJ skips the probe and injects the NULL row   */
/*          through JOIN_AGG_NULL_ROW_REQ                              */
/*   id=4 → miss: the CTE_LOOKUP_REF arm injects the NULL row          */
/* Control: COUNT=4, SUM=80.                                           */
/*                                                                     */
/* With error insert 5132 on every data node the first injection each  */
/* node sees is answered JOIN_AGG_NULL_ROW_REF 1253.  DBSPJ must retire */
/* that reply (execJOIN_AGG_NULL_ROW_REF, 84f15ad6454) so the request  */
/* completes: the query fails with 1253 instead of hanging, the        */
/* join-agg pools are clean, and the control query succeeds again.     */
/* ------------------------------------------------------------------ */

/* 0 = result in count / sum, 1 = the query failed with *errorCode,
 * -1 = harness error. */
static int
runNullKeyLeftJoinAgg(Ndb *ndb, Int64 &count, Int64 &sum, Uint32 &errorCode)
{
  errorCode = 0;
  NdbDictionary::Dictionary *dict = ndb->getDictionary();
  dict->invalidateTable(CTE_SRC_TABLE);
  dict->invalidateTable(CTE_VIRT_TABLE);
  dict->invalidateTable(RHS_NK_TABLE);
  const NdbDictionary::Table *srcTab  = dict->getTable(CTE_SRC_TABLE);
  const NdbDictionary::Table *virtTab = dict->getTable(CTE_VIRT_TABLE);
  const NdbDictionary::Table *rhsTab  = dict->getTable(RHS_NK_TABLE);
  if (srcTab == nullptr || virtTab == nullptr || rhsTab == nullptr) {
    fprintf(stderr, "Test 7: table lookup failed\n");
    return -1;
  }

  NdbAggregator cteAgg(srcTab);
  if (!buildCteAgg(cteAgg)) {
    fprintf(stderr, "Test 7: cteAgg build failed\n");
    return -1;
  }
  const NdbDictionary::Column *totalCol = virtTab->getColumn("total");
  NdbAggregator mainAgg(virtTab);
  if (!mainAgg.LoadUint64(1, 0) ||
      !mainAgg.LoadLinkedColumn(1, 1, totalCol) ||
      !mainAgg.Count(0, 0) ||
      !mainAgg.Sum(1, 1) ||
      !mainAgg.Finalize()) {
    fprintf(stderr, "Test 7: mainAgg: %s\n", mainAgg.GetError().err_msg_);
    return -1;
  }

  NdbQueryBuilder *qb = NdbQueryBuilder::create();
  qb->beginCteSubtree(0);
  {
    const NdbQueryTableScanOperationDef *scan = qb->scanTable(srcTab);
    const NdbQueryOperand *key[] = { qb->linkedValue(scan, "pk"), nullptr };
    NdbQueryOptions leafOpts;
    leafOpts.setMatchType(NdbQueryOptions::MatchNonNull);
    leafOpts.setAggregation(cteAgg);
    qb->readTuple(srcTab, key, &leafOpts);
  }
  qb->endCteSubtree();
  qb->defineCte(0, srcTab, cteAgg);

  const NdbQueryTableScanOperationDef *mainScan = qb->scanTable(rhsTab);
  if (mainScan == nullptr) {
    fprintf(stderr, "Test 7: scanTable: %s\n", qb->getNdbError().message);
    qb->destroy();
    return -1;
  }
  const NdbQueryOperand *cteKey[] = {
      qb->linkedValue(mainScan, "grp_ref"), nullptr
  };
  NdbQueryOptions cteLookupOpts;   /* MatchAll: LEFT JOIN */
  cteLookupOpts.setAggregation(mainAgg);
  if (qb->lookupCte(0, 2, virtTab, cteKey, &cteLookupOpts) == nullptr) {
    fprintf(stderr, "Test 7: lookupCte: %s\n", qb->getNdbError().message);
    qb->destroy();
    return -1;
  }
  const NdbQueryDef *queryDef = qb->prepare(ndb);
  if (queryDef == nullptr) {
    fprintf(stderr, "Test 7: prepare: %s\n", qb->getNdbError().message);
    qb->destroy();
    return -1;
  }
  qb->destroy();

  NdbTransaction *trans = ndb->startTransaction();
  NdbQuery *query = trans->createQuery(queryDef);
  int rc = 0;
  if (trans->execute(NdbTransaction::NoCommit) != 0) {
    errorCode = trans->getNdbError().code;
    V("  execute failed: %u %s\n", errorCode, trans->getNdbError().message);
    rc = 1;
  } else {
    NdbQuery::NextResultOutcome outcome;
    while ((outcome = query->nextResult(true)) ==
           NdbQuery::NextResult_gotRow) {}
    if (outcome == NdbQuery::NextResult_error) {
      errorCode = query->getNdbError().code;
      V("  nextResult failed: %u %s\n", errorCode,
        query->getNdbError().message);
      rc = 1;
    } else {
      NdbAggregator *resultAgg = query->getAggregator();
      if (resultAgg == nullptr) {
        fprintf(stderr, "Test 7: no aggregator on the query\n");
        rc = -1;
      } else {
        NdbAggregator::ResultRecord rec = resultAgg->FetchResultRecord();
        if (rec.end()) {
          fprintf(stderr, "Test 7: no aggregation result\n");
          rc = -1;
        } else {
          count = rec.FetchAggregationResult().data_int64();
          sum = rec.FetchAggregationResult().data_int64();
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
testNullRowRefAbort(Ndb *ndb, MYSQL * /*conn*/)
{
  printf("Test 7: LK-2 NULL_ROW_REQ refused (5132) ... ");
  fflush(stdout);
  NdbRestarter restarter(g_connectString);
  Int64 count = 0, sum = 0;
  Uint32 code = 0;

  int rc = runNullKeyLeftJoinAgg(ndb, count, sum, code);
  if (rc != 0 || count != 4 || sum != 80) {
    printf("FAILED (control: rc=%d error=%u COUNT=%lld SUM=%lld, expected "
           "COUNT=4 SUM=80)\n", rc, code, (long long)count, (long long)sum);
    return -1;
  }

  /* Every node refuses its first injection; the query dies on the first
   * REF, so clear the nodes that never fired before the re-run. */
  if (restarter.insertErrorInAllNodes(5132) != 0) {
    printf("FAILED (insertErrorInAllNodes 5132)\n");
    return -1;
  }
  rc = runNullKeyLeftJoinAgg(ndb, count, sum, code);
  const bool cleared = restarter.insertErrorInAllNodes(0) == 0;
  if (rc != 1 || code != ZJOIN_AGG_INTERPRETER_ERROR) {
    printf("FAILED (expected the query to fail with %u, got rc=%d error=%u "
           "COUNT=%lld SUM=%lld)\n",
           ZJOIN_AGG_INTERPRETER_ERROR, rc, code, (long long)count,
           (long long)sum);
    return -1;
  }
  if (!cleared) {
    printf("FAILED (clearing the error insert)\n");
    return -1;
  }
  V("  the query failed with %u as expected\n", code);

  /* The refused reply was retired: nothing may survive on any node. */
  if (joinAggCheckLeaks(nullptr, restarter, "Test 7",
                        JOIN_AGG_ALL_LEAK_DUMPS,
                        NDB_ARRAY_SIZE(JOIN_AGG_ALL_LEAK_DUMPS),
                        /*settleMs=*/500, /*timeoutMs=*/30000) != 0) {
    printf("FAILED (leak check)\n");
    return -1;
  }

  rc = runNullKeyLeftJoinAgg(ndb, count, sum, code);
  if (rc != 0 || count != 4 || sum != 80) {
    printf("FAILED (re-run: rc=%d error=%u COUNT=%lld SUM=%lld)\n",
           rc, code, (long long)count, (long long)sum);
    return -1;
  }
  printf("OK (error %u once, then COUNT=%lld SUM=%lld)\n",
         ZJOIN_AGG_INTERPRETER_ERROR, (long long)count, (long long)sum);
  return 0;
}

/* ------------------------------------------------------------------ */
/* Tests 8-10 (RONDB-1124, cte_lookup_batch_plan.md): batched CTE      */
/* lookups as the aggregation leaf.                                    */
/*                                                                     */
/*   WITH cte0 AS (SELECT grp, SUM(val) AS total                       */
/*                 FROM oj_bt_src GROUP BY grp)                        */
/*   SELECT [p.cls,] COUNT(*), COUNT(c.total), SUM(c.total)            */
/*     FROM oj_bt_parent p [LEFT] JOIN cte0 c ON c.grp = p.ref         */
/*     [GROUP BY p.cls];                                               */
/*                                                                     */
/* The CTE lookup is the leaf of the main aggregation, so DBSPJ        */
/* batches its probes per owner node; the owner feeds the hits and,    */
/* for the LEFT JOIN, the NULL rows of the misses.  p.cls in the       */
/* GROUP BY is a parent column of the lookup (linked projection at     */
/* position 0), so every key of a batch carries its own AttrInfo; the  */
/* CTE columns follow it (grp, total).  The NULL row of a miss must    */
/* carry p.cls too: class 7, which never matches, is a group of the    */
/* LEFT JOIN with COUNT(c.total) = 0 and SUM NULL, and absent from the */
/* INNER JOIN.  The root scan reads 64 rows per batch, so the 3000     */
/* parent rows take several root batches.                              */
/* ------------------------------------------------------------------ */

/* 0 = result in res, -1 = FAILED printed. */
static int
runBatchLeafQuery(Ndb *ndb, bool leftJoin, bool groupByParent,
                  BtResult res[BT_CLASSES])
{
  btClear(res);
  NdbDictionary::Dictionary *dict = ndb->getDictionary();
  dict->invalidateTable(BT_SRC_TABLE);
  dict->invalidateTable(BT_VIRT_TABLE);
  dict->invalidateTable(BT_PARENT_TABLE);
  const NdbDictionary::Table *srcTab    = dict->getTable(BT_SRC_TABLE);
  const NdbDictionary::Table *virtTab   = dict->getTable(BT_VIRT_TABLE);
  const NdbDictionary::Table *parentTab = dict->getTable(BT_PARENT_TABLE);
  if (srcTab == nullptr || virtTab == nullptr || parentTab == nullptr) {
    printf("FAILED (table lookup)\n");
    return -1;
  }

  NdbAggregator cteAgg(srcTab);
  if (!buildCteAgg(cteAgg)) {
    printf("FAILED (cteAgg build)\n");
    return -1;
  }

  /* Main aggregation on the CTE lookup leaf:
   *   [GroupByLinked(0, p.cls)]       parent column, linked position 0
   *   LoadUint64(1, reg 0)            constant 1: COUNT(*) counts NULL rows
   *   LoadLinkedColumn(total, reg 1)  c.total, NULL in a NULL row
   *   Count(agg 0, reg 0)             COUNT(*)
   *   Count(agg 1, reg 1)             COUNT(c.total)
   *   Sum(agg 2, reg 1)               SUM(c.total) */
  const NdbDictionary::Column *totalCol = virtTab->getColumn("total");
  const NdbDictionary::Column *clsCol = parentTab->getColumn("cls");
  const Uint32 totalPos = groupByParent ? 2 : 1;
  NdbAggregator mainAgg(virtTab);
  if ((groupByParent && !mainAgg.GroupByLinked(0, clsCol)) ||
      !mainAgg.LoadUint64(1, 0) ||
      !mainAgg.LoadLinkedColumn(totalPos, 1, totalCol) ||
      !mainAgg.Count(0, 0) ||
      !mainAgg.Count(1, 1) ||
      !mainAgg.Sum(2, 1) ||
      !mainAgg.Finalize()) {
    printf("FAILED (mainAgg: %s)\n", mainAgg.GetError().err_msg_);
    return -1;
  }

  NdbQueryBuilder *qb = NdbQueryBuilder::create();
  qb->beginCteSubtree(0);
  {
    const NdbQueryTableScanOperationDef *scan = qb->scanTable(srcTab);
    const NdbQueryOperand *key[] = { qb->linkedValue(scan, "pk"), nullptr };
    NdbQueryOptions leafOpts;
    leafOpts.setMatchType(NdbQueryOptions::MatchNonNull);
    leafOpts.setAggregation(cteAgg);
    qb->readTuple(srcTab, key, &leafOpts);
  }
  qb->endCteSubtree();
  qb->defineCte(0, srcTab, cteAgg);

  const NdbQueryTableScanOperationDef *mainScan = qb->scanTable(parentTab);
  if (mainScan == nullptr) {
    printf("FAILED (scanTable: %s)\n", qb->getNdbError().message);
    qb->destroy();
    return -1;
  }
  const NdbQueryOperand *cteKey[] = {
      qb->linkedValue(mainScan, "ref"), nullptr
  };
  NdbQueryOptions cteLookupOpts;
  if (!leftJoin) {
    cteLookupOpts.setMatchType(NdbQueryOptions::MatchNonNull);
  }
  cteLookupOpts.setAggregation(mainAgg);
  if (groupByParent) {
    const NdbLinkedOperand *clsLink = qb->linkedValue(mainScan, "cls");
    if (clsLink == nullptr) {
      printf("FAILED (linkedValue cls: %s)\n", qb->getNdbError().message);
      qb->destroy();
      return -1;
    }
    cteLookupOpts.addLinkedProjection(clsLink);
  }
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
  NdbQuery *query = trans->createQuery(queryDef);
  const Uint32 nOps = queryDef->getNoOfOperations();
  NdbQueryOperation *rootOp = query->getQueryOperation(nOps - 2);
  if (rootOp == nullptr || rootOp->setBatchSize(BT_ROOT_BATCH) != 0) {
    printf("FAILED (setBatchSize: %s)\n", query->getNdbError().message);
    trans->close(); queryDef->destroy();
    return -1;
  }
  if (trans->execute(NdbTransaction::NoCommit) != 0) {
    printf("FAILED (execute: %s)\n", trans->getNdbError().message);
    trans->close(); queryDef->destroy();
    return -1;
  }
  NdbQuery::NextResultOutcome outcome;
  while ((outcome = query->nextResult(true)) == NdbQuery::NextResult_gotRow) {}
  if (outcome == NdbQuery::NextResult_error) {
    printf("FAILED (nextResult: %d %s)\n", query->getNdbError().code,
           query->getNdbError().message);
    query->close(); trans->close(); queryDef->destroy();
    return -1;
  }
  NdbAggregator *resultAgg = query->getAggregator();
  if (resultAgg == nullptr) {
    printf("FAILED (getAggregator)\n");
    query->close(); trans->close(); queryDef->destroy();
    return -1;
  }
  int rc = 0;
  for (NdbAggregator::ResultRecord rec = resultAgg->FetchResultRecord();
       !rec.end(); rec = resultAgg->FetchResultRecord()) {
    Uint32 cls = 0;
    if (groupByParent) {
      const Int32 c = rec.FetchGroupbyColumn().data_int32();
      if (c < 0 || c >= Int32(BT_CLASSES) || res[c].seen) {
        printf("FAILED (unexpected group cls=%d)\n", c);
        rc = -1;
        break;
      }
      cls = Uint32(c);
    }
    BtResult &r = res[cls];
    r.seen = true;
    r.rows = rec.FetchAggregationResult().data_int64();
    r.hits = rec.FetchAggregationResult().data_int64();
    NdbAggregator::Result sumRes = rec.FetchAggregationResult();
    r.sumNull = sumRes.is_null();
    r.sum = r.sumNull ? 0 : sumRes.data_int64();
    V("  cls=%u COUNT(*)=%lld COUNT(total)=%lld SUM=%lld%s\n", cls,
      (long long)r.rows, (long long)r.hits, (long long)r.sum,
      r.sumNull ? " (NULL)" : "");
  }
  query->close();
  trans->close();
  queryDef->destroy();
  return rc;
}

/* The CTE lookup in a CTE body, feeding that CTE:
 *   WITH cte0 AS (...),
 *        cte1 AS (SELECT p.cls, SUM(c.total) AS s
 *                 FROM oj_bt_parent p [LEFT] JOIN cte0 c ON c.grp = p.ref
 *                 GROUP BY p.cls)
 *   SELECT cls, s FROM cte1;
 * The body's parent scan drives the lookup; the lookup is CTE 1's
 * aggregation leaf. */
static int
runBatchCteBodyQuery(Ndb *ndb, bool leftJoin, BtResult res[BT_CLASSES])
{
  btClear(res);
  NdbDictionary::Dictionary *dict = ndb->getDictionary();
  dict->invalidateTable(BT_SRC_TABLE);
  dict->invalidateTable(BT_VIRT_TABLE);
  dict->invalidateTable(BT_PARENT_TABLE);
  dict->invalidateTable(BT_CTE1_VIRT_TABLE);
  const NdbDictionary::Table *srcTab    = dict->getTable(BT_SRC_TABLE);
  const NdbDictionary::Table *virtTab   = dict->getTable(BT_VIRT_TABLE);
  const NdbDictionary::Table *parentTab = dict->getTable(BT_PARENT_TABLE);
  const NdbDictionary::Table *cte1Tab   = dict->getTable(BT_CTE1_VIRT_TABLE);
  if (srcTab == nullptr || virtTab == nullptr || parentTab == nullptr ||
      cte1Tab == nullptr) {
    printf("FAILED (table lookup)\n");
    return -1;
  }

  NdbAggregator cteAgg(srcTab);
  if (!buildCteAgg(cteAgg)) {
    printf("FAILED (cteAgg build)\n");
    return -1;
  }
  /* CTE 1: GROUP BY p.cls (linked position 0), SUM(c.total) (CTE 0's
   * total after grp, position 2). */
  NdbAggregator cte1Agg(virtTab);
  if (!cte1Agg.GroupByLinked(0, parentTab->getColumn("cls")) ||
      !cte1Agg.LoadLinkedColumn(2, 0, virtTab->getColumn("total")) ||
      !cte1Agg.Sum(0, 0) ||
      !cte1Agg.Finalize()) {
    printf("FAILED (cte1Agg: %s)\n", cte1Agg.GetError().err_msg_);
    return -1;
  }

  NdbQueryBuilder *qb = NdbQueryBuilder::create();
  qb->beginCteSubtree(0);
  {
    const NdbQueryTableScanOperationDef *scan = qb->scanTable(srcTab);
    const NdbQueryOperand *key[] = { qb->linkedValue(scan, "pk"), nullptr };
    NdbQueryOptions leafOpts;
    leafOpts.setMatchType(NdbQueryOptions::MatchNonNull);
    leafOpts.setAggregation(cteAgg);
    qb->readTuple(srcTab, key, &leafOpts);
  }
  qb->endCteSubtree();
  qb->defineCte(0, srcTab, cteAgg, /*depMask=*/0);

  qb->beginCteSubtree(1);
  {
    const NdbQueryTableScanOperationDef *scan = qb->scanTable(parentTab);
    if (scan == nullptr) {
      printf("FAILED (CTE 1 scan: %s)\n", qb->getNdbError().message);
      qb->destroy();
      return -1;
    }
    const NdbQueryOperand *cte0Key[] = {
        qb->linkedValue(scan, "ref"), nullptr
    };
    NdbQueryOptions opts;
    if (!leftJoin) {
      opts.setMatchType(NdbQueryOptions::MatchNonNull);
    }
    opts.setAggregation(cte1Agg);
    opts.addLinkedProjection(qb->linkedValue(scan, "cls"));
    if (qb->lookupCte(0, 2, virtTab, cte0Key, &opts) == nullptr) {
      printf("FAILED (CTE 1 lookupCte: %s)\n", qb->getNdbError().message);
      qb->destroy();
      return -1;
    }
  }
  qb->endCteSubtree();
  if (qb->defineCte(1, virtTab, cte1Agg, /*depMask=*/1) != 0) {
    printf("FAILED (defineCte 1: %s)\n", qb->getNdbError().message);
    qb->destroy();
    return -1;
  }

  if (qb->scanCte(1, 2, cte1Tab, nullptr) == nullptr) {
    printf("FAILED (scanCte 1: %s)\n", qb->getNdbError().message);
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
  NdbQueryOperation *mainOp =
      query->getQueryOperation(queryDef->getNoOfOperations() - 1);
  NdbRecAttr *raCls = mainOp ? mainOp->getValue("cls") : nullptr;
  NdbRecAttr *raSum = mainOp ? mainOp->getValue("s") : nullptr;
  if (raCls == nullptr || raSum == nullptr) {
    printf("FAILED (getValue: %s)\n", query->getNdbError().message);
    trans->close(); queryDef->destroy();
    return -1;
  }
  if (trans->execute(NdbTransaction::NoCommit) != 0) {
    printf("FAILED (execute: %s)\n", trans->getNdbError().message);
    trans->close(); queryDef->destroy();
    return -1;
  }
  int rc = 0;
  NdbQuery::NextResultOutcome outcome;
  while ((outcome = query->nextResult(true)) == NdbQuery::NextResult_gotRow) {
    const Int32 c = raCls->int32_value();
    if (c < 0 || c >= Int32(BT_CLASSES) || res[c].seen) {
      printf("FAILED (unexpected CTE 1 row cls=%d)\n", c);
      rc = -1;
      break;
    }
    BtResult &r = res[c];
    r.seen = true;
    r.sumNull = raSum->isNULL() != 0;
    r.sum = r.sumNull ? 0 : raSum->int64_value();
    V("  cte1 cls=%d s=%lld%s\n", c, (long long)r.sum,
      r.sumNull ? " (NULL)" : "");
  }
  if (rc == 0 && outcome == NdbQuery::NextResult_error) {
    printf("FAILED (nextResult: %d %s)\n", query->getNdbError().code,
           query->getNdbError().message);
    rc = -1;
  }
  query->close();
  trans->close();
  queryDef->destroy();
  return rc;
}

/* The four leaf shapes: INNER / LEFT, without and with p.cls in the
 * GROUP BY. */
static int
runBatchLeafShapes(Ndb *ndb, const char *tag)
{
  for (Uint32 shape = 0; shape < 4; shape++) {
    const bool leftJoin = (shape & 1) != 0;
    const bool groupByParent = (shape & 2) != 0;
    BtResult exp[BT_CLASSES];
    BtResult act[BT_CLASSES];
    btExpected(leftJoin, groupByParent, exp);
    if (runBatchLeafQuery(ndb, leftJoin, groupByParent, act) != 0) {
      return -1;
    }
    char what[96];
    snprintf(what, sizeof(what), "%s %s JOIN%s", tag,
             leftJoin ? "LEFT" : "INNER",
             groupByParent ? " GROUP BY p.cls" : "");
    if (btCompare(what, exp, act, /*compareCounts=*/true) != 0) {
      return -1;
    }
  }
  return 0;
}

static int
runBatchCteBodyShapes(Ndb *ndb, const char *tag)
{
  for (Uint32 shape = 0; shape < 2; shape++) {
    const bool leftJoin = shape == 1;
    BtResult exp[BT_CLASSES];
    BtResult act[BT_CLASSES];
    btExpected(leftJoin, /*groupByParent=*/true, exp);
    if (runBatchCteBodyQuery(ndb, leftJoin, act) != 0) {
      return -1;
    }
    char what[96];
    snprintf(what, sizeof(what), "%s CTE body %s JOIN", tag,
             leftJoin ? "LEFT" : "INNER");
    if (btCompare(what, exp, act, /*compareCounts=*/false) != 0) {
      return -1;
    }
  }
  return 0;
}

static int
testBatchedCteLookupLeaf(Ndb *ndb, MYSQL * /*conn*/)
{
  printf("Test 8: batched CTE lookup as aggregation leaf ... ");
  fflush(stdout);
  if (runBatchLeafShapes(ndb, "Test 8") != 0) return -1;
  printf("OK (INNER/LEFT, with and without p.cls in GROUP BY)\n");
  return 0;
}

static int
testBatchedCteLookupCteBody(Ndb *ndb, MYSQL * /*conn*/)
{
  printf("Test 9: CTE lookup in a CTE body (per row in v1) ... ");
  fflush(stdout);
  if (runBatchCteBodyShapes(ndb, "Test 9") != 0) return -1;
  printf("OK (INNER/LEFT)\n");
  return 0;
}

static int
testBatchedCteLookupCap2(Ndb *ndb, MYSQL * /*conn*/)
{
  printf("Test 10: batched CTE lookups, 2 keys per batch (%d) ... ",
         ERR_CTE_BATCH_CAP_2);
  fflush(stdout);
  NdbRestarter restarter(g_connectString);
  if (restarter.insertErrorInAllNodes(ERR_CTE_BATCH_CAP_2) != 0) {
    printf("FAILED (insertErrorInAllNodes %d)\n", ERR_CTE_BATCH_CAP_2);
    return -1;
  }
  int rc = runBatchLeafShapes(ndb, "Test 10");
  if (rc == 0) {
    rc = runBatchCteBodyShapes(ndb, "Test 10");
  }
  if (restarter.insertErrorInAllNodes(0) != 0) {
    printf("FAILED (clearing the error insert)\n");
    return -1;
  }
  if (rc != 0) return -1;
  printf("OK\n");
  return 0;
}

/* ------------------------------------------------------------------ */
/* Tests 11-13 (RONDB-1124, cte_lookup_batch_intermediate_plan.md): a  */
/* CTE lookup in the middle of an aggregation chain, batched, with its */
/* rows coming back in the CTE_LOOKUP_CONF of each batch:              */
/*                                                                     */
/*   WITH cte0 AS (SELECT grp, SUM(val) AS total FROM oj_bt_src         */
/*                 GROUP BY grp),                                      */
/*        cte1 AS (the same)                                           */
/*   SELECT p.cls, COUNT(*), COUNT(m.total), SUM(m.total),             */
/*          COUNT(l.total), SUM(l.total)                               */
/*   FROM oj_bt_parent p                                               */
/*   [LEFT] JOIN cte0 m ON m.grp = p.ref [AND m.grp <> p.cls]          */
/*   [LEFT] JOIN cte1 l ON l.grp = p.cls (INNER) or p.ref (LEFT)       */
/*   GROUP BY p.cls;                                                   */
/*                                                                     */
/* The tree is p -> m -> l: l's parent is pinned to m and its key and  */
/* p.cls are linked from p through m's rows, as RonSQL chains two CTE  */
/* joins (offline_fs_multi).  m is the middle lookup, l the            */
/* aggregation leaf.  m's rows carry m.total to l (a linked            */
/* projection) and the probe's correlation, through which DBSPJ finds  */
/* p's row for l's key and p.cls, also for the NULL row of a LEFT      */
/* (OUTER_CHAIN) miss of m.  Keyed on p.cls the leaf always hits, so   */
/* the NULL rows of the LEFT middle show in COUNT(*); keyed on p.ref   */
/* the leaf is a LEFT JOIN that misses where m misses (its NULL row    */
/* carries m's NULL m.total).  The filter variant (Test 12) rejects    */
/* the groups with m.grp = p.cls, p.cls being a linked parent column   */
/* of m: every key of m's batches then has its own AttrInfo.  Test 13  */
/* runs both under DBSPJ error insert 17543 (2 keys per batch).        */
/* Expected results are computed from the data.                        */
/* ------------------------------------------------------------------ */

struct BtChainShape {
  bool middleLeft;    // LEFT JOIN cte0 m (OUTER_CHAIN rows)
  bool leafOnRef;     // l keyed on p.ref, LEFT; else on p.cls, INNER
  bool middleFilter;  // AND m.grp <> p.cls (per-key AttrInfo)
};

/* Per class of oj_bt_parent: COUNT(*), COUNT and SUM of m.total and of
 * l.total. */
struct BtChainResult {
  Int64 rows;
  Int64 mHits;
  Int64 mSum;
  bool mSumNull;
  Int64 lHits;
  Int64 lSum;
  bool lSumNull;
  bool seen;
};

static void
btChainClear(BtChainResult res[BT_CLASSES])
{
  for (Uint32 c = 0; c < BT_CLASSES; c++) {
    res[c].rows = 0;
    res[c].mHits = 0;
    res[c].mSum = 0;
    res[c].mSumNull = true;
    res[c].lHits = 0;
    res[c].lSum = 0;
    res[c].lSumNull = true;
    res[c].seen = false;
  }
}

static void
btChainExpected(const BtChainShape &shape, BtChainResult exp[BT_CLASSES])
{
  btChainClear(exp);
  for (Uint32 id = 0; id < BT_PARENT_ROWS; id++) {
    const Uint32 cls = id % BT_CLASSES;
    const Int32 ref = btParentRef(id);
    const bool mHit = ref >= 0 && ref < Int32(BT_GROUPS) &&
                      !(shape.middleFilter && ref == Int32(cls));
    if (!mHit && !shape.middleLeft) continue;
    const Int32 leafKey = shape.leafOnRef ? ref : Int32(cls);
    const bool lHit = leafKey >= 0 && leafKey < Int32(BT_GROUPS);
    if (!lHit && !shape.leafOnRef) continue;  // INNER leaf
    BtChainResult &r = exp[cls];
    r.seen = true;
    r.rows++;
    if (mHit) {
      r.mHits++;
      r.mSum += btTotal(ref);
      r.mSumNull = false;
    }
    if (lHit) {
      r.lHits++;
      r.lSum += btTotal(leafKey);
      r.lSumNull = false;
    }
  }
}

static int
btChainCompare(const char *what, const BtChainResult exp[BT_CLASSES],
               const BtChainResult act[BT_CLASSES])
{
  for (Uint32 c = 0; c < BT_CLASSES; c++) {
    const BtChainResult &e = exp[c];
    const BtChainResult &a = act[c];
    if (e.seen != a.seen ||
        (e.seen &&
         (e.rows != a.rows || e.mHits != a.mHits || e.lHits != a.lHits ||
          e.mSumNull != a.mSumNull || e.lSumNull != a.lSumNull ||
          (!e.mSumNull && e.mSum != a.mSum) ||
          (!e.lSumNull && e.lSum != a.lSum)))) {
      printf("FAILED (%s: class %u: expected seen=%d rows=%lld "
             "m=%lld/%lld%s l=%lld/%lld%s, got seen=%d rows=%lld "
             "m=%lld/%lld%s l=%lld/%lld%s)\n",
             what, c, e.seen ? 1 : 0, (long long)e.rows,
             (long long)e.mHits, (long long)e.mSum,
             e.mSumNull ? "(NULL)" : "", (long long)e.lHits,
             (long long)e.lSum, e.lSumNull ? "(NULL)" : "",
             a.seen ? 1 : 0, (long long)a.rows, (long long)a.mHits,
             (long long)a.mSum, a.mSumNull ? "(NULL)" : "",
             (long long)a.lHits, (long long)a.lSum,
             a.lSumNull ? "(NULL)" : "");
      return -1;
    }
  }
  return 0;
}

/* CTE cteId = SELECT grp, SUM(val) FROM oj_bt_src GROUP BY grp is added
 * to qb.  false = FAILED printed. */
static bool
btDefineCte(NdbQueryBuilder *qb, const NdbDictionary::Table *srcTab,
            const NdbAggregator &cteAgg, Uint32 cteId)
{
  qb->beginCteSubtree(cteId);
  const NdbQueryTableScanOperationDef *scan = qb->scanTable(srcTab);
  if (scan == nullptr) {
    printf("FAILED (CTE %u scan: %s)\n", cteId, qb->getNdbError().message);
    return false;
  }
  const NdbQueryOperand *key[] = { qb->linkedValue(scan, "pk"), nullptr };
  NdbQueryOptions leafOpts;
  leafOpts.setMatchType(NdbQueryOptions::MatchNonNull);
  leafOpts.setAggregation(cteAgg);
  if (qb->readTuple(srcTab, key, &leafOpts) == nullptr) {
    printf("FAILED (CTE %u leaf: %s)\n", cteId, qb->getNdbError().message);
    return false;
  }
  qb->endCteSubtree();
  if (qb->defineCte(cteId, srcTab, cteAgg, /*depMask=*/0) != 0) {
    printf("FAILED (defineCte %u: %s)\n", cteId, qb->getNdbError().message);
    return false;
  }
  return true;
}

/* The two CTEs (cte0 = cte1 = SELECT grp, SUM(val) FROM oj_bt_src GROUP
 * BY grp) are added to qb.  false = FAILED printed. */
static bool
btDefineChainCtes(NdbQueryBuilder *qb, const NdbDictionary::Table *srcTab,
                  const NdbAggregator &cteAgg0, const NdbAggregator &cteAgg1)
{
  return btDefineCte(qb, srcTab, cteAgg0, 0) &&
         btDefineCte(qb, srcTab, cteAgg1, 1);
}

static int btRunChainQuery(Ndb *ndb, const NdbQueryDef *queryDef,
                           Uint32 rootOpNo, BtChainResult res[BT_CLASSES]);

/* 0 = result in res, -1 = FAILED printed. */
static int
runBatchChainQuery(Ndb *ndb, const BtChainShape &shape,
                   BtChainResult res[BT_CLASSES])
{
  btChainClear(res);
  NdbDictionary::Dictionary *dict = ndb->getDictionary();
  dict->invalidateTable(BT_SRC_TABLE);
  dict->invalidateTable(BT_VIRT_TABLE);
  dict->invalidateTable(BT_PARENT_TABLE);
  const NdbDictionary::Table *srcTab    = dict->getTable(BT_SRC_TABLE);
  const NdbDictionary::Table *virtTab   = dict->getTable(BT_VIRT_TABLE);
  const NdbDictionary::Table *parentTab = dict->getTable(BT_PARENT_TABLE);
  if (srcTab == nullptr || virtTab == nullptr || parentTab == nullptr) {
    printf("FAILED (table lookup)\n");
    return -1;
  }

  NdbAggregator cteAgg0(srcTab);
  NdbAggregator cteAgg1(srcTab);
  if (!buildCteAgg(cteAgg0) || !buildCteAgg(cteAgg1)) {
    printf("FAILED (cteAgg build)\n");
    return -1;
  }

  /* Main aggregation on the leaf l.  Its linked buffer: the parent
   * columns in the order of addLinkedProjection, p.cls (0) and m.total
   * (1), then l's own grp (2) and total (3).
   *   GroupByLinked(0, p.cls)
   *   LoadUint64(1, reg 0)            COUNT(*) counts NULL rows too
   *   LoadLinkedColumn(1, reg 1)      m.total, NULL in m's NULL row
   *   LoadLinkedColumn(3, reg 2)      l.total, NULL in l's NULL row
   *   Count(0, 0) Count(1, 1) Sum(2, 1) Count(3, 2) Sum(4, 2) */
  const NdbDictionary::Column *totalCol = virtTab->getColumn("total");
  const NdbDictionary::Column *clsCol = parentTab->getColumn("cls");
  NdbAggregator mainAgg(virtTab);
  if (!mainAgg.GroupByLinked(0, clsCol) ||
      !mainAgg.LoadUint64(1, 0) ||
      !mainAgg.LoadLinkedColumn(1, 1, totalCol) ||
      !mainAgg.LoadLinkedColumn(3, 2, totalCol) ||
      !mainAgg.Count(0, 0) ||
      !mainAgg.Count(1, 1) ||
      !mainAgg.Sum(2, 1) ||
      !mainAgg.Count(3, 2) ||
      !mainAgg.Sum(4, 2) ||
      !mainAgg.Finalize()) {
    printf("FAILED (mainAgg: %s)\n", mainAgg.GetError().err_msg_);
    return -1;
  }

  /* m's filter, m.grp <> p.cls: its linked buffer is p.cls (0, the
   * linked parent column), then m's grp (1) and total (2).  Reject when
   * equal (branch_eq is not inverted). */
  Uint32 codeBuf[64];
  NdbInterpretedCode filterCode(virtTab, codeBuf,
                                sizeof(codeBuf) / sizeof(codeBuf[0]));
  if (shape.middleFilter) {
    const Uint32 REJECT = 0;
    if (filterCode.read_linked_column_to_reg(
            1, 0, Uint32(NdbDictionary::Column::Int)) != 0 ||
        filterCode.read_linked_column_to_reg(
            2, 1, Uint32(NdbDictionary::Column::Int)) != 0 ||
        filterCode.branch_eq(1, 2, REJECT) != 0 ||
        filterCode.interpret_exit_ok() != 0 ||
        filterCode.def_label(REJECT) != 0 ||
        filterCode.interpret_exit_nok() != 0 ||
        filterCode.finalise() != 0) {
      printf("FAILED (build filter: %s)\n",
             filterCode.getNdbError().message);
      return -1;
    }
  }

  NdbQueryBuilder *qb = NdbQueryBuilder::create();
  if (qb == nullptr) {
    printf("FAILED (NdbQueryBuilder::create)\n");
    return -1;
  }
  if (!btDefineChainCtes(qb, srcTab, cteAgg0, cteAgg1)) {
    qb->destroy();
    return -1;
  }

  const NdbQueryTableScanOperationDef *mainScan = qb->scanTable(parentTab);
  if (mainScan == nullptr) {
    printf("FAILED (scanTable: %s)\n", qb->getNdbError().message);
    qb->destroy();
    return -1;
  }

  /* m: the middle lookup on cte0, keyed on p.ref */
  const NdbQueryOperand *midKey[] = {
      qb->linkedValue(mainScan, "ref"), nullptr
  };
  NdbQueryOptions midOpts;
  if (!shape.middleLeft) {
    midOpts.setMatchType(NdbQueryOptions::MatchNonNull);
  }
  if (shape.middleFilter) {
    const NdbLinkedOperand *clsLink = qb->linkedValue(mainScan, "cls");
    if (clsLink == nullptr ||
        midOpts.addLinkedProjection(clsLink) != 0 ||
        midOpts.setInterpretedCode(filterCode) != 0) {
      printf("FAILED (middle filter: %s)\n", qb->getNdbError().message);
      qb->destroy();
      return -1;
    }
  }
  const NdbQueryOperationDef *midOp =
      qb->lookupCte(0, 2, virtTab, midKey, &midOpts);
  if (midOp == nullptr) {
    printf("FAILED (lookupCte m: %s)\n", qb->getNdbError().message);
    qb->destroy();
    return -1;
  }

  /* l: the leaf on cte1, its parent pinned to m */
  const NdbQueryOperand *leafKey[] = {
      qb->linkedValue(mainScan, shape.leafOnRef ? "ref" : "cls"), nullptr
  };
  const NdbLinkedOperand *leafCls = qb->linkedValue(mainScan, "cls");
  const NdbLinkedOperand *midTotal = qb->linkedValue(midOp, "total");
  if (leafCls == nullptr || midTotal == nullptr) {
    printf("FAILED (linkedValue: %s)\n", qb->getNdbError().message);
    qb->destroy();
    return -1;
  }
  NdbQueryOptions leafOpts;
  if (!shape.leafOnRef) {
    leafOpts.setMatchType(NdbQueryOptions::MatchNonNull);
  }
  if (leafOpts.setParent(midOp) != 0 ||
      leafOpts.addLinkedProjection(leafCls) != 0 ||
      leafOpts.addLinkedProjection(midTotal) != 0 ||
      leafOpts.setAggregation(mainAgg) != 0) {
    printf("FAILED (leaf options)\n");
    qb->destroy();
    return -1;
  }
  if (qb->lookupCte(1, 2, virtTab, leafKey, &leafOpts) == nullptr) {
    printf("FAILED (lookupCte l: %s)\n", qb->getNdbError().message);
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
  /* The root, m and l are the last three operations */
  return btRunChainQuery(ndb, queryDef, queryDef->getNoOfOperations() - 3,
                         res);
}

/* Runs queryDef with the root scan, operation rootOpNo, in batches of
 * BT_ROOT_BATCH rows, and reads its groups into res: p.cls, then
 * COUNT(*), COUNT and SUM of the middle's value ("m"), COUNT and SUM of
 * the leaf's ("l").  queryDef is destroyed.  0 = result in res, -1 =
 * FAILED printed. */
static int
btRunChainQuery(Ndb *ndb, const NdbQueryDef *queryDef, Uint32 rootOpNo,
                BtChainResult res[BT_CLASSES])
{
  btChainClear(res);
  NdbTransaction *trans = ndb->startTransaction();
  if (trans == nullptr) {
    printf("FAILED (startTransaction: %s)\n", ndb->getNdbError().message);
    queryDef->destroy();
    return -1;
  }
  NdbQuery *query = trans->createQuery(queryDef);
  if (query == nullptr) {
    printf("FAILED (createQuery: %s)\n", trans->getNdbError().message);
    trans->close(); queryDef->destroy();
    return -1;
  }
  NdbQueryOperation *rootOp = query->getQueryOperation(rootOpNo);
  if (rootOp == nullptr || rootOp->setBatchSize(BT_ROOT_BATCH) != 0) {
    printf("FAILED (setBatchSize: %s)\n", query->getNdbError().message);
    trans->close(); queryDef->destroy();
    return -1;
  }
  if (trans->execute(NdbTransaction::NoCommit) != 0) {
    printf("FAILED (execute: %s)\n", trans->getNdbError().message);
    trans->close(); queryDef->destroy();
    return -1;
  }
  NdbQuery::NextResultOutcome outcome;
  while ((outcome = query->nextResult(true)) == NdbQuery::NextResult_gotRow) {}
  if (outcome == NdbQuery::NextResult_error) {
    printf("FAILED (nextResult: %d %s)\n", query->getNdbError().code,
           query->getNdbError().message);
    query->close(); trans->close(); queryDef->destroy();
    return -1;
  }
  NdbAggregator *resultAgg = query->getAggregator();
  if (resultAgg == nullptr) {
    printf("FAILED (getAggregator)\n");
    query->close(); trans->close(); queryDef->destroy();
    return -1;
  }
  int rc = 0;
  for (NdbAggregator::ResultRecord rec = resultAgg->FetchResultRecord();
       !rec.end(); rec = resultAgg->FetchResultRecord()) {
    const Int32 c = rec.FetchGroupbyColumn().data_int32();
    if (c < 0 || c >= Int32(BT_CLASSES) || res[c].seen) {
      printf("FAILED (unexpected group cls=%d)\n", c);
      rc = -1;
      break;
    }
    BtChainResult &r = res[c];
    r.seen = true;
    r.rows = rec.FetchAggregationResult().data_int64();
    r.mHits = rec.FetchAggregationResult().data_int64();
    NdbAggregator::Result mSum = rec.FetchAggregationResult();
    r.mSumNull = mSum.is_null();
    r.mSum = r.mSumNull ? 0 : mSum.data_int64();
    r.lHits = rec.FetchAggregationResult().data_int64();
    NdbAggregator::Result lSum = rec.FetchAggregationResult();
    r.lSumNull = lSum.is_null();
    r.lSum = r.lSumNull ? 0 : lSum.data_int64();
    V("  cls=%d COUNT(*)=%lld m=%lld/%lld%s l=%lld/%lld%s\n", c,
      (long long)r.rows, (long long)r.mHits, (long long)r.mSum,
      r.mSumNull ? "(NULL)" : "", (long long)r.lHits, (long long)r.lSum,
      r.lSumNull ? "(NULL)" : "");
  }
  query->close();
  trans->close();
  queryDef->destroy();
  return rc;
}

/* The chain shapes without (Test 11) or with (Test 12) the filter on m:
 * m INNER / LEFT, l on p.cls (INNER) / on p.ref (LEFT). */
static int
runBatchChainShapes(Ndb *ndb, const char *tag, bool middleFilter)
{
  for (Uint32 s = 0; s < 4; s++) {
    BtChainShape shape;
    shape.middleLeft = (s & 1) != 0;
    shape.leafOnRef = (s & 2) != 0;
    shape.middleFilter = middleFilter;
    BtChainResult exp[BT_CLASSES];
    BtChainResult act[BT_CLASSES];
    btChainExpected(shape, exp);
    if (runBatchChainQuery(ndb, shape, act) != 0) {
      return -1;
    }
    char what[128];
    snprintf(what, sizeof(what), "%s %s middle, %s leaf%s", tag,
             shape.middleLeft ? "LEFT" : "INNER",
             shape.leafOnRef ? "LEFT p.ref" : "INNER p.cls",
             middleFilter ? ", middle filter" : "");
    if (btChainCompare(what, exp, act) != 0) {
      return -1;
    }
  }
  return 0;
}

static int
testBatchedCteLookupMiddle(Ndb *ndb, MYSQL * /*conn*/)
{
  printf("Test 11: batched CTE lookup in the middle of a chain ... ");
  fflush(stdout);
  if (runBatchChainShapes(ndb, "Test 11", /*middleFilter=*/false) != 0) {
    return -1;
  }
  printf("OK (INNER/LEFT middle, INNER/LEFT leaf)\n");
  return 0;
}

static int
testBatchedCteLookupMiddleFilter(Ndb *ndb, MYSQL * /*conn*/)
{
  printf("Test 12: batched middle CTE lookup, filter on a parent column "
         "... ");
  fflush(stdout);
  if (runBatchChainShapes(ndb, "Test 12", /*middleFilter=*/true) != 0) {
    return -1;
  }
  printf("OK (per-key AttrInfo, INNER/LEFT middle)\n");
  return 0;
}

static int
testBatchedCteLookupMiddleCap2(Ndb *ndb, MYSQL * /*conn*/)
{
  printf("Test 13: batched middle CTE lookups, 2 keys per batch (%d) ... ",
         ERR_CTE_BATCH_CAP_2);
  fflush(stdout);
  NdbRestarter restarter(g_connectString);
  if (restarter.insertErrorInAllNodes(ERR_CTE_BATCH_CAP_2) != 0) {
    printf("FAILED (insertErrorInAllNodes %d)\n", ERR_CTE_BATCH_CAP_2);
    return -1;
  }
  int rc = runBatchChainShapes(ndb, "Test 13", /*middleFilter=*/false);
  if (rc == 0) {
    rc = runBatchChainShapes(ndb, "Test 13", /*middleFilter=*/true);
  }
  if (restarter.insertErrorInAllNodes(0) != 0) {
    printf("FAILED (clearing the error insert)\n");
    return -1;
  }
  if (rc != 0) return -1;
  printf("OK\n");
  return 0;
}

/* ------------------------------------------------------------------ */
/* Tests 14-17 (RONDB-1124, star_schema_chain_plan.md §4.5, Phase 3):  */
/* a real-table leaf below an INNER CTE lookup, reading its outputs:   */
/*                                                                     */
/*   WITH cte0 AS (SELECT grp, SUM(val) AS total FROM oj_bt_src         */
/*                 GROUP BY grp)                                       */
/*   SELECT p.cls, COUNT(*), COUNT(m.total), SUM(m.total),             */
/*          COUNT(x.val), SUM(x.val)                                   */
/*   FROM oj_bt_parent p                                               */
/*   JOIN cte0 m ON m.grp = p.ref                                      */
/*   [LEFT] JOIN oj_bt_src x ON x.pk = m.grp (or p.id)                 */
/*   GROUP BY p.cls;                                                   */
/*                                                                     */
/* and, Test 16, with a LEFT lookup d between m and the leaf:          */
/*                                                                     */
/*   JOIN cte0 m ON m.grp = p.ref                                      */
/*   LEFT JOIN oj_bt_src d ON d.pk = p.id                              */
/*   LEFT JOIN oj_bt_src x ON x.pk = d.grp                             */
/*                                                                     */
/* The tree is p -> m -> x or p -> m -> d -> x, an op pinned below the */
/* one before it where its key comes from further up, as RonSQL chains */
/* the tables of an aggregating join.  The leaf reads p.cls and        */
/* m.total as linked projections, m.total through m's rows.  m has a   */
/* group for the refs 0..499, so it removes the parent rows of class 7 */
/* and those with a ref of 500..549.  oj_bt_src has the pks 0..999: a  */
/* leaf keyed on m.grp always finds its row, one keyed on p.id misses  */
/* for the ids 1000..2999, and so does d.  d's NULL rows come from     */
/* DBSPJ's sweep of p's rows, which must leave out the rows m removed. */
/* Expected results are computed from the data.                        */
/* ------------------------------------------------------------------ */

struct BtCteRealShape {
  bool keyFromParent;  // x keyed on p.id, else on m.grp
  bool leafLeft;       // LEFT JOIN x
  bool leftMiddle;     // LEFT JOIN d between m and x, x LEFT on d.grp
};

/* Per class of oj_bt_parent: COUNT(*), COUNT and SUM of m.total (the
 * "m" fields) and of x.val (the "l" fields). */
static void
btCteRealExpected(const BtCteRealShape &shape, BtChainResult exp[BT_CLASSES])
{
  btChainClear(exp);
  for (Uint32 id = 0; id < BT_PARENT_ROWS; id++) {
    const Uint32 cls = id % BT_CLASSES;
    const Int32 ref = btParentRef(id);
    if (ref < 0 || ref >= Int32(BT_GROUPS)) continue;  // m is INNER
    bool xHit;
    Int64 xVal;
    if (shape.leftMiddle) {
      xHit = id < BT_SRC_ROWS;           // d.pk = p.id; x.pk = d.grp
      xVal = Int64(id % BT_GROUPS);      // x.val = x.pk = d.grp
    } else {
      const Uint32 key = shape.keyFromParent ? id : Uint32(ref);
      xHit = key < BT_SRC_ROWS;
      xVal = Int64(key);                 // x.val = x.pk
      if (!xHit && !shape.leafLeft) continue;  // INNER leaf
    }
    BtChainResult &r = exp[cls];
    r.seen = true;
    r.rows++;
    r.mHits++;
    r.mSum += btTotal(ref);
    r.mSumNull = false;
    if (xHit) {
      r.lHits++;
      r.lSum += xVal;
      r.lSumNull = false;
    }
  }
}

/* 0 = result in res, -1 = FAILED printed. */
static int
runCteRealQuery(Ndb *ndb, const BtCteRealShape &shape,
                BtChainResult res[BT_CLASSES])
{
  btChainClear(res);
  NdbDictionary::Dictionary *dict = ndb->getDictionary();
  dict->invalidateTable(BT_SRC_TABLE);
  dict->invalidateTable(BT_VIRT_TABLE);
  dict->invalidateTable(BT_PARENT_TABLE);
  const NdbDictionary::Table *srcTab    = dict->getTable(BT_SRC_TABLE);
  const NdbDictionary::Table *virtTab   = dict->getTable(BT_VIRT_TABLE);
  const NdbDictionary::Table *parentTab = dict->getTable(BT_PARENT_TABLE);
  if (srcTab == nullptr || virtTab == nullptr || parentTab == nullptr) {
    printf("FAILED (table lookup)\n");
    return -1;
  }

  NdbAggregator cteAgg(srcTab);
  if (!buildCteAgg(cteAgg)) {
    printf("FAILED (cteAgg build)\n");
    return -1;
  }

  /* Main aggregation on the leaf x.  Its linked buffer: p.cls (0) and
   * m.total (1), in the order of addLinkedProjection, then x's own
   * columns.
   *   GroupByLinked(0, p.cls)
   *   LoadUint64(1, reg 0)            COUNT(*) counts NULL rows too
   *   LoadLinkedColumn(1, reg 1)      m.total
   *   LoadColumn(val, reg 2)          x.val, NULL in x's NULL row
   *   Count(0, 0) Count(1, 1) Sum(2, 1) Count(3, 2) Sum(4, 2) */
  const NdbDictionary::Column *totalCol = virtTab->getColumn("total");
  const NdbDictionary::Column *clsCol = parentTab->getColumn("cls");
  NdbAggregator mainAgg(srcTab);
  if (!mainAgg.GroupByLinked(0, clsCol) ||
      !mainAgg.LoadUint64(1, 0) ||
      !mainAgg.LoadLinkedColumn(1, 1, totalCol) ||
      !mainAgg.LoadColumn("val", 2) ||
      !mainAgg.Count(0, 0) ||
      !mainAgg.Count(1, 1) ||
      !mainAgg.Sum(2, 1) ||
      !mainAgg.Count(3, 2) ||
      !mainAgg.Sum(4, 2) ||
      !mainAgg.Finalize()) {
    printf("FAILED (mainAgg: %s)\n", mainAgg.GetError().err_msg_);
    return -1;
  }

  NdbQueryBuilder *qb = NdbQueryBuilder::create();
  if (qb == nullptr) {
    printf("FAILED (NdbQueryBuilder::create)\n");
    return -1;
  }
  if (!btDefineCte(qb, srcTab, cteAgg, 0)) {
    qb->destroy();
    return -1;
  }

  const NdbQueryTableScanOperationDef *mainScan = qb->scanTable(parentTab);
  if (mainScan == nullptr) {
    printf("FAILED (scanTable: %s)\n", qb->getNdbError().message);
    qb->destroy();
    return -1;
  }

  /* m: the INNER CTE lookup, keyed on p.ref */
  const NdbQueryOperand *midKey[] = {
      qb->linkedValue(mainScan, "ref"), nullptr
  };
  NdbQueryOptions midOpts;
  midOpts.setMatchType(NdbQueryOptions::MatchNonNull);
  const NdbQueryOperationDef *midOp =
      qb->lookupCte(0, 2, virtTab, midKey, &midOpts);
  if (midOp == nullptr) {
    printf("FAILED (lookupCte m: %s)\n", qb->getNdbError().message);
    qb->destroy();
    return -1;
  }

  /* d: the LEFT lookup keyed on p.id, pinned below m */
  const NdbQueryOperationDef *midLeftOp = nullptr;
  if (shape.leftMiddle) {
    const NdbQueryOperand *dKey[] = {
        qb->linkedValue(mainScan, "id"), nullptr
    };
    NdbQueryOptions dOpts;
    if (dOpts.setParent(midOp) != 0) {
      printf("FAILED (d setParent)\n");
      qb->destroy();
      return -1;
    }
    midLeftOp = qb->readTuple(srcTab, dKey, &dOpts);
    if (midLeftOp == nullptr) {
      printf("FAILED (readTuple d: %s)\n", qb->getNdbError().message);
      qb->destroy();
      return -1;
    }
  }

  /* x: the leaf, pinned below m when its key comes from p */
  const NdbQueryOperand *leafKey[] = {
      shape.leftMiddle      ? qb->linkedValue(midLeftOp, "grp")
      : shape.keyFromParent ? qb->linkedValue(mainScan, "id")
                            : qb->linkedValue(midOp, "grp"),
      nullptr
  };
  const NdbLinkedOperand *leafCls = qb->linkedValue(mainScan, "cls");
  const NdbLinkedOperand *midTotal = qb->linkedValue(midOp, "total");
  if (leafKey[0] == nullptr || leafCls == nullptr || midTotal == nullptr) {
    printf("FAILED (linkedValue: %s)\n", qb->getNdbError().message);
    qb->destroy();
    return -1;
  }
  NdbQueryOptions leafOpts;
  if (!shape.leafLeft && !shape.leftMiddle) {
    leafOpts.setMatchType(NdbQueryOptions::MatchNonNull);
  }
  if ((!shape.leftMiddle && shape.keyFromParent &&
       leafOpts.setParent(midOp) != 0) ||
      leafOpts.addLinkedProjection(leafCls) != 0 ||
      leafOpts.addLinkedProjection(midTotal) != 0 ||
      leafOpts.setAggregation(mainAgg) != 0) {
    printf("FAILED (leaf options)\n");
    qb->destroy();
    return -1;
  }
  if (qb->readTuple(srcTab, leafKey, &leafOpts) == nullptr) {
    printf("FAILED (readTuple x: %s)\n", qb->getNdbError().message);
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
  /* The root is followed by m, d if there is one, and x */
  const Uint32 opsAfterRoot = shape.leftMiddle ? 3 : 2;
  return btRunChainQuery(ndb, queryDef,
                         queryDef->getNoOfOperations() - 1 - opsAfterRoot,
                         res);
}

static int
runCteRealShapes(Ndb *ndb, const char *tag, const BtCteRealShape *shapes,
                 Uint32 count)
{
  for (Uint32 s = 0; s < count; s++) {
    BtChainResult exp[BT_CLASSES];
    BtChainResult act[BT_CLASSES];
    btCteRealExpected(shapes[s], exp);
    if (runCteRealQuery(ndb, shapes[s], act) != 0) {
      return -1;
    }
    char what[128];
    if (shapes[s].leftMiddle) {
      snprintf(what, sizeof(what),
               "%s INNER m, LEFT d on p.id, LEFT x on d.grp", tag);
    } else {
      snprintf(what, sizeof(what), "%s INNER m, %s x on %s", tag,
               shapes[s].leafLeft ? "LEFT" : "INNER",
               shapes[s].keyFromParent ? "p.id" : "m.grp");
    }
    if (btChainCompare(what, exp, act) != 0) {
      return -1;
    }
  }
  return 0;
}

static const BtCteRealShape g_cteRealInnerLeaf[] = {
    { /*keyFromParent=*/false, /*leafLeft=*/false, /*leftMiddle=*/false },
    { /*keyFromParent=*/true,  /*leafLeft=*/false, /*leftMiddle=*/false },
};
static const BtCteRealShape g_cteRealLeftLeaf[] = {
    { /*keyFromParent=*/true,  /*leafLeft=*/true,  /*leftMiddle=*/false },
};
static const BtCteRealShape g_cteRealLeftMiddle[] = {
    { /*keyFromParent=*/false, /*leafLeft=*/true,  /*leftMiddle=*/true },
};

static int
testCteLookupRealLeaf(Ndb *ndb, MYSQL * /*conn*/)
{
  printf("Test 14: real-table leaf below an INNER CTE lookup ... ");
  fflush(stdout);
  if (runCteRealShapes(ndb, "Test 14", g_cteRealInnerLeaf, 2) != 0) {
    return -1;
  }
  printf("OK (leaf keyed on m.grp and on p.id)\n");
  return 0;
}

static int
testCteLookupRealLeftLeaf(Ndb *ndb, MYSQL * /*conn*/)
{
  printf("Test 15: LEFT real-table leaf below an INNER CTE lookup ... ");
  fflush(stdout);
  if (runCteRealShapes(ndb, "Test 15", g_cteRealLeftLeaf, 1) != 0) {
    return -1;
  }
  printf("OK\n");
  return 0;
}

static int
testCteLookupLeftMiddle(Ndb *ndb, MYSQL * /*conn*/)
{
  printf("Test 16: LEFT lookup below an INNER CTE lookup ... ");
  fflush(stdout);
  if (runCteRealShapes(ndb, "Test 16", g_cteRealLeftMiddle, 1) != 0) {
    return -1;
  }
  printf("OK\n");
  return 0;
}

static int
testCteLookupRealCap2(Ndb *ndb, MYSQL * /*conn*/)
{
  printf("Test 17: Tests 14-16, 2 keys per batch (%d) ... ",
         ERR_CTE_BATCH_CAP_2);
  fflush(stdout);
  NdbRestarter restarter(g_connectString);
  if (restarter.insertErrorInAllNodes(ERR_CTE_BATCH_CAP_2) != 0) {
    printf("FAILED (insertErrorInAllNodes %d)\n", ERR_CTE_BATCH_CAP_2);
    return -1;
  }
  int rc = runCteRealShapes(ndb, "Test 17", g_cteRealInnerLeaf, 2);
  if (rc == 0) {
    rc = runCteRealShapes(ndb, "Test 17", g_cteRealLeftLeaf, 1);
  }
  if (rc == 0) {
    rc = runCteRealShapes(ndb, "Test 17", g_cteRealLeftMiddle, 1);
  }
  if (restarter.insertErrorInAllNodes(0) != 0) {
    printf("FAILED (clearing the error insert)\n");
    return -1;
  }
  if (rc != 0) return -1;
  printf("OK\n");
  return 0;
}

/* ------------------------------------------------------------------ */
/* Tests 18-22 (RONDB-1124, star_schema_chain_plan.md §4.5, Phase 3,   */
/* the second half): a CTE lookup moved below a real-table lookup and  */
/* keyed from above it, the tree RonSQL makes when a CTE lookup moves  */
/* below the chain's end:                                              */
/*                                                                     */
/*   MOVE_LEAF (Test 18), customer, nation, CTE:                       */
/*     p -> d -> m          m on cte0 keyed on p.ref, the leaf         */
/*   MOVE_BETWEEN_CTES (Test 19), customer, CTE, nation, CTE:          */
/*     p -> m1 -> d -> m2   m1 on cte0 keyed on p.ref, m2 on cte1      */
/*                          keyed on p.id, the leaf                    */
/*   MOVE_MIDDLE (Test 20), customer, nation, CTE, a table:            */
/*     p -> d -> m -> x     m on cte0 keyed on p.ref, x the leaf on    */
/*                          oj_bt_src keyed on p.id (INNER m) or on    */
/*                          m.grp (LEFT m)                             */
/*                                                                     */
/* d is the INNER readTuple of oj_bt_src keyed on p.id: it removes the */
/* ids 1000..2999.  Each op is pinned below the one before it.  The    */
/* moved CTE lookup is INNER or LEFT; its key pattern takes p.ref or   */
/* p.id from a grandparent row, and its parent batch is the batch of a */
/* lookup.  The leaf groups by p.cls and reads every table above it    */
/* through linked projections.  Test 21 runs MOVE_LEAF and MOVE_MIDDLE */
/* with cte0 a single-group CTE (WHERE grp = 7, a constant owner), so  */
/* the CTE lookup goes one per row instead of in batches; Test 22 runs */
/* Tests 18-20 under DBSPJ error insert 17543 (2 keys per batch).      */
/* Expected results are computed from the data.                        */
/* ------------------------------------------------------------------ */

enum BtMoveKind { MOVE_LEAF, MOVE_BETWEEN_CTES, MOVE_MIDDLE };

struct BtMoveShape {
  BtMoveKind kind;
  bool cteLeft;      // the moved CTE lookup (m, m2) LEFT; MOVE_MIDDLE: x
                     // LEFT on m.grp, else INNER on p.id below m
  bool singleGroup;  // cte0 has one group, grp BT_SINGLE_GROUP
};

static const Uint32 BT_MOVE_VALUES = 3;
static const Int32 BT_SINGLE_GROUP = 7;

/* Per class of oj_bt_parent: COUNT(*), then COUNT and SUM of each value
 * the leaf reads (btMoveValueNames). */
struct BtMoveResult {
  Int64 rows;
  Int64 hits[BT_MOVE_VALUES];
  Int64 sum[BT_MOVE_VALUES];
  bool sumNull[BT_MOVE_VALUES];
  bool seen;
};

static Uint32
btMoveNumValues(const BtMoveShape &shape)
{
  return shape.kind == MOVE_LEAF ? 2 : 3;
}

static const char *
btMoveValueName(const BtMoveShape &shape, Uint32 v)
{
  switch (shape.kind) {
    case MOVE_LEAF:
      return v == 0 ? "d.val" : "m.total";
    case MOVE_BETWEEN_CTES:
      return v == 0 ? "m1.total" : v == 1 ? "d.val" : "m2.total";
    case MOVE_MIDDLE:
      return v == 0 ? "d.val" : v == 1 ? "m.total" : "x.val";
  }
  return "?";
}

static void
btMoveClear(BtMoveResult res[BT_CLASSES])
{
  for (Uint32 c = 0; c < BT_CLASSES; c++) {
    res[c].rows = 0;
    for (Uint32 v = 0; v < BT_MOVE_VALUES; v++) {
      res[c].hits[v] = 0;
      res[c].sum[v] = 0;
      res[c].sumNull[v] = true;
    }
    res[c].seen = false;
  }
}

static void
btMoveExpected(const BtMoveShape &shape, BtMoveResult exp[BT_CLASSES])
{
  btMoveClear(exp);
  for (Uint32 id = 0; id < BT_PARENT_ROWS; id++) {
    if (id >= BT_SRC_ROWS) continue;  // d is INNER on p.id
    const Uint32 cls = id % BT_CLASSES;
    const Int32 ref = btParentRef(id);
    const bool cte0Hit = shape.singleGroup
                             ? ref == BT_SINGLE_GROUP
                             : (ref >= 0 && ref < Int32(BT_GROUPS));
    bool have[BT_MOVE_VALUES] = {false, false, false};
    Int64 val[BT_MOVE_VALUES] = {0, 0, 0};
    if (shape.kind == MOVE_LEAF) {
      if (!cte0Hit && !shape.cteLeft) continue;
      have[0] = true;                   // d.val = d.pk = p.id
      val[0] = Int64(id);
      have[1] = cte0Hit;                // m.total
      val[1] = btTotal(ref);
    } else if (shape.kind == MOVE_BETWEEN_CTES) {
      if (!cte0Hit) continue;           // m1 is INNER
      const bool m2Hit = id < BT_GROUPS;  // cte1 keyed on p.id
      if (!m2Hit && !shape.cteLeft) continue;
      have[0] = true;                   // m1.total
      val[0] = btTotal(ref);
      have[1] = true;                   // d.val
      val[1] = Int64(id);
      have[2] = m2Hit;                  // m2.total
      val[2] = btTotal(Int32(id));
    } else {
      if (!cte0Hit && !shape.cteLeft) continue;
      have[0] = true;                   // d.val
      val[0] = Int64(id);
      have[1] = cte0Hit;                // m.total
      val[1] = btTotal(ref);
      if (shape.cteLeft) {
        have[2] = cte0Hit;              // x.val = x.pk = m.grp = p.ref
        val[2] = Int64(ref);
      } else {
        have[2] = true;                 // x.val = x.pk = p.id
        val[2] = Int64(id);
      }
    }
    BtMoveResult &r = exp[cls];
    r.seen = true;
    r.rows++;
    for (Uint32 v = 0; v < btMoveNumValues(shape); v++) {
      if (have[v]) {
        r.hits[v]++;
        r.sum[v] += val[v];
        r.sumNull[v] = false;
      }
    }
  }
}

static int
btMoveCompare(const char *what, const BtMoveShape &shape,
              const BtMoveResult exp[BT_CLASSES],
              const BtMoveResult act[BT_CLASSES])
{
  const Uint32 numValues = btMoveNumValues(shape);
  for (Uint32 c = 0; c < BT_CLASSES; c++) {
    const BtMoveResult &e = exp[c];
    const BtMoveResult &a = act[c];
    bool same = e.seen == a.seen && (!e.seen || e.rows == a.rows);
    for (Uint32 v = 0; same && e.seen && v < numValues; v++) {
      same = e.hits[v] == a.hits[v] && e.sumNull[v] == a.sumNull[v] &&
             (e.sumNull[v] || e.sum[v] == a.sum[v]);
    }
    if (same) continue;
    printf("FAILED (%s: class %u: expected seen=%d rows=%lld, got seen=%d "
           "rows=%lld", what, c, e.seen ? 1 : 0, (long long)e.rows,
           a.seen ? 1 : 0, (long long)a.rows);
    for (Uint32 v = 0; v < numValues; v++) {
      printf("; %s expected %lld/%lld%s got %lld/%lld%s",
             btMoveValueName(shape, v), (long long)e.hits[v],
             (long long)e.sum[v], e.sumNull[v] ? "(NULL)" : "",
             (long long)a.hits[v], (long long)a.sum[v],
             a.sumNull[v] ? "(NULL)" : "");
    }
    printf(")\n");
    return -1;
  }
  return 0;
}

/* CTE cteId = SELECT grp, SUM(val) FROM oj_bt_src WHERE grp =
 * BT_SINGLE_GROUP GROUP BY grp, defined CTE_SINGLE_GROUP: one group
 * (pks 7 and 507, total 514 = btTotal(7)) at a constant owner.
 * bodyFilter must outlive qb.  false = FAILED printed. */
static bool
btDefineSingleGroupCte(NdbQueryBuilder *qb, const NdbDictionary::Table *srcTab,
                       const NdbAggregator &cteAgg, Uint32 cteId,
                       NdbInterpretedCode &bodyFilter)
{
  const NdbDictionary::Column *grpCol = srcTab->getColumn("grp");
  if (grpCol == nullptr) {
    printf("FAILED (column lookup: grp)\n");
    return false;
  }
  /* branch_col_eq is not inverted: to PASS on equal, else exit_nok */
  const Uint32 grp = Uint32(BT_SINGLE_GROUP);
  const Uint32 PASS = 0;
  if (bodyFilter.branch_col_eq(&grp, sizeof(grp), grpCol->getColumnNo(),
                               PASS) != 0 ||
      bodyFilter.interpret_exit_nok() != 0 ||
      bodyFilter.def_label(PASS) != 0 ||
      bodyFilter.interpret_exit_ok() != 0 ||
      bodyFilter.finalise() != 0) {
    printf("FAILED (single-group body filter: %s)\n",
           bodyFilter.getNdbError().message);
    return false;
  }
  qb->beginCteSubtree(cteId);
  NdbQueryOptions scanOpts;
  if (scanOpts.setInterpretedCode(bodyFilter) != 0) {
    printf("FAILED (single-group body filter option)\n");
    return false;
  }
  const NdbQueryTableScanOperationDef *scan = qb->scanTable(srcTab, &scanOpts);
  if (scan == nullptr) {
    printf("FAILED (CTE %u scan: %s)\n", cteId, qb->getNdbError().message);
    return false;
  }
  const NdbQueryOperand *key[] = { qb->linkedValue(scan, "pk"), nullptr };
  NdbQueryOptions leafOpts;
  leafOpts.setMatchType(NdbQueryOptions::MatchNonNull);
  leafOpts.setAggregation(cteAgg);
  if (qb->readTuple(srcTab, key, &leafOpts) == nullptr) {
    printf("FAILED (CTE %u leaf: %s)\n", cteId, qb->getNdbError().message);
    return false;
  }
  qb->endCteSubtree();
  if (qb->defineCte(cteId, srcTab, cteAgg, /*depMask=*/0,
                    QN_CteSubtreeNode::CTE_SINGLE_GROUP) != 0) {
    printf("FAILED (defineCte %u: %s)\n", cteId, qb->getNdbError().message);
    return false;
  }
  return true;
}

/* The leaf's aggregation: GroupByLinked(0, p.cls), COUNT(*) from
 * LoadUint64, then COUNT and SUM of each value of btMoveValueName.  The
 * leaf's linked buffer holds its linked projections in the order of
 * addLinkedProjection (p.cls first), then, on a CTE leaf, its own grp
 * and total:
 *   MOVE_LEAF          p.cls, d.val, | m.grp, m.total
 *   MOVE_BETWEEN_CTES  p.cls, m1.total, d.val, | m2.grp, m2.total
 *   MOVE_MIDDLE        p.cls, d.val, m.total; x.val is LoadColumn */
static bool
btMoveBuildAgg(const BtMoveShape &shape, NdbAggregator &agg,
               const NdbDictionary::Column *clsCol,
               const NdbDictionary::Column *valCol,
               const NdbDictionary::Column *totalCol)
{
  if (!agg.GroupByLinked(0, clsCol) || !agg.LoadUint64(1, 0)) return false;
  bool ok = false;
  switch (shape.kind) {
    case MOVE_LEAF:
      ok = agg.LoadLinkedColumn(1, 1, valCol) &&
           agg.LoadLinkedColumn(3, 2, totalCol);
      break;
    case MOVE_BETWEEN_CTES:
      ok = agg.LoadLinkedColumn(1, 1, totalCol) &&
           agg.LoadLinkedColumn(2, 2, valCol) &&
           agg.LoadLinkedColumn(4, 3, totalCol);
      break;
    case MOVE_MIDDLE:
      ok = agg.LoadLinkedColumn(1, 1, valCol) &&
           agg.LoadLinkedColumn(2, 2, totalCol) &&
           agg.LoadColumn("val", 3);
      break;
  }
  if (!ok || !agg.Count(0, 0)) return false;
  for (Uint32 v = 0; v < btMoveNumValues(shape); v++) {
    if (!agg.Count(1 + 2 * v, v + 1) || !agg.Sum(2 + 2 * v, v + 1)) {
      return false;
    }
  }
  return agg.Finalize();
}

/* The options of a lookup pinned below parent: INNER unless left, and,
 * on the leaf, its linked projections and the aggregation.  false =
 * FAILED printed. */
static bool
btMoveOptions(NdbQueryOptions &opts, bool left,
              const NdbQueryOperationDef *parent,
              const NdbLinkedOperand *const *projections,
              const NdbAggregator *agg)
{
  if (!left) {
    opts.setMatchType(NdbQueryOptions::MatchNonNull);
  }
  if (parent != nullptr && opts.setParent(parent) != 0) {
    printf("FAILED (setParent)\n");
    return false;
  }
  for (Uint32 i = 0; projections != nullptr && projections[i] != nullptr;
       i++) {
    if (opts.addLinkedProjection(projections[i]) != 0) {
      printf("FAILED (addLinkedProjection)\n");
      return false;
    }
  }
  if (agg != nullptr && opts.setAggregation(*agg) != 0) {
    printf("FAILED (setAggregation)\n");
    return false;
  }
  return true;
}

static int btRunMoveQuery(Ndb *ndb, const NdbQueryDef *queryDef,
                          Uint32 rootOpNo, Uint32 numValues,
                          BtMoveResult res[BT_CLASSES]);

/* 0 = result in res, -1 = FAILED printed. */
static int
runMoveQuery(Ndb *ndb, const BtMoveShape &shape, BtMoveResult res[BT_CLASSES])
{
  btMoveClear(res);
  NdbDictionary::Dictionary *dict = ndb->getDictionary();
  dict->invalidateTable(BT_SRC_TABLE);
  dict->invalidateTable(BT_VIRT_TABLE);
  dict->invalidateTable(BT_PARENT_TABLE);
  const NdbDictionary::Table *srcTab    = dict->getTable(BT_SRC_TABLE);
  const NdbDictionary::Table *virtTab   = dict->getTable(BT_VIRT_TABLE);
  const NdbDictionary::Table *parentTab = dict->getTable(BT_PARENT_TABLE);
  if (srcTab == nullptr || virtTab == nullptr || parentTab == nullptr) {
    printf("FAILED (table lookup)\n");
    return -1;
  }

  NdbAggregator cteAgg0(srcTab);
  NdbAggregator cteAgg1(srcTab);
  if (!buildCteAgg(cteAgg0) || !buildCteAgg(cteAgg1)) {
    printf("FAILED (cteAgg build)\n");
    return -1;
  }

  const NdbDictionary::Column *totalCol = virtTab->getColumn("total");
  const NdbDictionary::Column *clsCol = parentTab->getColumn("cls");
  const NdbDictionary::Column *valCol = srcTab->getColumn("val");
  NdbAggregator mainAgg(shape.kind == MOVE_MIDDLE ? srcTab : virtTab);
  if (!btMoveBuildAgg(shape, mainAgg, clsCol, valCol, totalCol)) {
    printf("FAILED (mainAgg: %s)\n", mainAgg.GetError().err_msg_);
    return -1;
  }

  Uint32 codeBuf[32];
  NdbInterpretedCode bodyFilter(srcTab, codeBuf,
                                sizeof(codeBuf) / sizeof(codeBuf[0]));
  NdbQueryBuilder *qb = NdbQueryBuilder::create();
  if (qb == nullptr) {
    printf("FAILED (NdbQueryBuilder::create)\n");
    return -1;
  }
  const bool ctesDefined =
      (shape.singleGroup
           ? btDefineSingleGroupCte(qb, srcTab, cteAgg0, 0, bodyFilter)
           : btDefineCte(qb, srcTab, cteAgg0, 0)) &&
      (shape.kind != MOVE_BETWEEN_CTES || btDefineCte(qb, srcTab, cteAgg1, 1));
  if (!ctesDefined) {
    qb->destroy();
    return -1;
  }

  const NdbQueryTableScanOperationDef *p = qb->scanTable(parentTab);
  if (p == nullptr) {
    printf("FAILED (scanTable: %s)\n", qb->getNdbError().message);
    qb->destroy();
    return -1;
  }
  const NdbQueryOperand *refKey[] = { qb->linkedValue(p, "ref"), nullptr };
  const NdbQueryOperand *idKey[] = { qb->linkedValue(p, "id"), nullptr };
  const NdbLinkedOperand *pCls = qb->linkedValue(p, "cls");
  if (refKey[0] == nullptr || idKey[0] == nullptr || pCls == nullptr) {
    printf("FAILED (linkedValue p: %s)\n", qb->getNdbError().message);
    qb->destroy();
    return -1;
  }

  bool built = false;
  Uint32 opsAfterRoot = 0;
  if (shape.kind == MOVE_LEAF) {
    /* p -> d -> m, m the leaf */
    NdbQueryOptions dOpts;
    const NdbQueryOperationDef *d =
        btMoveOptions(dOpts, false, nullptr, nullptr, nullptr)
            ? qb->readTuple(srcTab, idKey, &dOpts) : nullptr;
    const NdbLinkedOperand *dVal =
        d != nullptr ? qb->linkedValue(d, "val") : nullptr;
    const NdbLinkedOperand *proj[] = { pCls, dVal, nullptr };
    NdbQueryOptions mOpts;
    built = dVal != nullptr &&
            btMoveOptions(mOpts, shape.cteLeft, d, proj, &mainAgg) &&
            qb->lookupCte(0, 2, virtTab, refKey, &mOpts) != nullptr;
    opsAfterRoot = 2;
  } else if (shape.kind == MOVE_BETWEEN_CTES) {
    /* p -> m1 -> d -> m2, m2 the leaf */
    NdbQueryOptions m1Opts;
    const NdbQueryOperationDef *m1 =
        btMoveOptions(m1Opts, false, nullptr, nullptr, nullptr)
            ? qb->lookupCte(0, 2, virtTab, refKey, &m1Opts) : nullptr;
    NdbQueryOptions dOpts;
    const NdbQueryOperationDef *d =
        m1 != nullptr && btMoveOptions(dOpts, false, m1, nullptr, nullptr)
            ? qb->readTuple(srcTab, idKey, &dOpts) : nullptr;
    const NdbLinkedOperand *m1Total =
        m1 != nullptr ? qb->linkedValue(m1, "total") : nullptr;
    const NdbLinkedOperand *dVal =
        d != nullptr ? qb->linkedValue(d, "val") : nullptr;
    /* An operand binds to one key only: m2 needs its own p.id, d has
     * bound idKey */
    const NdbQueryOperand *m2Key[] = { qb->linkedValue(p, "id"), nullptr };
    const NdbLinkedOperand *proj[] = { pCls, m1Total, dVal, nullptr };
    NdbQueryOptions m2Opts;
    built = m1Total != nullptr && dVal != nullptr && m2Key[0] != nullptr &&
            btMoveOptions(m2Opts, shape.cteLeft, d, proj, &mainAgg) &&
            qb->lookupCte(1, 2, virtTab, m2Key, &m2Opts) != nullptr;
    opsAfterRoot = 3;
  } else {
    /* p -> d -> m -> x, x the leaf */
    NdbQueryOptions dOpts;
    const NdbQueryOperationDef *d =
        btMoveOptions(dOpts, false, nullptr, nullptr, nullptr)
            ? qb->readTuple(srcTab, idKey, &dOpts) : nullptr;
    NdbQueryOptions mOpts;
    const NdbQueryOperationDef *m =
        d != nullptr && btMoveOptions(mOpts, shape.cteLeft, d, nullptr, nullptr)
            ? qb->lookupCte(0, 2, virtTab, refKey, &mOpts) : nullptr;
    const NdbLinkedOperand *dVal =
        d != nullptr ? qb->linkedValue(d, "val") : nullptr;
    const NdbLinkedOperand *mTotal =
        m != nullptr ? qb->linkedValue(m, "total") : nullptr;
    /* LEFT m: x LEFT, keyed on m.grp, below m as its key source; INNER
     * m: x INNER, keyed on p.id, pinned below m */
    const NdbQueryOperand *xKey[] = {
        m == nullptr       ? nullptr
        : shape.cteLeft    ? qb->linkedValue(m, "grp")
                           : qb->linkedValue(p, "id"),
        nullptr
    };
    const NdbLinkedOperand *proj[] = { pCls, dVal, mTotal, nullptr };
    NdbQueryOptions xOpts;
    built = dVal != nullptr && mTotal != nullptr && xKey[0] != nullptr &&
            btMoveOptions(xOpts, shape.cteLeft, shape.cteLeft ? nullptr : m,
                          proj, &mainAgg) &&
            qb->readTuple(srcTab, xKey, &xOpts) != nullptr;
    opsAfterRoot = 3;
  }
  if (!built) {
    printf("FAILED (build: %s)\n", qb->getNdbError().message);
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
  return btRunMoveQuery(ndb, queryDef,
                        queryDef->getNoOfOperations() - 1 - opsAfterRoot,
                        btMoveNumValues(shape), res);
}

/* Runs queryDef with the root scan, operation rootOpNo, in batches of
 * BT_ROOT_BATCH rows, and reads its groups into res: p.cls, COUNT(*),
 * then COUNT and SUM of numValues values.  queryDef is destroyed.  0 =
 * result in res, -1 = FAILED printed. */
static int
btRunMoveQuery(Ndb *ndb, const NdbQueryDef *queryDef, Uint32 rootOpNo,
               Uint32 numValues, BtMoveResult res[BT_CLASSES])
{
  btMoveClear(res);
  NdbTransaction *trans = ndb->startTransaction();
  if (trans == nullptr) {
    printf("FAILED (startTransaction: %s)\n", ndb->getNdbError().message);
    queryDef->destroy();
    return -1;
  }
  NdbQuery *query = trans->createQuery(queryDef);
  if (query == nullptr) {
    printf("FAILED (createQuery: %s)\n", trans->getNdbError().message);
    trans->close(); queryDef->destroy();
    return -1;
  }
  NdbQueryOperation *rootOp = query->getQueryOperation(rootOpNo);
  if (rootOp == nullptr || rootOp->setBatchSize(BT_ROOT_BATCH) != 0) {
    printf("FAILED (setBatchSize: %s)\n", query->getNdbError().message);
    trans->close(); queryDef->destroy();
    return -1;
  }
  if (trans->execute(NdbTransaction::NoCommit) != 0) {
    printf("FAILED (execute: %s)\n", trans->getNdbError().message);
    trans->close(); queryDef->destroy();
    return -1;
  }
  NdbQuery::NextResultOutcome outcome;
  while ((outcome = query->nextResult(true)) == NdbQuery::NextResult_gotRow) {}
  if (outcome == NdbQuery::NextResult_error) {
    printf("FAILED (nextResult: %d %s)\n", query->getNdbError().code,
           query->getNdbError().message);
    query->close(); trans->close(); queryDef->destroy();
    return -1;
  }
  NdbAggregator *resultAgg = query->getAggregator();
  if (resultAgg == nullptr) {
    printf("FAILED (getAggregator)\n");
    query->close(); trans->close(); queryDef->destroy();
    return -1;
  }
  int rc = 0;
  for (NdbAggregator::ResultRecord rec = resultAgg->FetchResultRecord();
       !rec.end(); rec = resultAgg->FetchResultRecord()) {
    const Int32 c = rec.FetchGroupbyColumn().data_int32();
    if (c < 0 || c >= Int32(BT_CLASSES) || res[c].seen) {
      printf("FAILED (unexpected group cls=%d)\n", c);
      rc = -1;
      break;
    }
    BtMoveResult &r = res[c];
    r.seen = true;
    r.rows = rec.FetchAggregationResult().data_int64();
    for (Uint32 v = 0; v < numValues; v++) {
      r.hits[v] = rec.FetchAggregationResult().data_int64();
      NdbAggregator::Result s = rec.FetchAggregationResult();
      r.sumNull[v] = s.is_null();
      r.sum[v] = r.sumNull[v] ? 0 : s.data_int64();
    }
    V("  cls=%d COUNT(*)=%lld", c, (long long)r.rows);
    for (Uint32 v = 0; v < numValues; v++) {
      V(" %lld/%lld%s", (long long)r.hits[v], (long long)r.sum[v],
        r.sumNull[v] ? "(NULL)" : "");
    }
    V("\n");
  }
  query->close();
  trans->close();
  queryDef->destroy();
  return rc;
}

static int
runMoveShapes(Ndb *ndb, const char *tag, const BtMoveShape *shapes,
              Uint32 count)
{
  for (Uint32 s = 0; s < count; s++) {
    const BtMoveShape &shape = shapes[s];
    BtMoveResult exp[BT_CLASSES];
    BtMoveResult act[BT_CLASSES];
    btMoveExpected(shape, exp);
    if (runMoveQuery(ndb, shape, act) != 0) {
      return -1;
    }
    const char *tree =
        shape.kind == MOVE_LEAF ? "p -> d -> m"
        : shape.kind == MOVE_BETWEEN_CTES ? "p -> m1 -> d -> m2"
        : "p -> d -> m -> x";
    char what[160];
    snprintf(what, sizeof(what), "%s %s, %s CTE lookup%s", tag, tree,
             shape.cteLeft ? "LEFT" : "INNER",
             shape.singleGroup ? ", single-group CTE" : "");
    if (btMoveCompare(what, shape, exp, act) != 0) {
      return -1;
    }
  }
  return 0;
}

static const BtMoveShape g_cteMovedLeaf[] = {
    { MOVE_LEAF, /*cteLeft=*/false, /*singleGroup=*/false },
    { MOVE_LEAF, /*cteLeft=*/true,  /*singleGroup=*/false },
};
static const BtMoveShape g_cteMovedBetween[] = {
    { MOVE_BETWEEN_CTES, /*cteLeft=*/false, /*singleGroup=*/false },
    { MOVE_BETWEEN_CTES, /*cteLeft=*/true,  /*singleGroup=*/false },
};
static const BtMoveShape g_cteMovedMiddle[] = {
    { MOVE_MIDDLE, /*cteLeft=*/false, /*singleGroup=*/false },
    { MOVE_MIDDLE, /*cteLeft=*/true,  /*singleGroup=*/false },
};
static const BtMoveShape g_cteMovedSingleGroup[] = {
    { MOVE_LEAF,   /*cteLeft=*/false, /*singleGroup=*/true },
    { MOVE_LEAF,   /*cteLeft=*/true,  /*singleGroup=*/true },
    { MOVE_MIDDLE, /*cteLeft=*/false, /*singleGroup=*/true },
    { MOVE_MIDDLE, /*cteLeft=*/true,  /*singleGroup=*/true },
};

static int
testCteLookupMovedLeaf(Ndb *ndb, MYSQL * /*conn*/)
{
  printf("Test 18: CTE lookup leaf below a real-table lookup ... ");
  fflush(stdout);
  if (runMoveShapes(ndb, "Test 18", g_cteMovedLeaf, 2) != 0) {
    return -1;
  }
  printf("OK (INNER and LEFT CTE lookup)\n");
  return 0;
}

static int
testCteLookupMovedBetweenCtes(Ndb *ndb, MYSQL * /*conn*/)
{
  printf("Test 19: real-table lookup between two CTE lookups ... ");
  fflush(stdout);
  if (runMoveShapes(ndb, "Test 19", g_cteMovedBetween, 2) != 0) {
    return -1;
  }
  printf("OK (INNER and LEFT second CTE lookup)\n");
  return 0;
}

static int
testCteLookupMovedMiddle(Ndb *ndb, MYSQL * /*conn*/)
{
  printf("Test 20: CTE lookup below a real-table lookup, a leaf below "
         "it ... ");
  fflush(stdout);
  if (runMoveShapes(ndb, "Test 20", g_cteMovedMiddle, 2) != 0) {
    return -1;
  }
  printf("OK (INNER and LEFT CTE lookup)\n");
  return 0;
}

static int
testCteLookupMovedSingleGroup(Ndb *ndb, MYSQL * /*conn*/)
{
  printf("Test 21: Tests 18 and 20 with a single-group CTE (per row) ... ");
  fflush(stdout);
  if (runMoveShapes(ndb, "Test 21", g_cteMovedSingleGroup, 4) != 0) {
    return -1;
  }
  printf("OK\n");
  return 0;
}

static int
testCteLookupMovedCap2(Ndb *ndb, MYSQL * /*conn*/)
{
  printf("Test 22: Tests 18-20, 2 keys per batch (%d) ... ",
         ERR_CTE_BATCH_CAP_2);
  fflush(stdout);
  NdbRestarter restarter(g_connectString);
  if (restarter.insertErrorInAllNodes(ERR_CTE_BATCH_CAP_2) != 0) {
    printf("FAILED (insertErrorInAllNodes %d)\n", ERR_CTE_BATCH_CAP_2);
    return -1;
  }
  int rc = runMoveShapes(ndb, "Test 22", g_cteMovedLeaf, 2);
  if (rc == 0) {
    rc = runMoveShapes(ndb, "Test 22", g_cteMovedBetween, 2);
  }
  if (rc == 0) {
    rc = runMoveShapes(ndb, "Test 22", g_cteMovedMiddle, 2);
  }
  if (restarter.insertErrorInAllNodes(0) != 0) {
    printf("FAILED (clearing the error insert)\n");
    return -1;
  }
  if (rc != 0) return -1;
  printf("OK\n");
  return 0;
}

/* ------------------------------------------------------------------ */
/* Tests 23-29 (RONDB-1124, star_schema_chain_plan.md §4.6, Phase 4):  */
/* the chains chainForAggregation makes, in the body of a CTE.  The    */
/* main query scans the CTE:                                           */
/*   WITH b AS (SELECT p.cls, COUNT(*), COUNT(v0), SUM(v0), ...,       */
/*                     COUNT(v2), SUM(v2)                              */
/*              FROM oj_bt_parent p JOIN ... GROUP BY p.cls)           */
/*   SELECT * FROM b;                                                  */
/* Each op is pinned below the one before it, also when its key comes  */
/* from p, and the last op is the body's aggregation leaf, which reads */
/* the tables above it through linked projections:                     */
/*                                                                     */
/*   Test 23 BODY_LOOKUPS, Phase 1a:                                   */
/*     p -> d(pk = p.ref) -> e(pk = p.id)        v: d.val e.val p.id   */
/*   Test 24 BODY_SCAN_BELOW_LOOKUP, Phase 2(a):                       */
/*     p -> d(pk = p.id) -> s(grp = p.ref)       v: d.val s.val p.id   */
/*   Test 25 BODY_LOOKUP_BELOW_SCAN, Phase 2(b):                       */
/*     p -> s(grp = p.ref) -> e(pk = p.id)       v: s.val e.val p.id   */
/*   Test 26 BODY_SCAN_BELOW_SCAN, Phase 2(c):                         */
/*     p -> s1(grp = p.ref) -> s2(grp = p.id)    v: s1.val s2.val p.id */
/*   Test 27 BODY_LEFT_MIDDLE, a LEFT lookup in the middle below a     */
/*     scan, whose NULL rows come from DBSPJ's sweep:                  */
/*     p -> s(grp = p.ref) -> e(pk = p.id, LEFT)                       */
/*       -> f(pk = e.grp, LEFT)                  v: s.val e.val f.val  */
/*   Test 28 BODY_LOOKUP_BELOW_CTE, Phase 3:                           */
/*     p -> m(cte0 on p.ref) -> e(pk = p.id)     v: m.total e.val p.id */
/*   Test 29 BODY_CTE_BELOW_LOOKUP, Phase 3, second half:              */
/*     p -> d(pk = p.id) -> m(cte0 on p.ref)     v: d.val m.total p.id */
/*                                                                     */
/* d, e and f are readTuples of oj_bt_src; s, s1 and s2 equality scans */
/* of its ordered index on grp (the rows grp and grp + 500 for a grp   */
/* below 500, none above); m a lookup of cte0, one per row in a CTE    */
/* body.  pk = p.id finds a row for the ids 0..999, pk = p.ref always, */
/* grp = p.ref none for the refs 500..549 and 600..649.  The leaf is   */
/* INNER or LEFT (Test 27: e and f LEFT), the ops above it INNER.  The */
/* body's scan of p reads 3000 rows in batches of 64.  Expected        */
/* results are computed from the data.                                 */
/* ------------------------------------------------------------------ */

enum BtBodyKind {
  BODY_LOOKUPS,
  BODY_SCAN_BELOW_LOOKUP,
  BODY_LOOKUP_BELOW_SCAN,
  BODY_SCAN_BELOW_SCAN,
  BODY_LEFT_MIDDLE,
  BODY_LOOKUP_BELOW_CTE,
  BODY_CTE_BELOW_LOOKUP,
  BODY_LEFT_BELOW_ROOT
};

struct BtBodyShape {
  BtBodyKind kind;
  bool left;  // the leaf LEFT (BODY_LEFT_MIDDLE, BODY_LEFT_BELOW_ROOT:
              // e and f, always)
};

/* cls and the seven aggregates of the body's CTE (oj_bt_body_virtual) */
static const Uint32 BT_BODY_COLS = 8;

static const char *
btBodyTree(BtBodyKind kind)
{
  switch (kind) {
    case BODY_LOOKUPS:           return "p -> d -> e";
    case BODY_SCAN_BELOW_LOOKUP: return "p -> d -> s";
    case BODY_LOOKUP_BELOW_SCAN: return "p -> s -> e";
    case BODY_SCAN_BELOW_SCAN:   return "p -> s1 -> s2";
    case BODY_LEFT_MIDDLE:       return "p -> s -> e -> f";
    case BODY_LOOKUP_BELOW_CTE:  return "p -> m -> e";
    case BODY_CTE_BELOW_LOOKUP:  return "p -> d -> m";
    case BODY_LEFT_BELOW_ROOT:   return "p -> e -> f";
  }
  return "?";
}

static const char *
btBodyValueName(BtBodyKind kind, Uint32 v)
{
  static const char *const names[][BT_MOVE_VALUES] = {
      { "d.val", "e.val", "p.id" },     // BODY_LOOKUPS
      { "d.val", "s.val", "p.id" },     // BODY_SCAN_BELOW_LOOKUP
      { "s.val", "e.val", "p.id" },     // BODY_LOOKUP_BELOW_SCAN
      { "s1.val", "s2.val", "p.id" },   // BODY_SCAN_BELOW_SCAN
      { "s.val", "e.val", "f.val" },    // BODY_LEFT_MIDDLE
      { "m.total", "e.val", "p.id" },   // BODY_LOOKUP_BELOW_CTE
      { "d.val", "m.total", "p.id" },   // BODY_CTE_BELOW_LOOKUP
      { "e.val", "f.val", "p.id" },     // BODY_LEFT_BELOW_ROOT
  };
  return names[kind][v];
}

/* One row of the body's join, its values present or NULL. */
static void
btBodyAddRow(BtMoveResult &r, bool have0, Int64 val0, bool have1,
             Int64 val1, bool have2, Int64 val2)
{
  const bool have[BT_MOVE_VALUES] = { have0, have1, have2 };
  const Int64 val[BT_MOVE_VALUES] = { val0, val1, val2 };
  r.seen = true;
  r.rows++;
  for (Uint32 v = 0; v < BT_MOVE_VALUES; v++) {
    if (have[v]) {
      r.hits[v]++;
      r.sum[v] += val[v];
      r.sumNull[v] = false;
    }
  }
}

static void
btBodyExpected(const BtBodyShape &shape, BtMoveResult exp[BT_CLASSES])
{
  btMoveClear(exp);
  for (Uint32 id = 0; id < BT_PARENT_ROWS; id++) {
    const Int32 ref = btParentRef(id);
    const Int64 pid = Int64(id);
    const bool idHit = id < BT_SRC_ROWS;          // pk = p.id
    const bool refScan = ref < Int32(BT_GROUPS);  // grp = p.ref: 2 rows
    const bool idScan = id < BT_GROUPS;           // grp = p.id: 2 rows
    const bool cteHit = ref >= 0 && ref < Int32(BT_GROUPS);
    BtMoveResult &r = exp[id % BT_CLASSES];
    switch (shape.kind) {
      case BODY_LOOKUPS:
        /* d (pk = p.ref) always finds its row, d.val = p.ref */
        if (idHit || shape.left) {
          btBodyAddRow(r, true, ref, idHit, pid, true, pid);
        }
        break;
      case BODY_SCAN_BELOW_LOOKUP:
        if (!idHit) break;  // d INNER
        if (!refScan) {
          if (shape.left) btBodyAddRow(r, true, pid, false, 0, true, pid);
          break;
        }
        for (Uint32 k = 0; k < 2; k++) {
          btBodyAddRow(r, true, pid, true, ref + Int64(k * BT_GROUPS), true,
                       pid);
        }
        break;
      case BODY_LOOKUP_BELOW_SCAN:
        if (!refScan) break;  // s INNER
        for (Uint32 k = 0; k < 2 && (idHit || shape.left); k++) {
          btBodyAddRow(r, true, ref + Int64(k * BT_GROUPS), idHit, pid, true,
                       pid);
        }
        break;
      case BODY_SCAN_BELOW_SCAN:
        if (!refScan) break;  // s1 INNER
        for (Uint32 k1 = 0; k1 < 2; k1++) {
          const Int64 v1 = ref + Int64(k1 * BT_GROUPS);
          if (!idScan) {
            if (shape.left) btBodyAddRow(r, true, v1, false, 0, true, pid);
            continue;
          }
          for (Uint32 k2 = 0; k2 < 2; k2++) {
            btBodyAddRow(r, true, v1, true, pid + Int64(k2 * BT_GROUPS),
                         true, pid);
          }
        }
        break;
      case BODY_LEFT_MIDDLE:
        if (!refScan) break;  // s INNER
        /* f.pk = e.grp = p.id % 500: f finds a row when e does */
        for (Uint32 k = 0; k < 2; k++) {
          btBodyAddRow(r, true, ref + Int64(k * BT_GROUPS), idHit, pid,
                       idHit, Int64(id % BT_GROUPS));
        }
        break;
      case BODY_LOOKUP_BELOW_CTE:
        if (!cteHit) break;  // m INNER
        if (idHit || shape.left) {
          btBodyAddRow(r, true, btTotal(ref), idHit, pid, true, pid);
        }
        break;
      case BODY_CTE_BELOW_LOOKUP:
        if (!idHit) break;  // d INNER
        if (cteHit || shape.left) {
          btBodyAddRow(r, true, pid, cteHit, cteHit ? btTotal(ref) : 0,
                       true, pid);
        }
        break;
      case BODY_LEFT_BELOW_ROOT:
        /* f.pk = e.grp = p.id % 500: f finds a row when e does */
        btBodyAddRow(r, idHit, pid, idHit, Int64(id % BT_GROUPS), true, pid);
        break;
    }
  }
}

/* Compares the groups of exp and act, BT_MOVE_VALUES values named by
 * names.  0 = the same, -1 = FAILED printed. */
static int
btValuesCompare(const char *what, const char *const names[BT_MOVE_VALUES],
                const BtMoveResult exp[BT_CLASSES],
                const BtMoveResult act[BT_CLASSES])
{
  for (Uint32 c = 0; c < BT_CLASSES; c++) {
    const BtMoveResult &e = exp[c];
    const BtMoveResult &a = act[c];
    bool same = e.seen == a.seen && (!e.seen || e.rows == a.rows);
    for (Uint32 v = 0; same && e.seen && v < BT_MOVE_VALUES; v++) {
      same = e.hits[v] == a.hits[v] && e.sumNull[v] == a.sumNull[v] &&
             (e.sumNull[v] || e.sum[v] == a.sum[v]);
    }
    if (same) continue;
    printf("FAILED (%s: class %u: expected seen=%d rows=%lld, got seen=%d "
           "rows=%lld", what, c, e.seen ? 1 : 0, (long long)e.rows,
           a.seen ? 1 : 0, (long long)a.rows);
    for (Uint32 v = 0; v < BT_MOVE_VALUES; v++) {
      printf("; %s expected %lld/%lld%s got %lld/%lld%s",
             names[v], (long long)e.hits[v],
             (long long)e.sum[v], e.sumNull[v] ? "(NULL)" : "",
             (long long)a.hits[v], (long long)a.sum[v],
             a.sumNull[v] ? "(NULL)" : "");
    }
    printf(")\n");
    return -1;
  }
  return 0;
}

static int
btBodyCompare(const char *what, const BtBodyShape &shape,
              const BtMoveResult exp[BT_CLASSES],
              const BtMoveResult act[BT_CLASSES])
{
  const char *const names[BT_MOVE_VALUES] = {
      btBodyValueName(shape.kind, 0), btBodyValueName(shape.kind, 1),
      btBodyValueName(shape.kind, 2) };
  return btValuesCompare(what, names, exp, act);
}

/* The leaf's aggregation: GroupByLinked(0, p.cls), COUNT(*) from
 * LoadUint64, then COUNT and SUM of the three values of
 * btBodyValueName.  The leaf's linked buffer holds its linked
 * projections in the order of addLinkedProjection (p.cls first), then,
 * on the CTE leaf, its own grp and total:
 *   BODY_LEFT_MIDDLE       p.cls, s.val, e.val; f.val is LoadColumn
 *   BODY_LOOKUP_BELOW_CTE  p.cls, m.total, p.id; e.val is LoadColumn
 *   BODY_CTE_BELOW_LOOKUP  p.cls, d.val, p.id, | m.grp, m.total
 *   the others             p.cls, X.val, p.id; the leaf's val is
 *                          LoadColumn */
static bool
btBodyBuildAgg(const BtBodyShape &shape, NdbAggregator &agg,
               const NdbDictionary::Column *clsCol,
               const NdbDictionary::Column *idCol,
               const NdbDictionary::Column *valCol,
               const NdbDictionary::Column *totalCol)
{
  if (!agg.GroupByLinked(0, clsCol) || !agg.LoadUint64(1, 0)) return false;
  bool ok = false;
  switch (shape.kind) {
    case BODY_LEFT_MIDDLE:
      ok = agg.LoadLinkedColumn(1, 1, valCol) &&
           agg.LoadLinkedColumn(2, 2, valCol) &&
           agg.LoadColumn("val", 3);
      break;
    case BODY_LOOKUP_BELOW_CTE:
      ok = agg.LoadLinkedColumn(1, 1, totalCol) &&
           agg.LoadColumn("val", 2) &&
           agg.LoadLinkedColumn(2, 3, idCol);
      break;
    case BODY_CTE_BELOW_LOOKUP:
      ok = agg.LoadLinkedColumn(1, 1, valCol) &&
           agg.LoadLinkedColumn(4, 2, totalCol) &&
           agg.LoadLinkedColumn(2, 3, idCol);
      break;
    default:
      ok = agg.LoadLinkedColumn(1, 1, valCol) &&
           agg.LoadColumn("val", 2) &&
           agg.LoadLinkedColumn(2, 3, idCol);
      break;
  }
  if (!ok || !agg.Count(0, 0)) return false;
  for (Uint32 v = 0; v < BT_MOVE_VALUES; v++) {
    if (!agg.Count(1 + 2 * v, v + 1) || !agg.Sum(2 + 2 * v, v + 1)) {
      return false;
    }
  }
  return agg.Finalize();
}

/* The ops of a body: a readTuple of oj_bt_src on pk, an equality scan of
 * its index on grp, and a lookup of cte0, each keyed on keyCol of keyOp
 * and pinned below parent, INNER unless left; projections and agg on
 * the leaf only.  A new linked value for each key: an operand binds to
 * one column.  nullptr = failed. */
static const NdbQueryOperationDef *
btBodyLookup(NdbQueryBuilder *qb, const NdbDictionary::Table *srcTab,
             const NdbQueryOperationDef *keyOp, const char *keyCol,
             const NdbQueryOperationDef *parent, bool left,
             const NdbLinkedOperand *const *projections,
             const NdbAggregator *agg)
{
  const NdbQueryOperand *key[] = { qb->linkedValue(keyOp, keyCol), nullptr };
  NdbQueryOptions opts;
  if (key[0] == nullptr ||
      !btMoveOptions(opts, left, parent, projections, agg)) {
    return nullptr;
  }
  return qb->readTuple(srcTab, key, &opts);
}

static const NdbQueryOperationDef *
btBodyScan(NdbQueryBuilder *qb, const NdbDictionary::Table *srcTab,
           const NdbDictionary::Index *grpIdx,
           const NdbQueryOperationDef *keyOp, const char *keyCol,
           const NdbQueryOperationDef *parent, bool left,
           const NdbLinkedOperand *const *projections,
           const NdbAggregator *agg)
{
  const NdbQueryOperand *key[] = { qb->linkedValue(keyOp, keyCol), nullptr };
  NdbQueryOptions opts;
  if (key[0] == nullptr ||
      !btMoveOptions(opts, left, parent, projections, agg)) {
    return nullptr;
  }
  const NdbQueryIndexBound bound(key);
  return qb->scanIndex(grpIdx, srcTab, &bound, &opts);
}

static const NdbQueryOperationDef *
btBodyCteLookup(NdbQueryBuilder *qb, const NdbDictionary::Table *virtTab,
                const NdbQueryOperationDef *keyOp, const char *keyCol,
                const NdbQueryOperationDef *parent, bool left,
                const NdbLinkedOperand *const *projections,
                const NdbAggregator *agg)
{
  const NdbQueryOperand *key[] = { qb->linkedValue(keyOp, keyCol), nullptr };
  NdbQueryOptions opts;
  if (key[0] == nullptr ||
      !btMoveOptions(opts, left, parent, projections, agg)) {
    return nullptr;
  }
  return qb->lookupCte(0, 2, virtTab, key, &opts);
}

/* The leaf's projections p.cls, a.aCol, b.bCol.  false = failed. */
static bool
btBodyProjections(NdbQueryBuilder *qb, const NdbQueryOperationDef *p,
                  const NdbQueryOperationDef *a, const char *aCol,
                  const NdbQueryOperationDef *b, const char *bCol,
                  const NdbLinkedOperand *proj[4])
{
  proj[0] = qb->linkedValue(p, "cls");
  proj[1] = qb->linkedValue(a, aCol);
  proj[2] = qb->linkedValue(b, bCol);
  proj[3] = nullptr;
  return proj[0] != nullptr && proj[1] != nullptr && proj[2] != nullptr;
}

/* The body's ops below its scan p.  true = built. */
static bool
btBodyChain(NdbQueryBuilder *qb, const BtBodyShape &shape,
            const NdbDictionary::Table *srcTab,
            const NdbDictionary::Table *virtTab,
            const NdbDictionary::Index *grpIdx,
            const NdbQueryOperationDef *p, const NdbAggregator &agg)
{
  const NdbLinkedOperand *proj[4];
  const bool left = shape.left;
  switch (shape.kind) {
    case BODY_LOOKUPS: {
      const NdbQueryOperationDef *d =
          btBodyLookup(qb, srcTab, p, "ref", p, false, nullptr, nullptr);
      return d != nullptr &&
             btBodyProjections(qb, p, d, "val", p, "id", proj) &&
             btBodyLookup(qb, srcTab, p, "id", d, left, proj, &agg) !=
                 nullptr;
    }
    case BODY_SCAN_BELOW_LOOKUP: {
      const NdbQueryOperationDef *d =
          btBodyLookup(qb, srcTab, p, "id", p, false, nullptr, nullptr);
      return d != nullptr &&
             btBodyProjections(qb, p, d, "val", p, "id", proj) &&
             btBodyScan(qb, srcTab, grpIdx, p, "ref", d, left, proj, &agg) !=
                 nullptr;
    }
    case BODY_LOOKUP_BELOW_SCAN: {
      const NdbQueryOperationDef *s = btBodyScan(
          qb, srcTab, grpIdx, p, "ref", p, false, nullptr, nullptr);
      return s != nullptr &&
             btBodyProjections(qb, p, s, "val", p, "id", proj) &&
             btBodyLookup(qb, srcTab, p, "id", s, left, proj, &agg) !=
                 nullptr;
    }
    case BODY_SCAN_BELOW_SCAN: {
      const NdbQueryOperationDef *s1 = btBodyScan(
          qb, srcTab, grpIdx, p, "ref", p, false, nullptr, nullptr);
      return s1 != nullptr &&
             btBodyProjections(qb, p, s1, "val", p, "id", proj) &&
             btBodyScan(qb, srcTab, grpIdx, p, "id", s1, left, proj, &agg) !=
                 nullptr;
    }
    case BODY_LEFT_MIDDLE: {
      const NdbQueryOperationDef *s = btBodyScan(
          qb, srcTab, grpIdx, p, "ref", p, false, nullptr, nullptr);
      const NdbQueryOperationDef *e =
          s != nullptr
              ? btBodyLookup(qb, srcTab, p, "id", s, true, nullptr, nullptr)
              : nullptr;
      return e != nullptr &&
             btBodyProjections(qb, p, s, "val", e, "val", proj) &&
             btBodyLookup(qb, srcTab, e, "grp", e, true, proj, &agg) !=
                 nullptr;
    }
    case BODY_LOOKUP_BELOW_CTE: {
      const NdbQueryOperationDef *m =
          btBodyCteLookup(qb, virtTab, p, "ref", p, false, nullptr, nullptr);
      return m != nullptr &&
             btBodyProjections(qb, p, m, "total", p, "id", proj) &&
             btBodyLookup(qb, srcTab, p, "id", m, left, proj, &agg) !=
                 nullptr;
    }
    case BODY_CTE_BELOW_LOOKUP: {
      const NdbQueryOperationDef *d =
          btBodyLookup(qb, srcTab, p, "id", p, false, nullptr, nullptr);
      return d != nullptr &&
             btBodyProjections(qb, p, d, "val", p, "id", proj) &&
             btBodyCteLookup(qb, virtTab, p, "ref", d, left, proj, &agg) !=
                 nullptr;
    }
    case BODY_LEFT_BELOW_ROOT: {
      const NdbQueryOperationDef *e =
          btBodyLookup(qb, srcTab, p, "id", p, true, nullptr, nullptr);
      return e != nullptr &&
             btBodyProjections(qb, p, e, "val", p, "id", proj) &&
             btBodyLookup(qb, srcTab, e, "grp", e, true, proj, &agg) !=
                 nullptr;
    }
  }
  return false;
}

static int btRunBodyQuery(Ndb *ndb, const NdbQueryDef *queryDef,
                          Uint32 bodyRootOpNo, BtMoveResult res[BT_CLASSES]);

/* 0 = result in res, -1 = FAILED printed. */
static int
runBodyQuery(Ndb *ndb, const BtBodyShape &shape, BtMoveResult res[BT_CLASSES])
{
  btMoveClear(res);
  NdbDictionary::Dictionary *dict = ndb->getDictionary();
  dict->invalidateTable(BT_SRC_TABLE);
  dict->invalidateTable(BT_VIRT_TABLE);
  dict->invalidateTable(BT_PARENT_TABLE);
  dict->invalidateTable(BT_BODY_VIRT_TABLE);
  const NdbDictionary::Table *srcTab    = dict->getTable(BT_SRC_TABLE);
  const NdbDictionary::Table *virtTab   = dict->getTable(BT_VIRT_TABLE);
  const NdbDictionary::Table *parentTab = dict->getTable(BT_PARENT_TABLE);
  const NdbDictionary::Table *bodyTab   = dict->getTable(BT_BODY_VIRT_TABLE);
  const NdbDictionary::Index *grpIdx =
      dict->getIndex(BT_SRC_GRP_INDEX, BT_SRC_TABLE);
  if (srcTab == nullptr || virtTab == nullptr || parentTab == nullptr ||
      bodyTab == nullptr || grpIdx == nullptr) {
    printf("FAILED (table or index lookup: %s)\n",
           dict->getNdbError().message);
    return -1;
  }

  const bool usesCte0 = shape.kind == BODY_LOOKUP_BELOW_CTE ||
                        shape.kind == BODY_CTE_BELOW_LOOKUP;
  const bool cteLeaf = shape.kind == BODY_CTE_BELOW_LOOKUP;
  const NdbDictionary::Table *leafTab = cteLeaf ? virtTab : srcTab;
  NdbAggregator cteAgg0(srcTab);
  if (usesCte0 && !buildCteAgg(cteAgg0)) {
    printf("FAILED (cteAgg build)\n");
    return -1;
  }
  NdbAggregator bodyAgg(leafTab);
  if (!btBodyBuildAgg(shape, bodyAgg, parentTab->getColumn("cls"),
                      parentTab->getColumn("id"), srcTab->getColumn("val"),
                      virtTab->getColumn("total"))) {
    printf("FAILED (bodyAgg: %s)\n", bodyAgg.GetError().err_msg_);
    return -1;
  }

  NdbQueryBuilder *qb = NdbQueryBuilder::create();
  if (qb == nullptr) {
    printf("FAILED (NdbQueryBuilder::create)\n");
    return -1;
  }
  if (usesCte0 && !btDefineCte(qb, srcTab, cteAgg0, 0)) {
    qb->destroy();
    return -1;
  }
  /* The body's CTE follows cte0, or is the only one. */
  const Uint32 bodyCteId = usesCte0 ? 1 : 0;
  qb->beginCteSubtree(bodyCteId);
  const NdbQueryTableScanOperationDef *p = qb->scanTable(parentTab);
  if (p == nullptr ||
      !btBodyChain(qb, shape, srcTab, virtTab, grpIdx, p, bodyAgg)) {
    printf("FAILED (body build: %s)\n", qb->getNdbError().message);
    qb->destroy();
    return -1;
  }
  /* The position of the body's scan in the query, from its definition:
   * each CTE body follows an operation of its own (beginCteSubtree). */
  const Uint32 bodyRootOpNo = p->getOpNo();
  qb->endCteSubtree();
  if (qb->defineCte(bodyCteId, leafTab, bodyAgg,
                    /*depMask=*/usesCte0 ? 1 : 0) != 0) {
    printf("FAILED (defineCte %u: %s)\n", bodyCteId,
           qb->getNdbError().message);
    qb->destroy();
    return -1;
  }
  if (qb->scanCte(bodyCteId, BT_BODY_COLS, bodyTab, nullptr) == nullptr) {
    printf("FAILED (scanCte %u: %s)\n", bodyCteId, qb->getNdbError().message);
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
  return btRunBodyQuery(ndb, queryDef, bodyRootOpNo, res);
}

/* Runs queryDef with the body's scan, operation bodyRootOpNo, in batches
 * of BT_ROOT_BATCH rows, and reads the rows of the main query's scan of
 * the CTE into res.  queryDef is destroyed.  0 = result in res, -1 =
 * FAILED printed. */
static int
btRunBodyQuery(Ndb *ndb, const NdbQueryDef *queryDef, Uint32 bodyRootOpNo,
               BtMoveResult res[BT_CLASSES])
{
  static const char *const cols[BT_BODY_COLS] = {
      "cls", "cnt", "c0", "s0", "c1", "s1", "c2", "s2" };
  btMoveClear(res);
  NdbTransaction *trans = ndb->startTransaction();
  if (trans == nullptr) {
    printf("FAILED (startTransaction: %s)\n", ndb->getNdbError().message);
    queryDef->destroy();
    return -1;
  }
  NdbQuery *query = trans->createQuery(queryDef);
  if (query == nullptr) {
    printf("FAILED (createQuery: %s)\n", trans->getNdbError().message);
    trans->close(); queryDef->destroy();
    return -1;
  }
  NdbQueryOperation *bodyRoot = query->getQueryOperation(bodyRootOpNo);
  if (bodyRoot == nullptr || bodyRoot->setBatchSize(BT_ROOT_BATCH) != 0) {
    printf("FAILED (setBatchSize: %s)\n", query->getNdbError().message);
    trans->close(); queryDef->destroy();
    return -1;
  }
  NdbQueryOperation *mainOp =
      query->getQueryOperation(queryDef->getNoOfOperations() - 1);
  NdbRecAttr *ra[BT_BODY_COLS];
  for (Uint32 i = 0; i < BT_BODY_COLS; i++) {
    ra[i] = mainOp != nullptr ? mainOp->getValue(cols[i]) : nullptr;
    if (ra[i] == nullptr) {
      printf("FAILED (getValue %s: %s)\n", cols[i],
             query->getNdbError().message);
      trans->close(); queryDef->destroy();
      return -1;
    }
  }
  if (trans->execute(NdbTransaction::NoCommit) != 0) {
    printf("FAILED (execute: %s)\n", trans->getNdbError().message);
    trans->close(); queryDef->destroy();
    return -1;
  }
  int rc = 0;
  NdbQuery::NextResultOutcome outcome;
  while ((outcome = query->nextResult(true)) == NdbQuery::NextResult_gotRow) {
    const Int32 c = ra[0]->int32_value();
    if (c < 0 || c >= Int32(BT_CLASSES) || res[c].seen) {
      printf("FAILED (unexpected CTE row cls=%d)\n", c);
      rc = -1;
      break;
    }
    BtMoveResult &r = res[c];
    r.seen = true;
    r.rows = ra[1]->isNULL() ? -1 : ra[1]->int64_value();
    for (Uint32 v = 0; v < BT_MOVE_VALUES; v++) {
      const NdbRecAttr *hits = ra[2 + 2 * v];
      const NdbRecAttr *sum = ra[3 + 2 * v];
      r.hits[v] = hits->isNULL() ? -1 : hits->int64_value();
      r.sumNull[v] = sum->isNULL() != 0;
      r.sum[v] = r.sumNull[v] ? 0 : sum->int64_value();
    }
    V("  cls=%d COUNT(*)=%lld", c, (long long)r.rows);
    for (Uint32 v = 0; v < BT_MOVE_VALUES; v++) {
      V(" %lld/%lld%s", (long long)r.hits[v], (long long)r.sum[v],
        r.sumNull[v] ? "(NULL)" : "");
    }
    V("\n");
  }
  if (rc == 0 && outcome == NdbQuery::NextResult_error) {
    printf("FAILED (nextResult: %d %s)\n", query->getNdbError().code,
           query->getNdbError().message);
    rc = -1;
  }
  query->close();
  trans->close();
  queryDef->destroy();
  return rc;
}

static int
runBodyShapes(Ndb *ndb, const char *tag, const BtBodyShape *shapes,
              Uint32 count)
{
  for (Uint32 s = 0; s < count; s++) {
    const BtBodyShape &shape = shapes[s];
    BtMoveResult exp[BT_CLASSES];
    BtMoveResult act[BT_CLASSES];
    btBodyExpected(shape, exp);
    if (runBodyQuery(ndb, shape, act) != 0) {
      return -1;
    }
    char what[160];
    snprintf(what, sizeof(what), "%s CTE body %s, %s leaf", tag,
             btBodyTree(shape.kind), shape.left ? "LEFT" : "INNER");
    if (btBodyCompare(what, shape, exp, act) != 0) {
      return -1;
    }
  }
  return 0;
}

static const BtBodyShape g_bodyLookups[] = {
    { BODY_LOOKUPS, /*left=*/false },
    { BODY_LOOKUPS, /*left=*/true },
};
static const BtBodyShape g_bodyScanBelowLookup[] = {
    { BODY_SCAN_BELOW_LOOKUP, /*left=*/false },
    { BODY_SCAN_BELOW_LOOKUP, /*left=*/true },
};
static const BtBodyShape g_bodyLookupBelowScan[] = {
    { BODY_LOOKUP_BELOW_SCAN, /*left=*/false },
    { BODY_LOOKUP_BELOW_SCAN, /*left=*/true },
};
static const BtBodyShape g_bodyScanBelowScan[] = {
    { BODY_SCAN_BELOW_SCAN, /*left=*/false },
    { BODY_SCAN_BELOW_SCAN, /*left=*/true },
};
static const BtBodyShape g_bodyLeftMiddle[] = {
    { BODY_LEFT_MIDDLE, /*left=*/true },
};
static const BtBodyShape g_bodyLookupBelowCte[] = {
    { BODY_LOOKUP_BELOW_CTE, /*left=*/false },
    { BODY_LOOKUP_BELOW_CTE, /*left=*/true },
};
static const BtBodyShape g_bodyCteBelowLookup[] = {
    { BODY_CTE_BELOW_LOOKUP, /*left=*/false },
    { BODY_CTE_BELOW_LOOKUP, /*left=*/true },
};

static int
runBodyTest(Ndb *ndb, int number, const char *title,
            const BtBodyShape *shapes, Uint32 count)
{
  printf("Test %d: %s ... ", number, title);
  fflush(stdout);
  char tag[16];
  snprintf(tag, sizeof(tag), "Test %d", number);
  if (runBodyShapes(ndb, tag, shapes, count) != 0) {
    return -1;
  }
  printf("OK\n");
  return 0;
}

static int
testCteBodyLookups(Ndb *ndb, MYSQL * /*conn*/)
{
  return runBodyTest(ndb, 23, "CTE body, a lookup below a lookup",
                     g_bodyLookups, 2);
}

static int
testCteBodyScanBelowLookup(Ndb *ndb, MYSQL * /*conn*/)
{
  return runBodyTest(ndb, 24, "CTE body, an index scan below a lookup",
                     g_bodyScanBelowLookup, 2);
}

static int
testCteBodyLookupBelowScan(Ndb *ndb, MYSQL * /*conn*/)
{
  return runBodyTest(ndb, 25, "CTE body, a lookup below an index scan",
                     g_bodyLookupBelowScan, 2);
}

static int
testCteBodyScanBelowScan(Ndb *ndb, MYSQL * /*conn*/)
{
  return runBodyTest(ndb, 26, "CTE body, an index scan below an index scan",
                     g_bodyScanBelowScan, 2);
}

static int
testCteBodyLeftMiddle(Ndb *ndb, MYSQL * /*conn*/)
{
  return runBodyTest(ndb, 27,
                     "CTE body, a LEFT lookup between an index scan and a "
                     "LEFT leaf",
                     g_bodyLeftMiddle, 1);
}

static int
testCteBodyLookupBelowCte(Ndb *ndb, MYSQL * /*conn*/)
{
  return runBodyTest(ndb, 28, "CTE body, a lookup below a CTE lookup",
                     g_bodyLookupBelowCte, 2);
}

static int
testCteBodyCteBelowLookup(Ndb *ndb, MYSQL * /*conn*/)
{
  return runBodyTest(ndb, 29, "CTE body, a CTE lookup below a lookup",
                     g_bodyCteBelowLookup, 2);
}

/* ------------------------------------------------------------------ */
/* Tests 30-33 (RONDB-1124, star_schema_chain_plan.md §4.6, Phase 4,  */
/* CTE scan roots): the trees of Tests 23 and 27 with a CTE scan for   */
/* root, in the main query and in the body of a CTE.  The CTE scanned  */
/* is pcte = SELECT id, SUM(ref) FROM oj_bt_parent GROUP BY id, 3000   */
/* rows (virtual table oj_bt_virtual: grp = id, total = ref), so its   */
/* scan takes several batches.  x is the readTuple of oj_bt_parent on  */
/* id = m.grp, which always finds its row and gives the GROUP BY       */
/* column x.cls; e and f are readTuples of oj_bt_src:                  */
/*                                                                     */
/*   CTEROOT_LOOKUPS (Tests 30, 32), a lookup below a lookup:          */
/*     m -> x(id = m.grp) -> e(pk = m.grp)      v: x.ref e.val m.total */
/*   CTEROOT_LEFT_MIDDLE (Tests 31, 33), a LEFT lookup in the middle   */
/*     whose nearest scan ancestor is the CTE scan:                    */
/*     m -> x -> e(pk = m.grp, LEFT) -> f(pk = e.grp, LEFT)            */
/*                                              v: x.ref e.val f.val   */
/*                                                                     */
/* e finds a row for the ids 0..999.  Tests 30 and 31 aggregate in the */
/* main query, whose root is the CTE scan; Tests 32 and 33 in the body */
/* of a second CTE, whose root is the CTE scan, read by the main       */
/* query.  The NULL-extended rows of e in the middle come from DBSPJ's */
/* sweep.  It read the state of a fragment scan for its scan ancestor  */
/* (m_scanFrag_data, in a union with m_cteScan_data), which happened   */
/* to work for a scan of CTE 0, and a CTE body with a CTE scan for     */
/* root got no T_AGGREGATE_ANCESTOR marks: Test 33 failed, fixed in    */
/* ac5180ca7ed.                                                        */
/*                                                                     */
/* Tests 38-39 (RONDB-1124, A1): CTEROOT_SCAN, an index scan below the */
/* CTE scan:                                                           */
/*     m -> x(id = m.grp) -> e(scan of oj_bt_src on grp = m.grp)       */
/*                                              v: x.ref e.val m.total */
/* e finds the two rows pk = m.grp and pk = m.grp + 500 for the ids    */
/* 0..499; a LEFT e gives a NULL-extended row for the others.  Before  */
/* the fix DBSPJ sent e's ranges only for the CTE rows of the CTE      */
/* scan's last batch.                                                  */
/*                                                                     */
/* Tests 34-37: the same trees where the CTE scan reads CTE 1, a copy  */
/* of pcte made by a scan of CTE 0 (Tests 34 and 35), and where x has  */
/* a filter that drops the parent rows with a ref of 500 or more, so   */
/* that an INNER lookup above e removes rows (Tests 36 and 37, reading */
/* CTE 0 and CTE 1): the main query in Tests 34 and 36, the body of    */
/* the next CTE in Tests 35 and 37.  x's filter drops every row of     */
/* class 7, which then has no group.                                   */
/* Expected results are computed from the data.                        */
/* ------------------------------------------------------------------ */

enum BtCteRootKind { CTEROOT_LOOKUPS, CTEROOT_LEFT_MIDDLE, CTEROOT_SCAN };

struct BtCteRootShape {
  BtCteRootKind kind;
  bool left;       // e LEFT (CTEROOT_LEFT_MIDDLE: e and f, always)
  bool inBody;     // aggregated in the body of a CTE, not in the main query
  Uint32 cteRead;  // the CTE that m scans: 0, pcte, or 1, a copy of it
  bool xFilter;    // x drops the rows with a ref of BT_X_MAX_REF or more
};

/* x with its filter keeps the parent rows whose ref is below this: it
 * drops the refs 500..549 of the classes 0..6 and every row of class 7
 * (refs 600..649). */
static const Int32 BT_X_MAX_REF = 500;

static void
btCteRootExpected(const BtCteRootShape &shape, BtMoveResult exp[BT_CLASSES])
{
  btMoveClear(exp);
  for (Uint32 id = 0; id < BT_PARENT_ROWS; id++) {
    const Int64 ref = btParentRef(id);
    const Int64 pid = Int64(id);
    const bool idHit = id < BT_SRC_ROWS;  // e: pk = m.grp = id
    if (shape.xFilter && ref >= Int64(BT_X_MAX_REF)) {
      continue;  // x, INNER, drops the row
    }
    BtMoveResult &r = exp[id % BT_CLASSES];
    if (shape.kind == CTEROOT_LOOKUPS) {
      if (idHit || shape.left) {
        btBodyAddRow(r, true, ref, idHit, pid, true, ref);  // m.total = ref
      }
    } else if (shape.kind == CTEROOT_SCAN) {
      /* e: grp = m.grp = id, the rows pk = id and pk = id + 500 */
      if (id < BT_GROUPS) {
        btBodyAddRow(r, true, ref, true, pid, true, ref);
        btBodyAddRow(r, true, ref, true, pid + Int64(BT_GROUPS), true, ref);
      } else if (shape.left) {
        btBodyAddRow(r, true, ref, false, 0, true, ref);
      }
    } else {
      /* f.pk = e.grp = id % 500: f finds a row when e does */
      btBodyAddRow(r, true, ref, idHit, pid, idHit, Int64(id % BT_GROUPS));
    }
  }
}

/* CTE 0 = pcte, SELECT id, SUM(ref) FROM oj_bt_parent GROUP BY id, is
 * added to qb.  false = FAILED printed. */
static bool
btDefineParentCte(NdbQueryBuilder *qb, const NdbDictionary::Table *parentTab,
                  const NdbAggregator &pcteAgg)
{
  qb->beginCteSubtree(0);
  const NdbQueryTableScanOperationDef *scan = qb->scanTable(parentTab);
  if (scan == nullptr) {
    printf("FAILED (pcte scan: %s)\n", qb->getNdbError().message);
    return false;
  }
  const NdbQueryOperand *key[] = { qb->linkedValue(scan, "id"), nullptr };
  NdbQueryOptions leafOpts;
  leafOpts.setMatchType(NdbQueryOptions::MatchNonNull);
  leafOpts.setAggregation(pcteAgg);
  if (key[0] == nullptr ||
      qb->readTuple(parentTab, key, &leafOpts) == nullptr) {
    printf("FAILED (pcte leaf: %s)\n", qb->getNdbError().message);
    return false;
  }
  qb->endCteSubtree();
  if (qb->defineCte(0, parentTab, pcteAgg, /*depMask=*/0) != 0) {
    printf("FAILED (defineCte pcte: %s)\n", qb->getNdbError().message);
    return false;
  }
  return true;
}

/* CTE 1 = SELECT grp, SUM(total) FROM CTE 0 GROUP BY grp, the same rows
 * as pcte, is added to qb: the scan of CTE 0 aggregates into it, as in
 * testCteNdbApi Test 10.  false = FAILED printed. */
static bool
btDefineCopyCte(NdbQueryBuilder *qb, const NdbDictionary::Table *virtTab,
                const NdbAggregator &copyAgg)
{
  qb->beginCteSubtree(1);
  NdbQueryOptions opts;
  if (opts.setAggregation(copyAgg) != 0 ||
      qb->scanCte(0, 2, virtTab, &opts) == nullptr) {
    printf("FAILED (CTE 1 scan: %s)\n", qb->getNdbError().message);
    return false;
  }
  qb->endCteSubtree();
  if (qb->defineCte(1, virtTab, copyAgg, /*depMask=*/1) != 0) {
    printf("FAILED (defineCte 1: %s)\n", qb->getNdbError().message);
    return false;
  }
  return true;
}

/* The leaf's aggregation: GroupByLinked(0, x.cls), COUNT(*) from
 * LoadUint64, then COUNT and SUM of the three values.  The leaf's linked
 * buffer holds its linked projections in the order of
 * addLinkedProjection:
 *   CTEROOT_LOOKUPS      x.cls, x.ref, m.total; e.val is LoadColumn
 *   CTEROOT_SCAN         the same
 *   CTEROOT_LEFT_MIDDLE  x.cls, x.ref, e.val; f.val is LoadColumn */
static bool
btCteRootBuildAgg(const BtCteRootShape &shape, NdbAggregator &agg,
                  const NdbDictionary::Column *clsCol,
                  const NdbDictionary::Column *refCol,
                  const NdbDictionary::Column *valCol,
                  const NdbDictionary::Column *totalCol)
{
  if (!agg.GroupByLinked(0, clsCol) || !agg.LoadUint64(1, 0) ||
      !agg.LoadLinkedColumn(1, 1, refCol)) {
    return false;
  }
  const bool ok =
      shape.kind != CTEROOT_LEFT_MIDDLE
          ? agg.LoadColumn("val", 2) && agg.LoadLinkedColumn(2, 3, totalCol)
          : agg.LoadLinkedColumn(2, 2, valCol) && agg.LoadColumn("val", 3);
  if (!ok || !agg.Count(0, 0)) return false;
  for (Uint32 v = 0; v < BT_MOVE_VALUES; v++) {
    if (!agg.Count(1 + 2 * v, v + 1) || !agg.Sum(2 + 2 * v, v + 1)) {
      return false;
    }
  }
  return agg.Finalize();
}

/* The ops below the CTE scan m, x with the filter xCode unless nullptr.
 * true = built. */
static bool
btCteRootChain(NdbQueryBuilder *qb, const BtCteRootShape &shape,
               const NdbDictionary::Table *srcTab,
               const NdbDictionary::Table *parentTab,
               const NdbDictionary::Index *grpIdx,
               const NdbQueryOperationDef *m, const NdbAggregator &agg,
               const NdbInterpretedCode *xCode)
{
  const NdbQueryOperand *xKey[] = { qb->linkedValue(m, "grp"), nullptr };
  NdbQueryOptions xOpts;
  if (xKey[0] == nullptr ||
      !btMoveOptions(xOpts, false, m, nullptr, nullptr) ||
      (xCode != nullptr && xOpts.setInterpretedCode(*xCode) != 0)) {
    return false;
  }
  const NdbQueryOperationDef *x = qb->readTuple(parentTab, xKey, &xOpts);
  if (x == nullptr) return false;
  const NdbLinkedOperand *proj[4];
  if (shape.kind == CTEROOT_LOOKUPS) {
    return btBodyProjections(qb, x, x, "ref", m, "total", proj) &&
           btBodyLookup(qb, srcTab, m, "grp", x, shape.left, proj, &agg) !=
               nullptr;
  }
  if (shape.kind == CTEROOT_SCAN) {
    return btBodyProjections(qb, x, x, "ref", m, "total", proj) &&
           btBodyScan(qb, srcTab, grpIdx, m, "grp", x, shape.left, proj,
                      &agg) != nullptr;
  }
  const NdbQueryOperationDef *e =
      btBodyLookup(qb, srcTab, m, "grp", x, true, nullptr, nullptr);
  return e != nullptr &&
         btBodyProjections(qb, x, x, "ref", e, "val", proj) &&
         btBodyLookup(qb, srcTab, e, "grp", e, true, proj, &agg) != nullptr;
}

/* 0 = result in res, -1 = FAILED printed. */
static int
runCteRootQuery(Ndb *ndb, const BtCteRootShape &shape,
                BtMoveResult res[BT_CLASSES])
{
  btMoveClear(res);
  NdbDictionary::Dictionary *dict = ndb->getDictionary();
  dict->invalidateTable(BT_SRC_TABLE);
  dict->invalidateTable(BT_VIRT_TABLE);
  dict->invalidateTable(BT_PARENT_TABLE);
  dict->invalidateTable(BT_BODY_VIRT_TABLE);
  dict->invalidateIndex(BT_SRC_GRP_INDEX, BT_SRC_TABLE);
  const NdbDictionary::Table *srcTab    = dict->getTable(BT_SRC_TABLE);
  const NdbDictionary::Table *virtTab   = dict->getTable(BT_VIRT_TABLE);
  const NdbDictionary::Table *parentTab = dict->getTable(BT_PARENT_TABLE);
  const NdbDictionary::Table *bodyTab   = dict->getTable(BT_BODY_VIRT_TABLE);
  const NdbDictionary::Index *grpIdx =
      dict->getIndex(BT_SRC_GRP_INDEX, BT_SRC_TABLE);
  if (srcTab == nullptr || virtTab == nullptr || parentTab == nullptr ||
      bodyTab == nullptr || grpIdx == nullptr) {
    printf("FAILED (table or index lookup: %s)\n",
           dict->getNdbError().message);
    return -1;
  }

  /* pcte: GROUP BY id, SUM(ref) */
  NdbAggregator pcteAgg(parentTab);
  if (!pcteAgg.GroupBy("id") || !pcteAgg.LoadColumn("ref", 0) ||
      !pcteAgg.Sum(0, 0) || !pcteAgg.Finalize()) {
    printf("FAILED (pcteAgg: %s)\n", pcteAgg.GetError().err_msg_);
    return -1;
  }
  NdbAggregator leafAgg(srcTab);
  if (!btCteRootBuildAgg(shape, leafAgg, parentTab->getColumn("cls"),
                         parentTab->getColumn("ref"),
                         srcTab->getColumn("val"),
                         virtTab->getColumn("total"))) {
    printf("FAILED (leafAgg: %s)\n", leafAgg.GetError().err_msg_);
    return -1;
  }
  /* CTE 1, the copy of pcte: GROUP BY grp, SUM(total).  The scan of CTE
   * 0 is the aggregation leaf of CTE 1's body, and DBLQH feeds each
   * group of CTE 0 to this program as linked values, its group columns
   * first and then its aggregates (testCteNdbApi Test 10): read as table
   * columns (GroupBy, LoadColumn) the first group failed with 1869. */
  NdbAggregator copyAgg(virtTab);
  if (!copyAgg.GroupByLinked(0, virtTab->getColumn("grp")) ||
      !copyAgg.LoadLinkedColumn(1, 0, virtTab->getColumn("total")) ||
      !copyAgg.Sum(0, 0) || !copyAgg.Finalize()) {
    printf("FAILED (copyAgg: %s)\n", copyAgg.GetError().err_msg_);
    return -1;
  }
  /* x's filter: if (BT_X_MAX_REF <= ref) reject */
  Uint32 xBuf[64];
  NdbInterpretedCode xCode(parentTab, xBuf, sizeof(xBuf) / sizeof(xBuf[0]));
  if (shape.xFilter) {
    const Uint32 REJECT = 0;
    const Int32 maxRef = BT_X_MAX_REF;
    if (xCode.branch_col_le(&maxRef, sizeof(maxRef),
                            parentTab->getColumn("ref")->getColumnNo(),
                            REJECT) != 0 ||
        xCode.interpret_exit_ok() != 0 || xCode.def_label(REJECT) != 0 ||
        xCode.interpret_exit_nok() != 0 || xCode.finalise() != 0) {
      printf("FAILED (x filter: %s)\n", xCode.getNdbError().message);
      return -1;
    }
  }

  NdbQueryBuilder *qb = NdbQueryBuilder::create();
  if (qb == nullptr) {
    printf("FAILED (NdbQueryBuilder::create)\n");
    return -1;
  }
  if (!btDefineParentCte(qb, parentTab, pcteAgg) ||
      (shape.cteRead == 1 && !btDefineCopyCte(qb, virtTab, copyAgg))) {
    qb->destroy();
    return -1;
  }
  /* The body is the CTE after the one m scans */
  const Uint32 bodyCteId = shape.cteRead + 1;
  if (shape.inBody) {
    qb->beginCteSubtree(bodyCteId);
  }
  const NdbQueryCteScanOperationDef *m =
      qb->scanCte(shape.cteRead, 2, virtTab, nullptr);
  if (m == nullptr ||
      !btCteRootChain(qb, shape, srcTab, parentTab, grpIdx, m, leafAgg,
                      shape.xFilter ? &xCode : nullptr)) {
    printf("FAILED (build: %s)\n", qb->getNdbError().message);
    qb->destroy();
    return -1;
  }
  /* The CTE scan's position in the query, from its definition */
  const Uint32 rootOpNo = m->getOpNo();
  if (shape.inBody) {
    qb->endCteSubtree();
    if (qb->defineCte(bodyCteId, srcTab, leafAgg,
                      /*depMask=*/Uint64(1) << shape.cteRead) != 0 ||
        qb->scanCte(bodyCteId, BT_BODY_COLS, bodyTab, nullptr) == nullptr) {
      printf("FAILED (body CTE: %s)\n", qb->getNdbError().message);
      qb->destroy();
      return -1;
    }
  }
  const NdbQueryDef *queryDef = qb->prepare(ndb);
  if (queryDef == nullptr) {
    printf("FAILED (prepare: %s)\n", qb->getNdbError().message);
    qb->destroy();
    return -1;
  }
  qb->destroy();
  return shape.inBody
             ? btRunBodyQuery(ndb, queryDef, rootOpNo, res)
             : btRunMoveQuery(ndb, queryDef, rootOpNo, BT_MOVE_VALUES, res);
}

static int
runCteRootShapes(Ndb *ndb, const char *tag, const BtCteRootShape *shapes,
                 Uint32 count)
{
  for (Uint32 s = 0; s < count; s++) {
    const BtCteRootShape &shape = shapes[s];
    BtMoveResult exp[BT_CLASSES];
    BtMoveResult act[BT_CLASSES];
    btCteRootExpected(shape, exp);
    if (runCteRootQuery(ndb, shape, act) != 0) {
      return -1;
    }
    static const char *const lookupNames[BT_MOVE_VALUES] = {
        "x.ref", "e.val", "m.total" };
    static const char *const middleNames[BT_MOVE_VALUES] = {
        "x.ref", "e.val", "f.val" };
    char what[160];
    snprintf(what, sizeof(what), "%s %s%s, %s e, m scans CTE %u%s",
             tag, shape.inBody ? "CTE body " : "",
             shape.kind == CTEROOT_LOOKUPS ? "m -> x -> e"
             : shape.kind == CTEROOT_SCAN  ? "m -> x -> scan e"
                                           : "m -> x -> e -> f",
             shape.left ? "LEFT" : "INNER", shape.cteRead,
             shape.xFilter ? ", x filtered" : "");
    if (btValuesCompare(what,
                        shape.kind != CTEROOT_LEFT_MIDDLE ? lookupNames
                                                      : middleNames,
                        exp, act) != 0) {
      return -1;
    }
  }
  return 0;
}

static int
runCteRootTest(Ndb *ndb, int number, const char *title,
               const BtCteRootShape *shapes, Uint32 count)
{
  printf("Test %d: %s ... ", number, title);
  fflush(stdout);
  char tag[16];
  snprintf(tag, sizeof(tag), "Test %d", number);
  if (runCteRootShapes(ndb, tag, shapes, count) != 0) {
    return -1;
  }
  printf("OK\n");
  return 0;
}

/* { kind, left, inBody, cteRead, xFilter } */
static const BtCteRootShape g_cteRootLookups[] = {
    { CTEROOT_LOOKUPS, false, false, 0, false },
    { CTEROOT_LOOKUPS, true,  false, 0, false },
};
static const BtCteRootShape g_cteRootLeftMiddle[] = {
    { CTEROOT_LEFT_MIDDLE, true, false, 0, false },
};
static const BtCteRootShape g_cteRootBodyLookups[] = {
    { CTEROOT_LOOKUPS, false, true, 0, false },
    { CTEROOT_LOOKUPS, true,  true, 0, false },
};
static const BtCteRootShape g_cteRootBodyLeftMiddle[] = {
    { CTEROOT_LEFT_MIDDLE, true, true, 0, false },
};
static const BtCteRootShape g_cteRootCte1[] = {
    { CTEROOT_LOOKUPS,     false, false, 1, false },
    { CTEROOT_LOOKUPS,     true,  false, 1, false },
    { CTEROOT_LEFT_MIDDLE, true,  false, 1, false },
};
static const BtCteRootShape g_cteRootBodyCte1[] = {
    { CTEROOT_LOOKUPS,     false, true, 1, false },
    { CTEROOT_LOOKUPS,     true,  true, 1, false },
    { CTEROOT_LEFT_MIDDLE, true,  true, 1, false },
};
static const BtCteRootShape g_cteRootXFilter[] = {
    { CTEROOT_LOOKUPS,     false, false, 0, true },
    { CTEROOT_LOOKUPS,     true,  false, 0, true },
    { CTEROOT_LEFT_MIDDLE, true,  false, 0, true },
    { CTEROOT_LOOKUPS,     true,  false, 1, true },
    { CTEROOT_LEFT_MIDDLE, true,  false, 1, true },
};
static const BtCteRootShape g_cteRootBodyXFilter[] = {
    { CTEROOT_LOOKUPS,     false, true, 0, true },
    { CTEROOT_LOOKUPS,     true,  true, 0, true },
    { CTEROOT_LEFT_MIDDLE, true,  true, 0, true },
    { CTEROOT_LOOKUPS,     true,  true, 1, true },
    { CTEROOT_LEFT_MIDDLE, true,  true, 1, true },
};

/* e INNER (A1) and LEFT (A3): a LEFT e gives a NULL-extended row for
 * the ids 500..2999, which DBSPJ makes at the end of each batch of the
 * CTE scan from the match bits on x's buffered rows. */
static const BtCteRootShape g_cteRootScan[] = {
    { CTEROOT_SCAN, false, false, 0, false },
    { CTEROOT_SCAN, false, false, 1, false },
    { CTEROOT_SCAN, false, false, 0, true },
    { CTEROOT_SCAN, true,  false, 0, false },
    { CTEROOT_SCAN, true,  false, 1, false },
    { CTEROOT_SCAN, true,  false, 0, true },
};
static const BtCteRootShape g_cteRootBodyScan[] = {
    { CTEROOT_SCAN, false, true, 0, false },
    { CTEROOT_SCAN, false, true, 1, false },
    { CTEROOT_SCAN, false, true, 0, true },
    { CTEROOT_SCAN, true,  true, 0, false },
    { CTEROOT_SCAN, true,  true, 1, false },
    { CTEROOT_SCAN, true,  true, 0, true },
};

static int
testCteScanRootLookups(Ndb *ndb, MYSQL * /*conn*/)
{
  return runCteRootTest(ndb, 30, "CTE scan root, a lookup below a lookup",
                        g_cteRootLookups, 2);
}

static int
testCteScanRootLeftMiddle(Ndb *ndb, MYSQL * /*conn*/)
{
  return runCteRootTest(ndb, 31,
                        "CTE scan root, a LEFT lookup in the middle",
                        g_cteRootLeftMiddle, 1);
}

static int
testCteScanRootBodyLookups(Ndb *ndb, MYSQL * /*conn*/)
{
  return runCteRootTest(ndb, 32,
                        "CTE body with a CTE scan root, a lookup below a "
                        "lookup",
                        g_cteRootBodyLookups, 2);
}

static int
testCteScanRootBodyLeftMiddle(Ndb *ndb, MYSQL * /*conn*/)
{
  return runCteRootTest(ndb, 33,
                        "CTE body with a CTE scan root, a LEFT lookup in "
                        "the middle",
                        g_cteRootBodyLeftMiddle, 1);
}

static int
testCteScanRootCte1(Ndb *ndb, MYSQL * /*conn*/)
{
  return runCteRootTest(ndb, 34,
                        "CTE scan root reading CTE 1, Tests 30 and 31",
                        g_cteRootCte1, 3);
}

static int
testCteScanRootBodyCte1(Ndb *ndb, MYSQL * /*conn*/)
{
  return runCteRootTest(ndb, 35,
                        "CTE body with a CTE scan root reading CTE 1, "
                        "Tests 32 and 33",
                        g_cteRootBodyCte1, 3);
}

static int
testCteScanRootXFilter(Ndb *ndb, MYSQL * /*conn*/)
{
  return runCteRootTest(ndb, 36,
                        "CTE scan root, an INNER lookup above e drops rows",
                        g_cteRootXFilter, 5);
}

static int
testCteScanRootBodyXFilter(Ndb *ndb, MYSQL * /*conn*/)
{
  return runCteRootTest(ndb, 37,
                        "CTE body with a CTE scan root, an INNER lookup "
                        "above e drops rows",
                        g_cteRootBodyXFilter, 5);
}

static int
testCteScanRootScan(Ndb *ndb, MYSQL * /*conn*/)
{
  return runCteRootTest(ndb, 38,
                        "CTE scan root, an index scan below a lookup",
                        g_cteRootScan, 6);
}

static int
testCteScanRootBodyScan(Ndb *ndb, MYSQL * /*conn*/)
{
  return runCteRootTest(ndb, 39,
                        "CTE body with a CTE scan root, an index scan "
                        "below a lookup",
                        g_cteRootBodyScan, 6);
}

/* ------------------------------------------------------------------ */
/* Tests 40-41 (RONDB-1124): the sweep of a LEFT lookup in the middle  */
/* and congestion control.  Test 40 is a CTE body as in Tests 23-29,   */
/* with the tree of ronsql_cte_dd_joins J23 (orders LEFT JOIN customer */
/* LEFT JOIN nation in the body of a CTE):                             */
/*                                                                     */
/*   BODY_LEFT_BELOW_ROOT:                                             */
/*     p -> e(pk = p.id, LEFT) -> f(pk = e.grp, LEFT)                  */
/*                                              v: e.val f.val p.id    */
/*                                                                     */
/* e, keyed on the body's scan, finds a row for the ids 0..999; the    */
/* NULL-extended rows of the others come from DBSPJ's sweep of p's     */
/* rows (handleAggAncestorComplete).                                   */
/*                                                                     */
/* Test 41 runs Test 40 and the other trees with a LEFT lookup in the  */
/* middle, below a CTE lookup (Test 16), below an index scan (Test     */
/* 27) and below a CTE scan in the main query and in a CTE body        */
/* (Tests 31 and 33), under DBSPJ error insert 17549: congestion       */
/* control holds back the rows of a scan with lookup children at 8     */
/* outstanding signals instead of 256 and resumes them at 2 instead of */
/* 128.  A held-back row has no match bits and its lookups are not     */
/* sent until it is resumed.  Once the scan had completed its          */
/* fragments, the sweep did not wait for the held-back rows: each got  */
/* a NULL-extended row and, when resumed, its own rows, so COUNT(*)    */
/* was too high (ronsql_cte_jit.ronsql_cte_dd_joins J23, 08ea7126831). */
/* How many rows are held back when the scan completes depends on      */
/* timing, so each tree runs BT_CONGESTION_ROUNDS times.               */
/* ------------------------------------------------------------------ */

static const BtBodyShape g_bodyLeftBelowRoot[] = {
    { BODY_LEFT_BELOW_ROOT, /*left=*/true },
};

/* DBSPJ: congestion control at 8 and 2 outstanding signals instead of
 * 256 and 128 (ERROR_codes.txt) */
static const int ERR_SPJ_CONGESTION_8 = 17549;
static const Uint32 BT_CONGESTION_ROUNDS = 3;

static int
testCteBodyLeftBelowRoot(Ndb *ndb, MYSQL * /*conn*/)
{
  return runBodyTest(ndb, 40,
                     "CTE body, a LEFT lookup between the body's scan and "
                     "a LEFT leaf",
                     g_bodyLeftBelowRoot, 1);
}

static int
testLeftMiddleCongested(Ndb *ndb, MYSQL * /*conn*/)
{
  printf("Test 41: Tests 16, 27, 31, 33 and 40, congestion at 8 signals "
         "(%d) ... ", ERR_SPJ_CONGESTION_8);
  fflush(stdout);
  NdbRestarter restarter(g_connectString);
  if (restarter.insertErrorInAllNodes(ERR_SPJ_CONGESTION_8) != 0) {
    printf("FAILED (insertErrorInAllNodes %d)\n", ERR_SPJ_CONGESTION_8);
    return -1;
  }
  int rc = 0;
  for (Uint32 round = 1; rc == 0 && round <= BT_CONGESTION_ROUNDS; round++) {
    char tag[32];
    snprintf(tag, sizeof(tag), "Test 41 round %u", round);
    rc = runBodyShapes(ndb, tag, g_bodyLeftBelowRoot, 1);
    if (rc == 0) {
      rc = runBodyShapes(ndb, tag, g_bodyLeftMiddle, 1);
    }
    if (rc == 0) {
      rc = runCteRealShapes(ndb, tag, g_cteRealLeftMiddle, 1);
    }
    if (rc == 0) {
      rc = runCteRootShapes(ndb, tag, g_cteRootLeftMiddle, 1);
    }
    if (rc == 0) {
      rc = runCteRootShapes(ndb, tag, g_cteRootBodyLeftMiddle, 1);
    }
  }
  if (restarter.insertErrorInAllNodes(0) != 0) {
    printf("FAILED (clearing the error insert)\n");
    return -1;
  }
  if (rc != 0) return -1;
  printf("OK\n");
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
    { 1, testScanCteInnerJoin },
    { 2, testScanCteLeftJoin  },
    { 3, testMainLookupCteLeftJoinDefaultBatch },
    { 4, testMainLookupCteLeftJoinSmallBatch },
    { 5, testCteSubtreeLeftJoinAggFeed },
    { 6, testScanCteParentMainAgg },
    { 7, testNullRowRefAbort },
    { 8, testBatchedCteLookupLeaf },
    { 9, testBatchedCteLookupCteBody },
    { 10, testBatchedCteLookupCap2 },
    { 11, testBatchedCteLookupMiddle },
    { 12, testBatchedCteLookupMiddleFilter },
    { 13, testBatchedCteLookupMiddleCap2 },
    { 14, testCteLookupRealLeaf },
    { 15, testCteLookupRealLeftLeaf },
    { 16, testCteLookupLeftMiddle },
    { 17, testCteLookupRealCap2 },
    { 18, testCteLookupMovedLeaf },
    { 19, testCteLookupMovedBetweenCtes },
    { 20, testCteLookupMovedMiddle },
    { 21, testCteLookupMovedSingleGroup },
    { 22, testCteLookupMovedCap2 },
    { 23, testCteBodyLookups },
    { 24, testCteBodyScanBelowLookup },
    { 25, testCteBodyLookupBelowScan },
    { 26, testCteBodyScanBelowScan },
    { 27, testCteBodyLeftMiddle },
    { 28, testCteBodyLookupBelowCte },
    { 29, testCteBodyCteBelowLookup },
    { 30, testCteScanRootLookups },
    { 31, testCteScanRootLeftMiddle },
    { 32, testCteScanRootBodyLookups },
    { 33, testCteScanRootBodyLeftMiddle },
    { 34, testCteScanRootCte1 },
    { 35, testCteScanRootBodyCte1 },
    { 36, testCteScanRootXFilter },
    { 37, testCteScanRootBodyXFilter },
    { 38, testCteScanRootScan },
    { 39, testCteScanRootBodyScan },
    { 40, testCteBodyLeftBelowRoot },
    { 41, testLeftMiddleCongested },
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
      return 0;
    }
  }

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

  printf("=== testCteNdbApiOuterJoin ===\n");
  printf("Connect: %s, MySQL port: %d\n", connectString, mysqlPort);
  if (onlyTest != -1) printf("Filter: --only %d\n", onlyTest);
  printf("\n");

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
