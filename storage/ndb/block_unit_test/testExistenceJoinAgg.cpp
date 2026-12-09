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
 * testExistenceJoinAgg - the existence join as the leaf of a pushed
 * aggregation (RONDB-1167), through the NDB API:
 *
 *   SELECT c.grp, COUNT(*), SUM(c.bal) FROM ej_cust c
 *   WHERE NOT EXISTS (SELECT * FROM ej_ord o WHERE o.cust = c.id [AND ...])
 *   GROUP BY c.grp
 *
 * The query is a table scan of ej_cust with an index scan of ej_ord as its
 * child.  The child has MatchNullOnly (an anti-join) and is the aggregation
 * leaf: the aggregation gets one row for each ej_cust row without a match
 * and no row of ej_ord.  The aggregates read columns of ej_cust only, as
 * linked columns.
 *
 * In the data nodes: DBSPJ sends the leaf scan with the existence flag of
 * the OuterJoinAgg word, DBLQH marks a range (a parent row) as matched at
 * its first row and ends the range there, DBTUP does not aggregate the row,
 * and DBSPJ gives the aggregation a NULL-extended row for each parent row
 * whose range no fragment matched.
 *
 * ej_cust has 6000 rows, more than DBSPJ sends ranges for in one batch
 * (4096), in the fragments the cluster gives the table.  A customer has no
 * order, one or two orders, or 30 orders: the 30 are what the first row of
 * a range must end the scan of, and a customer with orders in one fragment
 * of ej_ord only is one that the other fragments report as not matched.
 *
 * Each test runs the statement in MySQL and compares:
 *   1  GROUP BY grp
 *   2  no GROUP BY
 *   3  a filter on the child scan (o.qty > 17): a customer whose orders
 *      all fail it has no match
 *   4  a filter that no order passes: every customer is in the result
 *   5  a filter that every order passes: the result of test 1
 *   6  the anti-join leaf as a primary key lookup is refused by the API
 *      with error 4577: the data nodes have the existence join for a scan
 *
 * The semi-join (semi_join_plan.md), EXISTS in place of NOT EXISTS: the
 * child is MatchNonNull | MatchFirst and the aggregation leaf, each
 * fragment ends the range of a customer at its first order and gives that
 * row to the aggregation.  ej_ord_p has the rows of ej_ord and is
 * partitioned by cust, so the range of a customer goes to one fragment
 * and a customer with orders is counted once.  A customer with 30 orders
 * is what the first row of a range must end without ending the scan: the
 * data nodes before the semi-join sent SCAN_FRAGCONF there, and the scan
 * lost the ranges after it.
 *   7  EXISTS, GROUP BY grp
 *   8  EXISTS, no GROUP BY
 *   9  a filter on the child scan (o.qty > 17)
 *  10  a filter that no order passes: no customer is in the result
 *  11  a filter that every order passes: the result of test 7
 *  12  the semi-join leaf on ej_ord, which is partitioned by id, so that
 *      every fragment gets the range of every customer, is refused by the
 *      API with error 4581: it would count a customer once for each
 *      fragment with one of its orders
 *
 * Tests 13-18 are reserved for dynamic first match
 * (dynamic_first_match_plan.md, DFM-3).
 *
 * NULL rows in batches (null_row_batch_plan.md): DBSPJ sends the
 * NULL-extended rows of a leaf batch to DBLQH in JOIN_AGG_NULL_ROW_REQs of
 * up to 32 rows (JoinAggNullRowReq::MaxBatchRows) each.  Tests 1-5 send
 * many such batches already (1200 of the 6000 customers have no order,
 * spread over the fragments of ej_cust); tests 19-20 fix how many rows
 * one leaf batch has.
 *
 * ej_nb_cust has 100 customers, 70 of them without an order in
 * ej_nb_ord.  It is partitioned by `part`, which is 0 in every row, so all
 * 100 are in one fragment and one root scan batch holds them: the batch of
 * the root scan is the API's BatchSize rows (DEF_BATCH_SIZE 384 by
 * default, 990 in suite ndb_push_agg), and its bytes are far below the
 * batch byte limit.  DBSPJ then sends the 100 ranges as one leaf batch,
 * and the 70 unmatched customers go to DBLQH as batches of 32, 32 and 6
 * rows: two full batches and a part one.  The expected counts and sums
 * are computed from the data the test inserts (MySQL must agree with
 * them), not taken from MySQL.
 *  19  NOT EXISTS, GROUP BY grp, 70 of 100 customers without an order
 *  20  the same with dynamic first match on the leaf
 *      (NdbQueryOptions::setDynamicFirstMatch): ej_nb_ord is partitioned
 *      by id, not by the join key, so DBSPJ sends the keys to one
 *      fragment first and the keys it did not match to the others; the
 *      NULL rows are those of the keys no fragment matched
 *
 * Usage: testExistenceJoinAgg -c <connect_string> -m <mysql_port> [-v]
 */

#include <ndb_global.h>
#include <ndb_opts.h>
#include <NdbApi.hpp>
#include <NdbAggregator.hpp>
#include <ndbapi/NdbAggregationCommon.hpp>
#include "NdbQueryBuilder.hpp"
#include "NdbQueryOperation.hpp"

#include <mysql.h>

#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <map>
#include <string>

static bool verbose = false;
#define V(...) do { if (verbose) printf(__VA_ARGS__); } while (0)

static const char *TEST_DB = "test_db";
static const char *EJ_CUST = "ej_cust";
static const char *EJ_ORD = "ej_ord";
static const char *EJ_ORD_IDX = "ix_ej_ord_cust";
static const char *EJ_ORD_P = "ej_ord_p";
static const char *EJ_ORD_P_IDX = "ix_ej_ord_p_cust";

static const char *EJ_NB_CUST = "ej_nb_cust";
static const char *EJ_NB_ORD = "ej_nb_ord";
static const char *EJ_NB_ORD_IDX = "ix_ej_nb_ord_cust";

static const int NUM_CUST = 6000;
static const int NUM_GROUPS = 7;
/* Tests 19-20: the customers of one fragment, and their groups. */
static const int NB_CUST = 100;
static const int NB_GROUPS = 7;
/* The most NULL rows in one JOIN_AGG_NULL_ROW_REQ:
 * JoinAggNullRowReq::MaxBatchRows in kernel/signaldata/JoinAgg.hpp. */
static const Int64 NULL_ROW_BATCH_ROWS = 32;
static const int Err_ExistenceJoinNotSupported = 4577;
static const int Err_SemiJoinNotSupported = 4581;

/* What a test expects of the customers in its result. */
enum Expect { EXPECT_SOME, EXPECT_ALL, EXPECT_NONE };

struct GroupResult
{
  Int64 count;
  Int64 sum;
};
typedef std::map<Int32, GroupResult> ResultMap;

/* ------------------------------------------------------------------ */
/* MySQL helpers                                                       */
/* ------------------------------------------------------------------ */

static int
sqlExec(MYSQL *conn, const char *query)
{
  if (mysql_query(conn, query) != 0) {
    fprintf(stderr, "SQL failed: %s\n  query: %.200s\n",
            mysql_error(conn), query);
    return -1;
  }
  return 0;
}

static MYSQL *
connectMysql(int mysqlPort)
{
  MYSQL *conn = mysql_init(nullptr);
  if (conn == nullptr) {
    fprintf(stderr, "mysql_init failed\n");
    return nullptr;
  }
  if (mysql_real_connect(conn, "127.0.0.1", "root", "",
                         nullptr, mysqlPort, nullptr, 0) == nullptr) {
    fprintf(stderr, "mysql_real_connect failed: %s\n", mysql_error(conn));
    mysql_close(conn);
    return nullptr;
  }
  return conn;
}

/* The number of orders of customer `id`. */
static int
numOrders(int id)
{
  if (id % 5 == 0) return 0;
  if (id % 11 == 0) return 30;
  return id % 3;
}

/* Tests 19-20: the orders of customer `id` of ej_nb_cust.  The customers
 * whose id ends in 7, 8 or 9 (30 of 100) have one to three orders, the
 * other 70 none. */
static int
nbNumOrders(int id)
{
  if (id % 10 < 7) return 0;
  return 1 + id % 3;
}

static Int64
nbBal(int id)
{
  return Int64(id) * Int64(3);
}

static int
createTables(MYSQL *conn)
{
  sqlExec(conn, "DROP TABLE IF EXISTS ej_nb_ord");
  sqlExec(conn, "DROP TABLE IF EXISTS ej_nb_cust");
  sqlExec(conn, "DROP TABLE IF EXISTS ej_ord_p");
  sqlExec(conn, "DROP TABLE IF EXISTS ej_ord");
  sqlExec(conn, "DROP TABLE IF EXISTS ej_cust");
  if (sqlExec(conn,
              "CREATE TABLE ej_cust ("
              "  id INT NOT NULL PRIMARY KEY,"
              "  grp INT NOT NULL,"
              "  bal BIGINT NOT NULL"
              ") ENGINE=NDB") != 0)
    return -1;
  if (sqlExec(conn,
              "CREATE TABLE ej_ord ("
              "  id INT NOT NULL PRIMARY KEY,"
              "  cust INT NOT NULL,"
              "  qty INT NOT NULL,"
              "  INDEX ix_ej_ord_cust (cust)"
              ") ENGINE=NDB") != 0)
    return -1;
  /* The orders partitioned by the customer: the semi-join leaf. */
  if (sqlExec(conn,
              "CREATE TABLE ej_ord_p ("
              "  id INT NOT NULL,"
              "  cust INT NOT NULL,"
              "  qty INT NOT NULL,"
              "  PRIMARY KEY (cust, id),"
              "  INDEX ix_ej_ord_p_cust (cust)"
              ") ENGINE=NDB PARTITION BY KEY (cust)") != 0)
    return -1;
  /* Tests 19-20: every customer has part 0, so all are in one fragment. */
  if (sqlExec(conn,
              "CREATE TABLE ej_nb_cust ("
              "  id INT NOT NULL,"
              "  part INT NOT NULL,"
              "  grp INT NOT NULL,"
              "  bal BIGINT NOT NULL,"
              "  PRIMARY KEY (id, part)"
              ") ENGINE=NDB PARTITION BY KEY (part)") != 0)
    return -1;
  /* Partitioned by id, not by the join key cust. */
  if (sqlExec(conn,
              "CREATE TABLE ej_nb_ord ("
              "  id INT NOT NULL PRIMARY KEY,"
              "  cust INT NOT NULL,"
              "  qty INT NOT NULL,"
              "  INDEX ix_ej_nb_ord_cust (cust)"
              ") ENGINE=NDB") != 0)
    return -1;
  return 0;
}

static int
insertData(MYSQL *conn)
{
  static const int ROWS_PER_INSERT = 500;
  char row[96];
  std::string stmt;
  int in_stmt = 0;
  for (int id = 1; id <= NUM_CUST; id++) {
    if (in_stmt == 0) stmt = "INSERT INTO ej_cust VALUES ";
    snprintf(row, sizeof(row), "%s(%d,%d,%d)", in_stmt == 0 ? "" : ",",
             id, id % NUM_GROUPS, id * 3);
    stmt += row;
    in_stmt++;
    if (in_stmt == ROWS_PER_INSERT || id == NUM_CUST) {
      if (sqlExec(conn, stmt.c_str()) != 0) return -1;
      in_stmt = 0;
    }
  }
  int ord_id = 0;
  in_stmt = 0;
  for (int id = 1; id <= NUM_CUST; id++) {
    const int n = numOrders(id);
    for (int j = 0; j < n; j++) {
      if (in_stmt == 0) stmt = "INSERT INTO ej_ord VALUES ";
      ord_id++;
      snprintf(row, sizeof(row), "%s(%d,%d,%d)", in_stmt == 0 ? "" : ",",
               ord_id, id, (id + j) % 20);
      stmt += row;
      in_stmt++;
      if (in_stmt == ROWS_PER_INSERT) {
        if (sqlExec(conn, stmt.c_str()) != 0) return -1;
        in_stmt = 0;
      }
    }
  }
  if (in_stmt > 0 && sqlExec(conn, stmt.c_str()) != 0) return -1;
  if (sqlExec(conn, "INSERT INTO ej_ord_p SELECT id, cust, qty FROM ej_ord")
      != 0)
    return -1;
  V("Inserted %d customers and %d orders\n", NUM_CUST, ord_id);

  /* Tests 19-20, one statement per table. */
  stmt = "INSERT INTO ej_nb_cust VALUES ";
  for (int id = 1; id <= NB_CUST; id++) {
    snprintf(row, sizeof(row), "%s(%d,0,%d,%lld)", id == 1 ? "" : ",", id,
             id % NB_GROUPS, (long long)nbBal(id));
    stmt += row;
  }
  if (sqlExec(conn, stmt.c_str()) != 0) return -1;
  int nb_ord_id = 0;
  stmt = "INSERT INTO ej_nb_ord VALUES ";
  for (int id = 1; id <= NB_CUST; id++) {
    const int n = nbNumOrders(id);
    for (int j = 0; j < n; j++) {
      nb_ord_id++;
      snprintf(row, sizeof(row), "%s(%d,%d,%d)", nb_ord_id == 1 ? "" : ",",
               nb_ord_id, id, (id + j) % 20);
      stmt += row;
    }
  }
  if (sqlExec(conn, stmt.c_str()) != 0) return -1;
  V("Inserted %d customers and %d orders for tests 19-20\n", NB_CUST,
    nb_ord_id);
  return 0;
}

static void
dropTables(MYSQL *conn)
{
  sqlExec(conn, "DROP TABLE IF EXISTS ej_nb_ord");
  sqlExec(conn, "DROP TABLE IF EXISTS ej_nb_cust");
  sqlExec(conn, "DROP TABLE IF EXISTS ej_ord_p");
  sqlExec(conn, "DROP TABLE IF EXISTS ej_ord");
  sqlExec(conn, "DROP TABLE IF EXISTS ej_cust");
}

/*
 * Run `query` in MySQL.  Grouped: rows (grp, count, sum).  Not grouped: one
 * row (count, sum), stored as group 0.
 */
static int
runMysql(MYSQL *conn, const char *query, bool grouped, ResultMap &out)
{
  V("  MySQL: %s\n", query);
  if (mysql_query(conn, query) != 0) {
    fprintf(stderr, "MySQL query failed: %s\n  query: %s\n",
            mysql_error(conn), query);
    return -1;
  }
  MYSQL_RES *result = mysql_store_result(conn);
  if (result == nullptr) {
    fprintf(stderr, "mysql_store_result failed: %s\n", mysql_error(conn));
    return -1;
  }
  MYSQL_ROW row;
  while ((row = mysql_fetch_row(result)) != nullptr) {
    GroupResult res;
    const int first = grouped ? 1 : 0;
    res.count = atoll(row[first]);
    res.sum = (row[first + 1] != nullptr) ? atoll(row[first + 1]) : 0;
    out[grouped ? atoi(row[0]) : 0] = res;
  }
  mysql_free_result(result);
  return 0;
}

/* ------------------------------------------------------------------ */
/* The pushed query                                                    */
/* ------------------------------------------------------------------ */

/*
 * The scan of the customers `custName` with the existence anti-join on
 * the orders `ordName` (through the index `ordIdxName` on cust) as its
 * aggregation leaf, or with `semi` the semi-join.  dfm: dynamic first
 * match on the leaf.  use_filter: the child scan keeps the orders with
 * qty > min_qty.  The result goes to `out`, as runMysql() stores it.
 */
static int
runPushed(Ndb *ndb, const char *custName, const char *ordName,
          const char *ordIdxName, bool semi, bool dfm, bool grouped,
          bool use_filter, Int32 min_qty, ResultMap &out)
{
  NdbDictionary::Dictionary *dict = ndb->getDictionary();
  dict->invalidateTable(custName);
  dict->invalidateTable(ordName);
  dict->invalidateIndex(ordIdxName, ordName);
  const NdbDictionary::Table *custTab = dict->getTable(custName);
  const NdbDictionary::Table *ordTab = dict->getTable(ordName);
  const NdbDictionary::Index *ordIdx = dict->getIndex(ordIdxName, ordName);
  if (custTab == nullptr || ordTab == nullptr || ordIdx == nullptr) {
    printf("FAILED (table/index lookup: %s)\n", dict->getNdbError().message);
    return -1;
  }
  const NdbDictionary::Column *grpCol = custTab->getColumn("grp");
  const NdbDictionary::Column *balCol = custTab->getColumn("bal");
  const NdbDictionary::Column *qtyCol = ordTab->getColumn("qty");
  if (grpCol == nullptr || balCol == nullptr || qtyCol == nullptr) {
    printf("FAILED (column lookup)\n");
    return -1;
  }

  /* COUNT(*) and SUM(cust.bal), grouped by cust.grp: the columns of
   * ej_cust are linked columns of the leaf, grp before bal. */
  const Uint32 balPos = grouped ? 1 : 0;
  NdbAggregator agg(ordTab);
  if ((grouped && !agg.GroupByLinked(0, grpCol)) ||
      !agg.LoadUint64(1, 0) ||
      !agg.LoadLinkedColumn(balPos, 1, balCol) ||
      !agg.Count(0, 0) ||
      !agg.Sum(1, 1) ||
      !agg.Finalize()) {
    printf("FAILED (agg program: %s)\n", agg.GetError().err_msg_);
    return -1;
  }

  NdbQueryBuilder *qb = NdbQueryBuilder::create();
  if (qb == nullptr) {
    printf("FAILED (NdbQueryBuilder::create)\n");
    return -1;
  }
  const NdbQueryTableScanOperationDef *custOp = qb->scanTable(custTab);
  if (custOp == nullptr) {
    printf("FAILED (scanTable: %s)\n", qb->getNdbError().message);
    qb->destroy();
    return -1;
  }

  const NdbQueryOperand *childBound[] = {
    qb->linkedValue(custOp, "id"), nullptr
  };
  NdbQueryIndexBound bound(childBound);

  NdbInterpretedCode code(ordTab);
  NdbQueryOptions ordOpts;
  if (semi) {
    /* The setter ORs: an inner join that ends each range at its first
     * row.  MatchFirst alone would be an outer-joined leaf. */
    ordOpts.setMatchType(NdbQueryOptions::MatchNonNull);
    ordOpts.setMatchType(NdbQueryOptions::MatchFirst);
  } else {
    ordOpts.setMatchType(NdbQueryOptions::MatchNullOnly);
  }
  if (dfm && ordOpts.setDynamicFirstMatch(true) != 0) {
    printf("FAILED (setDynamicFirstMatch)\n");
    qb->destroy();
    return -1;
  }
  ordOpts.setAggregation(agg);
  if (grouped) ordOpts.addLinkedProjection(qb->linkedValue(custOp, "grp"));
  ordOpts.addLinkedProjection(qb->linkedValue(custOp, "bal"));
  if (use_filter) {
    NdbScanFilter filter(&code);
    if (filter.begin(NdbScanFilter::AND) < 0 ||
        filter.cmp(NdbScanFilter::COND_GT, qtyCol->getColumnNo(),
                   &min_qty, sizeof(min_qty)) < 0 ||
        filter.end() < 0) {
      printf("FAILED (scan filter: %s)\n", filter.getNdbError().message);
      qb->destroy();
      return -1;
    }
    ordOpts.setInterpretedCode(code);
  }

  const NdbQueryIndexScanOperationDef *ordOp =
      qb->scanIndex(ordIdx, ordTab, &bound, &ordOpts);
  if (ordOp == nullptr) {
    printf("FAILED (scanIndex: %s)\n", qb->getNdbError().message);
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
    printf("FAILED (startTransaction: %s)\n", ndb->getNdbError().message);
    queryDef->destroy();
    return -1;
  }
  NdbQuery *query = trans->createQuery(queryDef);
  if (query == nullptr) {
    printf("FAILED (createQuery: %d %s)\n", trans->getNdbError().code,
           trans->getNdbError().message);
    trans->close();
    queryDef->destroy();
    return -1;
  }
  if (trans->execute(NdbTransaction::NoCommit) != 0) {
    printf("FAILED (execute: %d %s)\n", trans->getNdbError().code,
           trans->getNdbError().message);
    trans->close();
    queryDef->destroy();
    return -1;
  }
  NdbQuery::NextResultOutcome outcome;
  while ((outcome = query->nextResult(true)) == NdbQuery::NextResult_gotRow) {
  }
  if (outcome == NdbQuery::NextResult_error) {
    printf("FAILED (nextResult: %d %s)\n", query->getNdbError().code,
           query->getNdbError().message);
    query->close();
    trans->close();
    queryDef->destroy();
    return -1;
  }
  NdbAggregator *resultAgg = query->getAggregator();
  if (resultAgg == nullptr) {
    printf("FAILED (getAggregator returned nullptr)\n");
    query->close();
    trans->close();
    queryDef->destroy();
    return -1;
  }
  for (;;) {
    NdbAggregator::ResultRecord rec = resultAgg->FetchResultRecord();
    if (rec.end()) break;
    Int32 grp = 0;
    if (grouped) {
      NdbAggregator::Column grpVal = rec.FetchGroupbyColumn();
      grp = grpVal.data_int32();
    }
    GroupResult res;
    NdbAggregator::Result countRes = rec.FetchAggregationResult();
    res.count = countRes.data_int64();
    NdbAggregator::Result sumRes = rec.FetchAggregationResult();
    res.sum = sumRes.data_int64();
    out[grp] = res;
    V("  NDB: grp=%d COUNT=%lld SUM=%lld\n", grp, (long long)res.count,
      (long long)res.sum);
  }
  query->close();
  trans->close();
  queryDef->destroy();
  return 0;
}

/* The result of a query without GROUP BY over no row: MySQL returns the
 * row (0, NULL), the aggregation no record or a record with a count of 0. */
static void
normalizeNoRows(ResultMap &res)
{
  ResultMap::iterator it = res.find(0);
  if (it == res.end() || it->second.count == 0) {
    GroupResult none;
    none.count = 0;
    none.sum = 0;
    res[0] = none;
  }
}

static int
compareResults(const ResultMap &expected, const ResultMap &actual)
{
  int errors = 0;
  for (ResultMap::const_iterator e = expected.begin(); e != expected.end();
       ++e) {
    ResultMap::const_iterator a = actual.find(e->first);
    if (a == actual.end()) {
      printf("\n  missing group %d: expected COUNT=%lld SUM=%lld",
             e->first, (long long)e->second.count, (long long)e->second.sum);
      errors++;
    } else if (a->second.count != e->second.count ||
               a->second.sum != e->second.sum) {
      printf("\n  group %d: expected COUNT=%lld SUM=%lld,"
             " got COUNT=%lld SUM=%lld",
             e->first, (long long)e->second.count, (long long)e->second.sum,
             (long long)a->second.count, (long long)a->second.sum);
      errors++;
    }
  }
  for (ResultMap::const_iterator a = actual.begin(); a != actual.end(); ++a) {
    if (expected.find(a->first) == expected.end()) {
      printf("\n  extra group %d: COUNT=%lld SUM=%lld", a->first,
             (long long)a->second.count, (long long)a->second.sum);
      errors++;
    }
  }
  return errors;
}

/*
 * One comparison of the pushed query with MySQL: NOT EXISTS on ej_ord, or
 * with `semi` EXISTS on ej_ord_p.  `expect` says which customers the
 * test data must put in the result.
 */
static int
runTest(int test_no, const char *title, Ndb *ndb, MYSQL *conn, bool semi,
        bool grouped, bool use_filter, Int32 min_qty, Expect expect)
{
  printf("Test %d: %s ... ", test_no, title);
  fflush(stdout);

  char filter_sql[64];
  filter_sql[0] = 0;
  if (use_filter)
    snprintf(filter_sql, sizeof(filter_sql), " AND o.qty > %d", min_qty);
  char query[512];
  snprintf(query, sizeof(query),
           "SELECT %sCOUNT(*), SUM(c.bal) FROM ej_cust c WHERE %s"
           " (SELECT * FROM %s o WHERE o.cust = c.id%s)%s",
           grouped ? "c.grp, " : "", semi ? "EXISTS" : "NOT EXISTS",
           semi ? EJ_ORD_P : EJ_ORD, filter_sql,
           grouped ? " GROUP BY c.grp" : "");

  ResultMap expected;
  if (runMysql(conn, query, grouped, expected) != 0) {
    printf("FAILED (MySQL)\n");
    return -1;
  }
  ResultMap actual;
  if (runPushed(ndb, EJ_CUST, semi ? EJ_ORD_P : EJ_ORD,
                semi ? EJ_ORD_P_IDX : EJ_ORD_IDX, semi, false, grouped,
                use_filter, min_qty, actual) != 0)
    return -1;
  if (!grouped) {
    normalizeNoRows(expected);
    normalizeNoRows(actual);
  }

  Int64 total = 0;
  for (ResultMap::const_iterator e = expected.begin(); e != expected.end();
       ++e)
    total += e->second.count;
  if (expect == EXPECT_ALL && total != NUM_CUST) {
    printf("FAILED (the test expects all %d customers, MySQL has %lld)\n",
           NUM_CUST, (long long)total);
    return -1;
  }
  if (expect == EXPECT_NONE && total != 0) {
    printf("FAILED (the test expects no customer, MySQL has %lld)\n",
           (long long)total);
    return -1;
  }
  if (expect == EXPECT_SOME && (total == 0 || total == NUM_CUST)) {
    printf("FAILED (the test data gives %lld customers, which tests"
           " nothing)\n", (long long)total);
    return -1;
  }
  const int errors = compareResults(expected, actual);
  if (errors != 0) {
    printf("\nFAILED (%d differences)\n", errors);
    return -1;
  }
  printf("OK (%zu groups, %lld customers)\n", expected.size(),
         (long long)total);
  return 0;
}

/*
 * Tests 19-20: NOT EXISTS, GROUP BY grp, over ej_nb_cust, whose 100
 * customers are in one fragment and 70 of which have no order: more
 * NULL-extended rows in one leaf batch than one JOIN_AGG_NULL_ROW_REQ
 * holds.  The expected groups come from nbNumOrders() and nbBal(); MySQL
 * must give them too (a check of the data), and so must the pushed query,
 * with dynamic first match on the leaf when `dfm`.
 */
static int
runNullRowBatchTest(int test_no, const char *title, Ndb *ndb, MYSQL *conn,
                    bool dfm)
{
  printf("Test %d: %s ... ", test_no, title);
  fflush(stdout);

  ResultMap expected;
  Int64 unmatched = 0;
  for (int id = 1; id <= NB_CUST; id++) {
    if (nbNumOrders(id) != 0) continue;
    GroupResult &g = expected[id % NB_GROUPS];
    g.count = g.count + Int64(1);
    g.sum = g.sum + nbBal(id);
    unmatched = unmatched + Int64(1);
  }
  /* Two full batches and a part one: 32 + 32 + 6. */
  const Int64 batchRows = NULL_ROW_BATCH_ROWS;
  if (unmatched <= Int64(2) * batchRows || unmatched % batchRows == 0) {
    printf("FAILED (the test data gives %lld customers without an order,"
           " which does not end in a part batch after two full ones)\n",
           (long long)unmatched);
    return -1;
  }

  char query[256];
  snprintf(query, sizeof(query),
           "SELECT c.grp, COUNT(*), SUM(c.bal) FROM %s c WHERE NOT EXISTS"
           " (SELECT * FROM %s o WHERE o.cust = c.id) GROUP BY c.grp",
           EJ_NB_CUST, EJ_NB_ORD);
  ResultMap fromMysql;
  if (runMysql(conn, query, true, fromMysql) != 0) {
    printf("FAILED (MySQL)\n");
    return -1;
  }
  int errors = compareResults(expected, fromMysql);
  if (errors != 0) {
    printf("\nFAILED (MySQL differs from the test data in %d groups)\n",
           errors);
    return -1;
  }

  ResultMap actual;
  if (runPushed(ndb, EJ_NB_CUST, EJ_NB_ORD, EJ_NB_ORD_IDX, false, dfm, true,
                false, 0, actual) != 0)
    return -1;
  errors = compareResults(expected, actual);
  if (errors != 0) {
    printf("\nFAILED (%d differences)\n", errors);
    return -1;
  }
  printf("OK (%zu groups, %lld customers without an order)\n",
         expected.size(), (long long)unmatched);
  return 0;
}

/*
 * Test 6: the anti-join leaf as a lookup.  ej_cust is read by the primary
 * key from each ej_ord row.  The data nodes aggregate the row a lookup
 * finds, so the API must refuse the query.
 */
static int
testLookupLeafRefused(Ndb *ndb)
{
  printf("Test 6: anti-join lookup as aggregation leaf is refused ... ");
  fflush(stdout);

  NdbDictionary::Dictionary *dict = ndb->getDictionary();
  const NdbDictionary::Table *custTab = dict->getTable(EJ_CUST);
  const NdbDictionary::Table *ordTab = dict->getTable(EJ_ORD);
  if (custTab == nullptr || ordTab == nullptr) {
    printf("FAILED (table lookup: %s)\n", dict->getNdbError().message);
    return -1;
  }
  const NdbDictionary::Column *qtyCol = ordTab->getColumn("qty");

  NdbAggregator agg(custTab);
  if (!agg.LoadUint64(1, 0) ||
      !agg.LoadLinkedColumn(0, 1, qtyCol) ||
      !agg.Count(0, 0) ||
      !agg.Sum(1, 1) ||
      !agg.Finalize()) {
    printf("FAILED (agg program: %s)\n", agg.GetError().err_msg_);
    return -1;
  }

  NdbQueryBuilder *qb = NdbQueryBuilder::create();
  if (qb == nullptr) {
    printf("FAILED (NdbQueryBuilder::create)\n");
    return -1;
  }
  const NdbQueryTableScanOperationDef *ordOp = qb->scanTable(ordTab);
  if (ordOp == nullptr) {
    printf("FAILED (scanTable: %s)\n", qb->getNdbError().message);
    qb->destroy();
    return -1;
  }
  const NdbQueryOperand *custKey[] = {
    qb->linkedValue(ordOp, "cust"), nullptr
  };
  NdbQueryOptions custOpts;
  custOpts.setMatchType(NdbQueryOptions::MatchNullOnly);
  custOpts.setAggregation(agg);
  custOpts.addLinkedProjection(qb->linkedValue(ordOp, "qty"));
  const NdbQueryLookupOperationDef *custOp =
      qb->readTuple(custTab, custKey, &custOpts);
  if (custOp == nullptr) {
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
  if (trans == nullptr) {
    printf("FAILED (startTransaction: %s)\n", ndb->getNdbError().message);
    queryDef->destroy();
    return -1;
  }
  /* The refusal comes when the query is created or when it is sent. */
  int code = 0;
  NdbQuery *query = trans->createQuery(queryDef);
  if (query == nullptr) {
    code = trans->getNdbError().code;
  } else if (trans->execute(NdbTransaction::NoCommit) != 0) {
    code = trans->getNdbError().code;
    if (code == 0) code = query->getNdbError().code;
  } else {
    NdbQuery::NextResultOutcome outcome;
    while ((outcome = query->nextResult(true)) ==
           NdbQuery::NextResult_gotRow) {
    }
    if (outcome == NdbQuery::NextResult_error)
      code = query->getNdbError().code;
    query->close();
  }
  trans->close();
  queryDef->destroy();

  if (code != Err_ExistenceJoinNotSupported) {
    printf("FAILED (expected error %d, got %d)\n",
           Err_ExistenceJoinNotSupported, code);
    return -1;
  }
  printf("OK (error %d)\n", code);
  return 0;
}

/*
 * Test 12: the semi-join leaf on ej_ord, partitioned by id: the range of a
 * customer goes to every fragment, and each fragment with one of its
 * orders would give the aggregation a row.  The API must refuse it.
 */
static int
testUnprunedSemiJoinRefused(Ndb *ndb)
{
  printf("Test 12: semi-join leaf not pruned to one fragment is refused"
         " ... ");
  fflush(stdout);

  NdbDictionary::Dictionary *dict = ndb->getDictionary();
  const NdbDictionary::Table *custTab = dict->getTable(EJ_CUST);
  const NdbDictionary::Table *ordTab = dict->getTable(EJ_ORD);
  const NdbDictionary::Index *ordIdx = dict->getIndex(EJ_ORD_IDX, EJ_ORD);
  if (custTab == nullptr || ordTab == nullptr || ordIdx == nullptr) {
    printf("FAILED (table/index lookup: %s)\n", dict->getNdbError().message);
    return -1;
  }

  NdbAggregator agg(ordTab);
  if (!agg.LoadUint64(1, 0) || !agg.Count(0, 0) || !agg.Finalize()) {
    printf("FAILED (agg program: %s)\n", agg.GetError().err_msg_);
    return -1;
  }

  NdbQueryBuilder *qb = NdbQueryBuilder::create();
  if (qb == nullptr) {
    printf("FAILED (NdbQueryBuilder::create)\n");
    return -1;
  }
  const NdbQueryTableScanOperationDef *custOp = qb->scanTable(custTab);
  if (custOp == nullptr) {
    printf("FAILED (scanTable: %s)\n", qb->getNdbError().message);
    qb->destroy();
    return -1;
  }
  const NdbQueryOperand *childBound[] = {
    qb->linkedValue(custOp, "id"), nullptr
  };
  NdbQueryIndexBound bound(childBound);
  NdbQueryOptions ordOpts;
  ordOpts.setMatchType(NdbQueryOptions::MatchNonNull);
  ordOpts.setMatchType(NdbQueryOptions::MatchFirst);
  ordOpts.setAggregation(agg);
  const NdbQueryIndexScanOperationDef *ordOp =
      qb->scanIndex(ordIdx, ordTab, &bound, &ordOpts);
  if (ordOp == nullptr) {
    printf("FAILED (scanIndex: %s)\n", qb->getNdbError().message);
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
    printf("FAILED (startTransaction: %s)\n", ndb->getNdbError().message);
    queryDef->destroy();
    return -1;
  }
  /* The refusal comes when the query is created or when it is sent. */
  int code = 0;
  NdbQuery *query = trans->createQuery(queryDef);
  if (query == nullptr) {
    code = trans->getNdbError().code;
  } else if (trans->execute(NdbTransaction::NoCommit) != 0) {
    code = trans->getNdbError().code;
    if (code == 0) code = query->getNdbError().code;
  } else {
    NdbQuery::NextResultOutcome outcome;
    while ((outcome = query->nextResult(true)) ==
           NdbQuery::NextResult_gotRow) {
    }
    if (outcome == NdbQuery::NextResult_error)
      code = query->getNdbError().code;
    query->close();
  }
  trans->close();
  queryDef->destroy();

  if (code != Err_SemiJoinNotSupported) {
    printf("FAILED (expected error %d, got %d)\n", Err_SemiJoinNotSupported,
           code);
    return -1;
  }
  printf("OK (error %d)\n", code);
  return 0;
}

static void
usage(const char *prog)
{
  printf("Usage: %s -c <connect_string> -m <mysql_port> [-v]\n", prog);
}

int main(int argc, char **argv)
{
  const char *connectString = "localhost:1186";
  int mysqlPort = 3306;

  for (int i = 1; i < argc; i++) {
    if (strcmp(argv[i], "-c") == 0 && i + 1 < argc) {
      connectString = argv[++i];
    } else if (strcmp(argv[i], "-m") == 0 && i + 1 < argc) {
      mysqlPort = atoi(argv[++i]);
    } else if (strcmp(argv[i], "-v") == 0 ||
               strcmp(argv[i], "--verbose") == 0) {
      verbose = true;
    } else if (strcmp(argv[i], "-h") == 0 ||
               strcmp(argv[i], "--help") == 0) {
      usage(argv[0]);
      return 0;
    } else {
      fprintf(stderr, "Unknown option: %s\n", argv[i]);
      usage(argv[0]);
      return 1;
    }
  }

  /* Redirect stdout to stderr; only PASSED goes to the real stdout. */
  int mtr_fd = dup(fileno(stdout));
  dup2(fileno(stderr), fileno(stdout));

  printf("=== testExistenceJoinAgg ===\n");
  printf("Connect string: %s\n", connectString);
  printf("MySQL port: %d\n\n", mysqlPort);

  ndb_init();

  int exitCode = 0;
  {
    Ndb_cluster_connection clusterConn(connectString);
    if (clusterConn.connect(30, 5, 1) != 0) {
      fprintf(stderr, "Cannot connect to cluster mgm %s: %s\n",
              connectString, clusterConn.get_latest_error_msg());
      exitCode = 1;
    } else if (clusterConn.wait_until_ready(30, 0) < 0) {
      fprintf(stderr, "Cluster not ready within 30s\n");
      exitCode = 1;
    } else {
      MYSQL *conn = connectMysql(mysqlPort);
      if (conn == nullptr) {
        exitCode = 1;
      } else {
        char stmt[128];
        snprintf(stmt, sizeof(stmt), "CREATE DATABASE IF NOT EXISTS %s",
                 TEST_DB);
        sqlExec(conn, stmt);
        snprintf(stmt, sizeof(stmt), "USE %s", TEST_DB);
        sqlExec(conn, stmt);

        Ndb ndb(&clusterConn, TEST_DB);
        if (ndb.init() != 0) {
          fprintf(stderr, "Ndb::init failed: %s\n",
                  ndb.getNdbError().message);
          exitCode = 1;
        } else if (createTables(conn) != 0 || insertData(conn) != 0) {
          exitCode = 1;
        } else {
          if (runTest(1, "NOT EXISTS, GROUP BY", &ndb, conn, false, true,
                      false, 0, EXPECT_SOME) != 0)
            exitCode = 1;
          if (runTest(2, "NOT EXISTS, no GROUP BY", &ndb, conn, false, false,
                      false, 0, EXPECT_SOME) != 0)
            exitCode = 1;
          if (runTest(3, "a filter on the child scan", &ndb, conn, false,
                      true, true, 17, EXPECT_SOME) != 0)
            exitCode = 1;
          if (runTest(4, "a filter that no order passes", &ndb, conn, false,
                      true, true, 100, EXPECT_ALL) != 0)
            exitCode = 1;
          if (runTest(5, "a filter that every order passes", &ndb, conn,
                      false, true, true, -1, EXPECT_SOME) != 0)
            exitCode = 1;
          if (testLookupLeafRefused(&ndb) != 0) exitCode = 1;
          if (runTest(7, "EXISTS, GROUP BY", &ndb, conn, true, true, false,
                      0, EXPECT_SOME) != 0)
            exitCode = 1;
          if (runTest(8, "EXISTS, no GROUP BY", &ndb, conn, true, false,
                      false, 0, EXPECT_SOME) != 0)
            exitCode = 1;
          if (runTest(9, "EXISTS, a filter on the child scan", &ndb, conn,
                      true, true, true, 17, EXPECT_SOME) != 0)
            exitCode = 1;
          if (runTest(10, "EXISTS, a filter that no order passes", &ndb,
                      conn, true, true, true, 100, EXPECT_NONE) != 0)
            exitCode = 1;
          if (runTest(11, "EXISTS, a filter that every order passes", &ndb,
                      conn, true, true, true, -1, EXPECT_SOME) != 0)
            exitCode = 1;
          if (testUnprunedSemiJoinRefused(&ndb) != 0) exitCode = 1;
          /* Tests 13-18: dynamic_first_match_plan.md (DFM-3). */
          if (runNullRowBatchTest(19, "NOT EXISTS, 70 NULL rows in one leaf"
                                  " batch", &ndb, conn, false) != 0)
            exitCode = 1;
          if (runNullRowBatchTest(20, "the same with dynamic first match",
                                  &ndb, conn, true) != 0)
            exitCode = 1;
        }
        dropTables(conn);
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
