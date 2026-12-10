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
 * testJoinAggScanBelowLookup - a pushed join aggregation in which an index
 * scan hangs below a primary-key lookup while its bound comes from a table
 * above that lookup (RONDB-1124, star_schema_chain_plan.md Phase 2(a)).
 *
 * RonSQL puts the tables of an aggregating join in one chain, in the order
 * they are written, so that the aggregation, which runs on the last table,
 * can read all of them.  With Phase 2(a) an index scan written after
 * lookups hangs below the last of them and keeps its key source:
 *
 *   root (scan) -> dim (lookup, key from root) -> fact (scan, bound from
 *   root, parent pinned to dim)
 *
 * Every query here is built the way RonSQL builds it: each operation is
 * the child of the one before it, pinned with setParent when its key comes
 * from further up; INNER operations get MatchNonNull, a joined scan gets
 * setParallelScans(0).
 *
 * Every case is run by mysqld as SQL too, with join pushdown off, and the
 * groups must be the same: each key, COUNT(*), and COUNT and SUM of one
 * column (f_val in the B cases).
 *
 *   B0  scan -> lookup -> scan, bound from the lookup (the shape of a
 *       scan below its key source; the control for the cases below)
 *   B1  scan -> lookup -> scan, bound from the root; keys from the lookup
 *       and from the root
 *   B2  scan -> lookup -> lookup -> scan, bound from the root, a key from
 *       every level
 *   B3  B1 where the aggregation does not read the lookup, which has no
 *       row for a fifth of the root rows: it only removes rows
 *   B4  scan -> scan -> lookup -> lookup -> scan -> lookup (TPC-H Q9 with
 *       partsupp first): the lower scan bounded two levels up, the
 *       aggregation on a lookup below it, keys from the root, from a
 *       lookup above the lower scan and from its own table, the summed
 *       column from the lower scan
 *   B5  B1 and B2 with a LEFT scan last: a root row without a fact row
 *       is counted by COUNT(*) and not by COUNT(f_val)
 *   B6  B1 with the scanned table partitioned on the bound column, so
 *       that the scan is pruned by a key from the grandparent
 *   B7  B1 with a lower bound on the next index column from the lookup:
 *       the bound has operands from two levels
 *
 * An outer-joined table in the middle, below an INNER lookup.  When it
 * has no row, DBSPJ builds the NULL-extended row of the aggregation from
 * the row of the scan above it, and took the lookup in between as NULL
 * too (Dbspj::appendFromParent; RONDB-1124).  The INNER lookup has no row
 * for a fifth of the root rows: those are not in the join and must get no
 * NULL-extended row.  COUNT and SUM are over a column of the last table.
 *
 *   C1  scan -> lookup -> LEFT lookup -> LEFT lookup, each keyed from the
 *       one before it; keys from the INNER lookup and the root
 *   C2  C1 with the first LEFT lookup keyed from the root
 *   C3  scan -> lookup -> LEFT scan (bound from the root) -> LEFT lookup.
 *       The LEFT scan takes several batches.  DBSPJ finds the parent rows
 *       without a row of such a scan by a match bit on the parent row,
 *       and Dbspj::cleanupBatch cleared that bit between the batches of
 *       the scan: a parent row whose rows came in an earlier batch got a
 *       NULL-extended row as well, so COUNT(*) was too high, by a number
 *       that changed from run to run
 *   C4  C3 with two INNER lookups above the LEFT scan, the second of
 *       which also removes rows
 *
 * A scan with a parent gets a block of the values it takes from its
 * parents with every range, one for each parent row, and DBTUP takes
 * less than 32768 words of attribute information for one scan request.
 *
 *   D1  B1 with a key of 240 bytes from the lookup: 990 parent rows a
 *       batch, 68 words a block, are 67,000 words, more than DBTUP
 *       takes (error 874).  The NDB API gives the scan above a batch
 *       whose blocks fit (NdbQueryOperationImpl::calculateBatchedRows)
 *
 * A LEFT scan as the last table below a LEFT scan (star_schema_chain_plan.md
 * §4.2), a chain RonSQL makes today, e.g. customer LEFT JOIN orders LEFT
 * JOIN lineitem.  After each round of the last scan,
 * Dbspj::handleAggLeafScanComplete looks for the parent rows without a
 * row of an outer-joined scan above it (handleAggAncestorComplete)
 * whenever that scan had completed a batch; the wait until such a scan
 * has completed all its fragments was for lookups only.  A root row whose
 * fact rows came in a later batch of the fact scan got a NULL-extended
 * row as well, so COUNT(*) was too high, by a number that changed from
 * run to run (L1 and L2 failed on 2026-12-10, L0 passed).  Fixed in
 * Dbspj::handleAggAncestorComplete: a scan is swept only when it has
 * completed all its fragments.  COUNT and SUM are over a column of the
 * last table, sbl_det.
 *
 *   L0  scan -> scan -> scan, INNER, each bounded from the one before:
 *       the control (no aggregate test had a scan below a scan below
 *       the root as the last table)
 *   L1  L0 with both scans LEFT
 *   L2  scan -> lookup -> LEFT scan (bound from the root) -> LEFT scan:
 *       L1 below an INNER lookup, the chain RonSQL makes for customer,
 *       nation, LEFT orders, LEFT lineitem
 *
 * Tables beside the path to the last table (star_schema_chain_plan.md
 * §4.1): an operation joined below the root beside the one before it,
 * not pinned below it.  A scan there is not joined as SQL joins it:
 * beside a lookup leaf it never runs, beside a scan leaf the leaf is not
 * multiplied by its rows.  DBSPJ refuses such a tree
 * (DbspjErr::OffPathAggScan, 20026); a lookup beside the path is joined
 * right.
 *
 *   X1  scan -> lookup, and a scan leaf beside the lookup: B3 with the
 *       scan not pinned below the lookup.  Gave no group at all on
 *       2026-12-10, where mysqld has 7 (B3, the same chained, is right):
 *       the lookup, with no child, filter or user projection, read
 *       nothing, so its rows never came back to DBSPJ to start the scan
 *       that the execution plan puts after it.  Fixed in Dbspj::parseDA:
 *       such a lookup reads its correlation factor
 *   X2  scan -> scan, and a lookup leaf beside the scan: refused
 *   X3  scan -> scan, and a scan leaf beside it: refused
 *   X4  X1 with the lookup LEFT.  DBSPJ plans an outer-joined lookup
 *       after the scan, so the scan starts from the root's rows and not
 *       from the lookup's: tells whether X1's fault is in starting a
 *       scan from the rows of a lookup beside it
 *   X5  scan -> INNER lookup, and beside it LEFT scan -> LEFT scan leaf,
 *       the tree RonSQL makes for ronsql_cte_dd_star_agg sa-23.  The
 *       lookup removes a fifth of the root rows; DBSPJ starts the LEFT
 *       branch from the rows it keeps, but gave each root row it removed
 *       a NULL-extended row of the first LEFT scan, since only the INNER
 *       lookups on the path were checked (2026-12-10; fixed in
 *       Dbspj::handleAggAncestorComplete)
 *
 * A lookup below an INNER scan that is not the root, keyed from the root
 * above the scan (star_schema_chain_plan.md §4.3, Phase 2(b): RonSQL moves
 * an INNER or LEFT lookup written after an INNER scan below it; MTR
 * ronsql_cte_dd_star_agg sa-20 to sa-22).
 * The lookup runs once for each row of the scan, and its key comes from
 * the row of the root, which DBSPJ keeps while the scan runs in several
 * batches.  An outer-joined lookup without a row gets a NULL-extended row
 * built from the scan row.  COUNT and SUM are over f_val, which the
 * aggregation reads from the scan row, so a NULL-extended row that lost
 * it is counted by COUNT(*) and not by COUNT(f_val).
 *
 *   E1  scan -> scan (bound from the root) -> lookup leaf keyed from the
 *       root; the lookup has no row for a fifth of the root rows
 *   E2  E1 with the lookup LEFT: the root rows with dim_id 40..49 go to
 *       the group of a NULL d_label
 *   E3  scan -> scan (bound from the root) -> lookup keyed from the root
 *       -> lookup leaf keyed from the lookup above it, first all INNER,
 *       then with both lookups LEFT: an outer-joined lookup in the middle
 *       below a scan that is not the root, which no aggregate test had
 *
 * A scan below an INNER scan that is not the root, bound from the root
 * above it (star_schema_chain_plan.md §4.4, Phase 2(c); RonSQL does not
 * make these trees yet: it moves a scan only below lookups, so a scan
 * bound from above another scan stays beside it and G1 refuses the
 * query, sa-P4).  The lower scan gets a range for each row of the upper
 * one, all with the same bound from the root row, which DBSPJ keeps
 * while the upper scan runs in several batches.
 *
 *   F1  scan -> scan -> scan leaf bound from the root: sbl_factp, a copy
 *       of sbl_fact, below sbl_fact, so a root row with n fact rows gives
 *       n * n rows
 *   F2  scan -> scan -> scan bound from the root -> lookup leaf keyed
 *       from the lower scan
 *   F3  F1 with a LEFT leaf, sbl_det bound by the root's id: a root row
 *       whose id 3 divides has no such row, and each of its fact rows
 *       gets a NULL-extended row
 *   F4  scan -> scan -> scan -> lookup leaf, each keyed from the one
 *       before it: a lookup leaf below two scans with no lookup between
 *       them, which no aggregate test had
 *
 * SBL_CASES in the environment runs only the cases whose label starts
 * with one of its comma-separated prefixes, e.g. SBL_CASES=X1,X4.
 *
 * The tables are large enough for several batches at both scan levels.
 * All cases are run again with error insert 4041, which makes the data
 * nodes send groups before the scan is done, so that the API merges them.
 *
 * Tables are created through MySQL.
 */

#include <ndb_global.h>
#include <ndb_opts.h>
#include <NdbApi.hpp>
#include <NdbRestarter.hpp>
#include "NdbQueryBuilder.hpp"
#include "NdbQueryOperation.hpp"

#include <mysql.h>

#include <algorithm>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <string>
#include <vector>

static bool verbose = false;
#define V(...) do { if (verbose) printf(__VA_ARGS__); } while(0)

static MYSQL *connectMysql(int mysqlPort) {
  MYSQL *conn = mysql_init(nullptr);
  if (conn == nullptr) {
    fprintf(stderr, "mysql_init failed\n");
    return nullptr;
  }
  if (mysql_real_connect(conn, "127.0.0.1", "root", "",
                         "test", mysqlPort, nullptr, 0) == nullptr) {
    fprintf(stderr, "mysql_real_connect failed: %s\n", mysql_error(conn));
    mysql_close(conn);
    return nullptr;
  }
  return conn;
}

static int runQuery(MYSQL *conn, const char *sql) {
  if (mysql_query(conn, sql) != 0) {
    fprintf(stderr, "SQL failed (%.200s): %s\n", sql, mysql_error(conn));
    return -1;
  }
  return 0;
}

/* Each row of a query as one string, the columns separated by '|' and a
 * NULL written as NULL */
static int runRowsQuery(MYSQL *conn, const std::string &sql,
                        std::vector<std::string> &rowsOut) {
  rowsOut.clear();
  if (mysql_query(conn, sql.c_str()) != 0) {
    fprintf(stderr, "SQL failed (%s): %s\n", sql.c_str(), mysql_error(conn));
    return -1;
  }
  MYSQL_RES *res = mysql_store_result(conn);
  if (res == nullptr) {
    fprintf(stderr, "No result (%s): %s\n", sql.c_str(), mysql_error(conn));
    return -1;
  }
  const unsigned numFields = mysql_num_fields(res);
  MYSQL_ROW row;
  while ((row = mysql_fetch_row(res)) != nullptr) {
    std::string text;
    for (unsigned f = 0; f < numFields; f++) {
      if (f != 0) text += "|";
      text += (row[f] == nullptr) ? "NULL" : row[f];
    }
    rowsOut.push_back(text);
  }
  mysql_free_result(res);
  return 0;
}

/* ------------------------------------------------------------------ */
/* Schema                                                              */
/* ------------------------------------------------------------------ */

static const int numRoots = 6000;
static const int numTops = 12;
static const int numDims = 40;
static const int numDim2s = 8;
static const int numLeafs = 25;

static const char *const allTables =
    "sbl_top, sbl_root, sbl_dim, sbl_dim2, sbl_fact, sbl_factp, sbl_leaf, "
    "sbl_det";

/* Collects the rows of one table and inserts them a thousand at a time */
class RowInserter {
 public:
  RowInserter(MYSQL *conn, const char *table)
      : m_conn(conn), m_table(table), m_rows(0) {}

  int add(const char *row) {
    m_sql += (m_rows == 0) ? "INSERT INTO " + m_table + " VALUES " : ", ";
    m_sql += row;
    m_rows++;
    if (m_rows == 1000) return flush();
    return 0;
  }

  int flush() {
    if (m_rows == 0) return 0;
    const int rc = runQuery(m_conn, m_sql.c_str());
    m_sql.clear();
    m_rows = 0;
    return rc;
  }

 private:
  MYSQL *m_conn;
  std::string m_table;
  std::string m_sql;
  int m_rows;
};

/*
 * sbl_top    12 rows.
 * sbl_root   6000 rows, each below one sbl_top row.  dim_id runs over
 *            0..49 and sbl_dim has 0..39, so an INNER join with sbl_dim
 *            removes a fifth of the rows.
 * sbl_dim    dim2_id runs over 0..9 and sbl_dim2 has 0..7.  d_text is a
 *            CHAR(60) in utf8mb4, 240 bytes in every row, with a text
 *            for each d_label.
 * sbl_fact   1 to 5 rows for each root row whose id 4 does not divide;
 *            the others have none.  f_val is different in every row, so
 *            the COUNT and the SUM of a group tell which rows are in it.
 *            leaf_id runs over 0..29 and sbl_leaf has 0..24.
 * sbl_factp  the rows of sbl_fact, partitioned on root_id.
 * sbl_det    0, 1 or 2 rows for each fact row (its id MOD 3), with an
 *            ordered index on fact_id.  x_amt is different in every row.
 */
static int setupSchema(MYSQL *conn) {
  const std::string drop = std::string("DROP TABLE IF EXISTS ") + allTables;
  if (runQuery(conn, drop.c_str()) != 0) return -1;
  if (runQuery(conn,
        "CREATE TABLE sbl_top ("
        "  id INT NOT NULL PRIMARY KEY,"
        "  t_zone INT NOT NULL"
        ") ENGINE=NDB") != 0) return -1;
  if (runQuery(conn,
        "CREATE TABLE sbl_root ("
        "  id INT NOT NULL PRIMARY KEY,"
        "  top_id INT NOT NULL,"
        "  r_grp INT NOT NULL,"
        "  dim_id INT NOT NULL,"
        "  INDEX idx_sbl_root_top (top_id)"
        ") ENGINE=NDB") != 0) return -1;
  if (runQuery(conn,
        "CREATE TABLE sbl_dim ("
        "  id INT NOT NULL PRIMARY KEY,"
        "  d_label INT NOT NULL,"
        "  dim2_id INT NOT NULL,"
        "  d_cut INT NOT NULL,"
        "  d_text CHAR(60) CHARACTER SET utf8mb4 NOT NULL"
        ") ENGINE=NDB") != 0) return -1;
  if (runQuery(conn,
        "CREATE TABLE sbl_dim2 ("
        "  id INT NOT NULL PRIMARY KEY,"
        "  a_area INT NOT NULL"
        ") ENGINE=NDB") != 0) return -1;
  if (runQuery(conn,
        "CREATE TABLE sbl_fact ("
        "  id INT NOT NULL PRIMARY KEY,"
        "  root_id INT NOT NULL,"
        "  f_seq INT NOT NULL,"
        "  f_val INT NOT NULL,"
        "  leaf_id INT NOT NULL,"
        "  INDEX idx_sbl_fact_root (root_id, f_seq)"
        ") ENGINE=NDB") != 0) return -1;
  if (runQuery(conn,
        "CREATE TABLE sbl_factp ("
        "  root_id INT NOT NULL,"
        "  f_seq INT NOT NULL,"
        "  f_val INT NOT NULL,"
        "  PRIMARY KEY (root_id, f_seq)"
        ") ENGINE=NDB PARTITION BY KEY (root_id)") != 0) return -1;
  if (runQuery(conn,
        "CREATE TABLE sbl_leaf ("
        "  id INT NOT NULL PRIMARY KEY,"
        "  l_w INT NOT NULL"
        ") ENGINE=NDB") != 0) return -1;
  if (runQuery(conn,
        "CREATE TABLE sbl_det ("
        "  id INT NOT NULL PRIMARY KEY,"
        "  fact_id INT NOT NULL,"
        "  x_seq INT NOT NULL,"
        "  x_amt INT NOT NULL,"
        "  INDEX idx_sbl_det_fact (fact_id, x_seq)"
        ") ENGINE=NDB") != 0) return -1;

  char row[128];
  RowInserter top(conn, "sbl_top");
  for (int id = 1; id <= numTops; id++) {
    snprintf(row, sizeof(row), "(%d, %d)", id, id % 3);
    if (top.add(row) != 0) return -1;
  }
  if (top.flush() != 0) return -1;

  RowInserter dim(conn, "sbl_dim");
  for (int id = 0; id < numDims; id++) {
    snprintf(row, sizeof(row),
             "(%d, %d, %d, %d, 'label %d %s')", id, id % 5, id % 10, id % 4,
             id % 5, "of the dimension, forty characters long");
    if (dim.add(row) != 0) return -1;
  }
  if (dim.flush() != 0) return -1;

  RowInserter dim2(conn, "sbl_dim2");
  for (int id = 0; id < numDim2s; id++) {
    snprintf(row, sizeof(row), "(%d, %d)", id, id % 3);
    if (dim2.add(row) != 0) return -1;
  }
  if (dim2.flush() != 0) return -1;

  RowInserter leaf(conn, "sbl_leaf");
  for (int id = 0; id < numLeafs; id++) {
    snprintf(row, sizeof(row), "(%d, %d)", id, id % 6);
    if (leaf.add(row) != 0) return -1;
  }
  if (leaf.flush() != 0) return -1;

  RowInserter root(conn, "sbl_root");
  RowInserter fact(conn, "sbl_fact");
  RowInserter factp(conn, "sbl_factp");
  RowInserter det(conn, "sbl_det");
  int factId = 0;
  int detId = 0;
  for (int id = 1; id <= numRoots; id++) {
    snprintf(row, sizeof(row), "(%d, %d, %d, %d)", id, 1 + id % numTops,
             id % 7, id % 50);
    if (root.add(row) != 0) return -1;
    if (id % 4 == 0) continue;
    const int numFacts = 1 + id % 5;
    for (int seq = 0; seq < numFacts; seq++) {
      factId++;
      snprintf(row, sizeof(row), "(%d, %d, %d, %d, %d)", factId, id, seq,
               3 * id + seq, (id + seq) % 30);
      if (fact.add(row) != 0) return -1;
      snprintf(row, sizeof(row), "(%d, %d, %d)", id, seq, 3 * id + seq);
      if (factp.add(row) != 0) return -1;
      for (int detSeq = 0; detSeq < factId % 3; detSeq++) {
        detId++;
        snprintf(row, sizeof(row), "(%d, %d, %d, %d)", detId, factId, detSeq,
                 7 * factId + detSeq);
        if (det.add(row) != 0) return -1;
      }
    }
  }
  if (root.flush() != 0 || fact.flush() != 0 || factp.flush() != 0 ||
      det.flush() != 0) {
    return -1;
  }
  V("Loaded %d root rows, %d fact rows and %d detail rows\n", numRoots,
    factId, detId);
  return 0;
}

static void dropSchema(MYSQL *conn) {
  const std::string drop = std::string("DROP TABLE IF EXISTS ") + allTables;
  runQuery(conn, drop.c_str());
}

/* ------------------------------------------------------------------ */
/* A case: a chain of operations and the aggregation on the last one   */
/* ------------------------------------------------------------------ */

static const int maxJoined = 5;
static const int maxKeys = 3;

/* A joined operation.  Operation 0 is the scanned root; the joined
 * operations are 1, 2, ... in the order given, each the child of the one
 * before it. */
struct OpSpec {
  const char *table;
  /* The ordered index of a scan; nullptr for a lookup by primary key */
  const char *index;
  /* The operation and the column that give the key of a lookup, or the
   * equality bound on the first index column of a scan */
  int keyOp;
  const char *keyCol;
  /* -1, or the operation and the column that give an inclusive lower
   * bound on the second index column of a scan */
  int rangeOp;
  const char *rangeCol;
  bool leftJoin;
  /* Beside the operation before it: the child of its key source, not
   * pinned below the operation before it (the X cases) */
  bool beside;
};

/* A GROUP BY key: a column of an operation.  Keys of operations above the
 * last one come first. */
struct KeySpec {
  int op;
  const char *col;
};

struct CaseSpec {
  const char *label;
  const char *rootTable;
  int numJoined;
  OpSpec joined[maxJoined];
  int numKeys;
  KeySpec keys[maxKeys];
  /* The column that is counted and summed */
  int valOp;
  const char *valCol;
  /* A case with fewer groups tests nothing */
  unsigned minGroups;
  /* The same query for mysqld: the keys, COUNT(*), and COUNT and
   * COALESCE(SUM, 0) of the value column */
  const char *sql;
  /* 0, or the error the data nodes must refuse the query with; sql is
   * then not run */
  int expectError;
};

/* DbspjErr::OffPathAggScan: a scan that is neither the aggregation leaf
 * nor its ancestor */
static const int offPathAggScan = 20026;

/* A column of another operation that the aggregation reads */
struct LinkSpec {
  int op;
  const char *col;
};

/* The groups of a finished aggregation, one string each: the keys, the
 * two COUNTs and the SUM, as runRowsQuery writes a row.  The SUM of a
 * group with no value is written as 0. */
static int fetchGroups(NdbAggregator *agg, int numKeys,
                       std::vector<std::string> &groups) {
  groups.clear();
  for (;;) {
    NdbAggregator::ResultRecord rec = agg->FetchResultRecord();
    if (rec.end()) break;
    std::string text;
    char buf[96];
    for (int k = 0; k < numKeys; k++) {
      NdbAggregator::Column col = rec.FetchGroupbyColumn();
      if (col.end()) {
        fprintf(stderr, "Key %d of a group is missing\n", k);
        return -1;
      }
      if (col.is_null()) {
        text += "NULL|";
        continue;
      }
      if (col.type() == NdbDictionary::Column::Char) {
        /* A CHAR is padded with spaces to its full length; mysqld shows
         * it without them. */
        const char *bytes = col.data();
        Uint32 len = col.byte_size();
        while (len > 0 && (bytes[len - 1] == ' ' || bytes[len - 1] == 0)) {
          len--;
        }
        text.append(bytes, len);
        text += "|";
        continue;
      }
      if (col.type() != NdbDictionary::Column::Int) {
        fprintf(stderr, "Key %d has the unexpected type %d\n", k,
                (int)col.type());
        return -1;
      }
      snprintf(buf, sizeof(buf), "%d|", col.data_int32());
      text += buf;
    }
    NdbAggregator::Column endCol = rec.FetchGroupbyColumn();
    NdbAggregator::Result countAll = rec.FetchAggregationResult();
    NdbAggregator::Result countVal = rec.FetchAggregationResult();
    NdbAggregator::Result sum = rec.FetchAggregationResult();
    NdbAggregator::Result endRes = rec.FetchAggregationResult();
    if (!endCol.end() || countAll.end() || countVal.end() || sum.end() ||
        !endRes.end() || countAll.is_null()) {
      fprintf(stderr, "A group does not have %d keys, two COUNTs and a "
              "SUM\n", numKeys);
      return -1;
    }
    snprintf(buf, sizeof(buf), "%llu|%llu|%lld",
             (unsigned long long)countAll.data_uint64(),
             countVal.is_null() ? 0ULL
                                : (unsigned long long)countVal.data_uint64(),
             sum.is_null() ? 0LL : (long long)sum.data_int64());
    groups.push_back(text + buf);
  }
  return 0;
}

/* Builds the aggregation program of the last operation.  links gets the
 * columns of other operations it reads, in the order of their positions:
 * the GROUP BY keys first. */
static int buildAggregation(const CaseSpec &cs, NdbAggregator &agg,
                            const NdbDictionary::Table *const *tabs,
                            LinkSpec *links, int &numLinks) {
  const int leaf = cs.numJoined;
  numLinks = 0;
  bool ok = true;
  for (int k = 0; k < cs.numKeys && ok; k++) {
    const KeySpec &key = cs.keys[k];
    if (key.op == leaf) {
      ok = agg.GroupBy(key.col);
      continue;
    }
    const NdbDictionary::Column *col = tabs[key.op]->getColumn(key.col);
    if (col == nullptr) {
      fprintf(stderr, "No column %s in operation %d\n", key.col, key.op);
      return -1;
    }
    ok = agg.GroupByLinked(numLinks, col);
    links[numLinks].op = key.op;
    links[numLinks].col = key.col;
    numLinks++;
  }
  /* Register 0: the constant 1, for COUNT(*).  Register 1: the value. */
  ok = ok && agg.LoadUint64(1, 0);
  if (ok && cs.valOp == leaf) {
    ok = agg.LoadColumn(cs.valCol, 1);
  } else if (ok) {
    const NdbDictionary::Column *col = tabs[cs.valOp]->getColumn(cs.valCol);
    if (col == nullptr) {
      fprintf(stderr, "No column %s in operation %d\n", cs.valCol, cs.valOp);
      return -1;
    }
    ok = agg.LoadLinkedColumn(numLinks, 1, col);
    links[numLinks].op = cs.valOp;
    links[numLinks].col = cs.valCol;
    numLinks++;
  }
  ok = ok && agg.Count(0, 0) && agg.Count(1, 1) && agg.Sum(2, 1) &&
       agg.Finalize();
  if (!ok) {
    fprintf(stderr, "Aggregation program build failed: %s\n",
            agg.GetError().err_msg_);
    return -1;
  }
  return 0;
}

/* Defines joined operation opNo of a case.  Returns nullptr on failure. */
static const NdbQueryOperationDef *defineJoined(
    NdbQueryBuilder *qb, NdbDictionary::Dictionary *dict, const CaseSpec &cs,
    int opNo, const NdbDictionary::Table *const *tabs,
    const NdbQueryOperationDef *const *opDefs, NdbAggregator &agg,
    const LinkSpec *links, int numLinks) {
  const OpSpec &op = cs.joined[opNo - 1];
  NdbQueryOptions opts;
  if (!op.leftJoin && opts.setMatchType(NdbQueryOptions::MatchNonNull) != 0) {
    fprintf(stderr, "setMatchType failed\n");
    return nullptr;
  }
  /* RonSQL pins the tree parent when it is not the key source */
  if (!op.beside && op.keyOp != opNo - 1 &&
      opts.setParent(opDefs[opNo - 1]) != 0) {
    fprintf(stderr, "setParent failed\n");
    return nullptr;
  }
  if (opNo == cs.numJoined) {
    if (opts.setAggregation(agg) != 0) {
      fprintf(stderr, "setAggregation failed\n");
      return nullptr;
    }
    for (int j = 0; j < numLinks; j++) {
      const NdbLinkedOperand *linked =
          qb->linkedValue(opDefs[links[j].op], links[j].col);
      if (linked == nullptr || opts.addLinkedProjection(linked) != 0) {
        fprintf(stderr, "Linked projection %s of operation %d failed: %s\n",
                links[j].col, links[j].op, qb->getNdbError().message);
        return nullptr;
      }
    }
  }
  const NdbQueryOperand *key = qb->linkedValue(opDefs[op.keyOp], op.keyCol);
  if (key == nullptr) {
    fprintf(stderr, "linkedValue %s of operation %d failed: %s\n", op.keyCol,
            op.keyOp, qb->getNdbError().message);
    return nullptr;
  }
  const NdbQueryOperand *keys[] = {key, nullptr};
  const NdbQueryOperationDef *def = nullptr;
  if (op.index == nullptr) {
    def = qb->readTuple(tabs[opNo], keys, &opts);
  } else {
    const NdbDictionary::Index *index = dict->getIndex(op.index, op.table);
    if (index == nullptr) {
      fprintf(stderr, "No index %s on %s: %s\n", op.index, op.table,
              dict->getNdbError().message);
      return nullptr;
    }
    if (opts.setParallelScans(0) != 0) {
      fprintf(stderr, "setParallelScans failed\n");
      return nullptr;
    }
    if (op.rangeOp < 0) {
      NdbQueryIndexBound bound(keys);
      def = qb->scanIndex(index, tabs[opNo], &bound, &opts);
    } else {
      const NdbQueryOperand *range =
          qb->linkedValue(opDefs[op.rangeOp], op.rangeCol);
      if (range == nullptr) {
        fprintf(stderr, "linkedValue %s of operation %d failed: %s\n",
                op.rangeCol, op.rangeOp, qb->getNdbError().message);
        return nullptr;
      }
      const NdbQueryOperand *low[] = {key, range, nullptr};
      NdbQueryIndexBound bound(low, true, keys, true);
      def = qb->scanIndex(index, tabs[opNo], &bound, &opts);
    }
  }
  if (def == nullptr) {
    fprintf(stderr, "Operation %d (%s) could not be defined: %d %s\n", opNo,
            op.table, qb->getNdbError().code, qb->getNdbError().message);
  }
  return def;
}

/* Runs the pushed join of a case and returns its groups.  ndbError gets
 * the error code when the query fails to execute; that failure is printed
 * only when the case does not expect it. */
static int runPushedJoin(Ndb *ndb, const CaseSpec &cs,
                         std::vector<std::string> &groups, int &ndbError) {
  groups.clear();
  ndbError = 0;
  NdbDictionary::Dictionary *dict = ndb->getDictionary();
  const NdbDictionary::Table *tabs[maxJoined + 1];
  tabs[0] = dict->getTable(cs.rootTable);
  for (int i = 0; i < cs.numJoined; i++) {
    tabs[i + 1] = dict->getTable(cs.joined[i].table);
  }
  for (int i = 0; i <= cs.numJoined; i++) {
    if (tabs[i] == nullptr) {
      fprintf(stderr, "Cannot find the table of operation %d: %s\n", i,
              dict->getNdbError().message);
      return -1;
    }
  }

  NdbAggregator agg(tabs[cs.numJoined]);
  LinkSpec links[maxKeys + 1];
  int numLinks = 0;
  if (buildAggregation(cs, agg, tabs, links, numLinks) != 0) return -1;

  NdbQueryBuilder *qb = NdbQueryBuilder::create();
  if (qb == nullptr) {
    fprintf(stderr, "NdbQueryBuilder::create failed\n");
    return -1;
  }
  const NdbQueryDef *queryDef = nullptr;
  do {
    const NdbQueryOperationDef *opDefs[maxJoined + 1];
    /* The number of parallel scans is the query's: RonSQL gives it to the
     * root and to every joined scan. */
    NdbQueryOptions rootOpts;
    if (rootOpts.setParallelScans(0) != 0) {
      fprintf(stderr, "setParallelScans failed on the root\n");
      break;
    }
    opDefs[0] = qb->scanTable(tabs[0], &rootOpts);
    if (opDefs[0] == nullptr) {
      fprintf(stderr, "scanTable failed: %s\n", qb->getNdbError().message);
      break;
    }
    bool defined = true;
    for (int opNo = 1; opNo <= cs.numJoined && defined; opNo++) {
      opDefs[opNo] = defineJoined(qb, dict, cs, opNo, tabs, opDefs, agg,
                                  links, numLinks);
      defined = (opDefs[opNo] != nullptr);
    }
    if (!defined) break;
    queryDef = qb->prepare(ndb);
    if (queryDef == nullptr) {
      fprintf(stderr, "prepare failed: %d %s\n", qb->getNdbError().code,
              qb->getNdbError().message);
    }
  } while (false);
  qb->destroy();
  if (queryDef == nullptr) {
    return -1;
  }

  NdbTransaction *trans = ndb->startTransaction();
  if (trans == nullptr) {
    fprintf(stderr, "startTransaction failed: %s\n",
            ndb->getNdbError().message);
    queryDef->destroy();
    return -1;
  }
  int result = -1;
  NdbQuery *query = nullptr;
  do {
    query = trans->createQuery(queryDef);
    if (query == nullptr) {
      fprintf(stderr, "createQuery failed: %d %s\n",
              trans->getNdbError().code, trans->getNdbError().message);
      break;
    }
    if (trans->execute(NdbTransaction::NoCommit) != 0) {
      ndbError = trans->getNdbError().code;
      if (cs.expectError == 0) {
        fprintf(stderr, "execute failed: %d %s\n", trans->getNdbError().code,
                trans->getNdbError().message);
      }
      break;
    }
    NdbQuery::NextResultOutcome outcome;
    while ((outcome = query->nextResult(true)) ==
           NdbQuery::NextResult_gotRow) {
    }
    if (outcome == NdbQuery::NextResult_error) {
      ndbError = query->getNdbError().code;
      if (cs.expectError == 0) {
        fprintf(stderr, "nextResult failed: %d %s\n",
                query->getNdbError().code, query->getNdbError().message);
      }
      break;
    }
    NdbAggregator *resultAgg = query->getAggregator();
    if (resultAgg == nullptr) {
      fprintf(stderr, "The query has no aggregator\n");
      break;
    }
    if (fetchGroups(resultAgg, cs.numKeys, groups) != 0) break;
    result = 0;
  } while (false);
  if (query != nullptr) {
    query->close();
  }
  ndb->closeTransaction(trans);
  queryDef->destroy();
  return result;
}

static void printGroups(const char *what,
                        const std::vector<std::string> &list) {
  fprintf(stderr, "  %s (%u groups):", what, (unsigned)list.size());
  for (size_t i = 0; i < list.size(); i++) {
    fprintf(stderr, " [%s]", list[i].c_str());
  }
  fprintf(stderr, "\n");
}

/* Runs a case in mysqld and as a pushed join, and compares the groups.
 * A case that expects an error only runs the pushed join, which the data
 * nodes must refuse with that error. */
static int checkCase(Ndb *ndb, MYSQL *conn, const CaseSpec &cs) {
  std::vector<std::string> expected;
  std::vector<std::string> actual;
  int ndbError = 0;
  if (cs.expectError != 0) {
    const int rc = runPushedJoin(ndb, cs, actual, ndbError);
    if (rc == 0 || ndbError != cs.expectError) {
      fprintf(stderr, "FAIL %s: the data nodes must refuse the query with "
              "error %d; it gave %s %d\n", cs.label, cs.expectError,
              rc == 0 ? "groups, error" : "error", ndbError);
      return -1;
    }
    V("  OK  %-22s refused, error %d\n", cs.label, ndbError);
    return 0;
  }
  if (runRowsQuery(conn, cs.sql, expected) != 0) return -1;
  if (runPushedJoin(ndb, cs, actual, ndbError) != 0) {
    fprintf(stderr, "FAIL %s: the pushed join failed (%s)\n", cs.label,
            cs.sql);
    return -1;
  }
  std::sort(expected.begin(), expected.end());
  std::sort(actual.begin(), actual.end());
  if (expected != actual) {
    fprintf(stderr, "FAIL %s: %s (keys, COUNT(*), and COUNT and SUM of the "
            "value column of each group)\n", cs.label, cs.sql);
    printGroups("mysqld    ", expected);
    printGroups("data nodes", actual);
    return -1;
  }
  if (expected.size() < cs.minGroups) {
    fprintf(stderr, "FAIL %s: %s gives %u groups, so the case tests "
            "nothing\n", cs.label, cs.sql, (unsigned)expected.size());
    return -1;
  }
  V("  OK  %-22s %3u groups\n", cs.label, (unsigned)expected.size());
  return 0;
}

/* ------------------------------------------------------------------ */
/* The cases                                                           */
/* ------------------------------------------------------------------ */

#define SBL_AGGS "COUNT(*), COUNT(f.f_val), COALESCE(SUM(f.f_val), 0)"
#define SBL_LEAF_AGGS "COUNT(*), COUNT(l.l_w), COALESCE(SUM(l.l_w), 0)"
#define SBL_DET_AGGS "COUNT(*), COUNT(x.x_amt), COALESCE(SUM(x.x_amt), 0)"
#define SBL_FACTP_AGGS "COUNT(*), COUNT(p.f_val), COALESCE(SUM(p.f_val), 0)"
#define SBL_DET_IDX "idx_sbl_det_fact"
#define SBL_ROOT_DIM \
  "FROM sbl_root AS r JOIN sbl_dim AS d ON d.id = r.dim_id "
#define SBL_FACT_IDX "idx_sbl_fact_root"
#define SBL_ROOT_FACT \
  "FROM sbl_root AS r JOIN sbl_fact AS f ON f.root_id = r.id "

static const CaseSpec allCases[] = {
  /* B0: fact is bounded by the lookup it hangs below.  d.id is 0..39, so
   * the facts of the root rows 1..39 are read, once for each root row
   * with that dim_id. */
  {"B0 bound from parent", "sbl_root", 2,
   {{"sbl_dim", nullptr, 0, "dim_id", -1, nullptr, false, false},
    {"sbl_fact", SBL_FACT_IDX, 1, "id", -1, nullptr, false, false}},
   2, {{1, "d_label"}, {0, "r_grp"}},
   2, "f_val", 20,
   "SELECT d.d_label, r.r_grp, " SBL_AGGS " " SBL_ROOT_DIM
   "JOIN sbl_fact AS f ON f.root_id = d.id "
   "GROUP BY d.d_label, r.r_grp", 0},

  {"B1 bound from root", "sbl_root", 2,
   {{"sbl_dim", nullptr, 0, "dim_id", -1, nullptr, false, false},
    {"sbl_fact", SBL_FACT_IDX, 0, "id", -1, nullptr, false, false}},
   2, {{1, "d_label"}, {0, "r_grp"}},
   2, "f_val", 30,
   "SELECT d.d_label, r.r_grp, " SBL_AGGS " " SBL_ROOT_DIM
   "JOIN sbl_fact AS f ON f.root_id = r.id "
   "GROUP BY d.d_label, r.r_grp", 0},

  {"B2 two lookups", "sbl_root", 3,
   {{"sbl_dim", nullptr, 0, "dim_id", -1, nullptr, false, false},
    {"sbl_dim2", nullptr, 1, "dim2_id", -1, nullptr, false, false},
    {"sbl_fact", SBL_FACT_IDX, 0, "id", -1, nullptr, false, false}},
   3, {{2, "a_area"}, {1, "d_label"}, {0, "r_grp"}},
   3, "f_val", 50,
   "SELECT d2.a_area, d.d_label, r.r_grp, " SBL_AGGS " " SBL_ROOT_DIM
   "JOIN sbl_dim2 AS d2 ON d2.id = d.dim2_id "
   "JOIN sbl_fact AS f ON f.root_id = r.id "
   "GROUP BY d2.a_area, d.d_label, r.r_grp", 0},

  {"B3 filtering lookup", "sbl_root", 2,
   {{"sbl_dim", nullptr, 0, "dim_id", -1, nullptr, false, false},
    {"sbl_fact", SBL_FACT_IDX, 0, "id", -1, nullptr, false, false}},
   1, {{0, "r_grp"}},
   2, "f_val", 7,
   "SELECT r.r_grp, " SBL_AGGS " " SBL_ROOT_DIM
   "JOIN sbl_fact AS f ON f.root_id = r.id "
   "GROUP BY r.r_grp", 0},

  {"B4 Q9 shape", "sbl_top", 5,
   {{"sbl_root", "idx_sbl_root_top", 0, "id", -1, nullptr, false, false},
    {"sbl_dim", nullptr, 1, "dim_id", -1, nullptr, false, false},
    {"sbl_dim2", nullptr, 2, "dim2_id", -1, nullptr, false, false},
    {"sbl_fact", SBL_FACT_IDX, 1, "id", -1, nullptr, false, false},
    {"sbl_leaf", nullptr, 4, "leaf_id", -1, nullptr, false, false}},
   3, {{0, "t_zone"}, {3, "a_area"}, {5, "l_w"}},
   4, "f_val", 30,
   "SELECT t.t_zone, d2.a_area, l.l_w, " SBL_AGGS " "
   "FROM sbl_top AS t JOIN sbl_root AS r ON r.top_id = t.id "
   "JOIN sbl_dim AS d ON d.id = r.dim_id "
   "JOIN sbl_dim2 AS d2 ON d2.id = d.dim2_id "
   "JOIN sbl_fact AS f ON f.root_id = r.id "
   "JOIN sbl_leaf AS l ON l.id = f.leaf_id "
   "GROUP BY t.t_zone, d2.a_area, l.l_w", 0},

  {"B5 LEFT scan", "sbl_root", 2,
   {{"sbl_dim", nullptr, 0, "dim_id", -1, nullptr, false, false},
    {"sbl_fact", SBL_FACT_IDX, 0, "id", -1, nullptr, true, false}},
   2, {{1, "d_label"}, {0, "r_grp"}},
   2, "f_val", 30,
   "SELECT d.d_label, r.r_grp, " SBL_AGGS " " SBL_ROOT_DIM
   "LEFT JOIN sbl_fact AS f ON f.root_id = r.id "
   "GROUP BY d.d_label, r.r_grp", 0},

  {"B5 LEFT scan, 2 lookups", "sbl_root", 3,
   {{"sbl_dim", nullptr, 0, "dim_id", -1, nullptr, false, false},
    {"sbl_dim2", nullptr, 1, "dim2_id", -1, nullptr, false, false},
    {"sbl_fact", SBL_FACT_IDX, 0, "id", -1, nullptr, true, false}},
   3, {{2, "a_area"}, {1, "d_label"}, {0, "r_grp"}},
   3, "f_val", 50,
   "SELECT d2.a_area, d.d_label, r.r_grp, " SBL_AGGS " " SBL_ROOT_DIM
   "JOIN sbl_dim2 AS d2 ON d2.id = d.dim2_id "
   "LEFT JOIN sbl_fact AS f ON f.root_id = r.id "
   "GROUP BY d2.a_area, d.d_label, r.r_grp", 0},

  {"B6 pruned scan", "sbl_root", 2,
   {{"sbl_dim", nullptr, 0, "dim_id", -1, nullptr, false, false},
    {"sbl_factp", "PRIMARY", 0, "id", -1, nullptr, false, false}},
   2, {{1, "d_label"}, {0, "r_grp"}},
   2, "f_val", 30,
   "SELECT d.d_label, r.r_grp, " SBL_AGGS " " SBL_ROOT_DIM
   "JOIN sbl_factp AS f ON f.root_id = r.id "
   "GROUP BY d.d_label, r.r_grp", 0},

  {"B7 bound from 2 levels", "sbl_root", 2,
   {{"sbl_dim", nullptr, 0, "dim_id", -1, nullptr, false, false},
    {"sbl_fact", SBL_FACT_IDX, 0, "id", 1, "d_cut", false, false}},
   2, {{1, "d_label"}, {0, "r_grp"}},
   2, "f_val", 30,
   "SELECT d.d_label, r.r_grp, " SBL_AGGS " " SBL_ROOT_DIM
   "JOIN sbl_fact AS f ON f.root_id = r.id AND f.f_seq >= d.d_cut "
   "GROUP BY d.d_label, r.r_grp", 0},

  {"D1 wide key", "sbl_root", 2,
   {{"sbl_dim", nullptr, 0, "dim_id", -1, nullptr, false, false},
    {"sbl_fact", SBL_FACT_IDX, 0, "id", -1, nullptr, false, false}},
   2, {{1, "d_text"}, {0, "r_grp"}},
   2, "f_val", 30,
   "SELECT d.d_text, r.r_grp, " SBL_AGGS " " SBL_ROOT_DIM
   "JOIN sbl_fact AS f ON f.root_id = r.id "
   "GROUP BY d.d_text, r.r_grp", 0},

  /* C1: sbl_dim2 has no row for dim2_id 8 and 9. */
  {"C1 LEFT lookup in middle", "sbl_root", 3,
   {{"sbl_dim", nullptr, 0, "dim_id", -1, nullptr, false, false},
    {"sbl_dim2", nullptr, 1, "dim2_id", -1, nullptr, true, false},
    {"sbl_leaf", nullptr, 2, "a_area", -1, nullptr, true, false}},
   2, {{1, "d_label"}, {0, "r_grp"}},
   3, "l_w", 30,
   "SELECT d.d_label, r.r_grp, " SBL_LEAF_AGGS " " SBL_ROOT_DIM
   "LEFT JOIN sbl_dim2 AS d2 ON d2.id = d.dim2_id "
   "LEFT JOIN sbl_leaf AS l ON l.id = d2.a_area "
   "GROUP BY d.d_label, r.r_grp", 0},

  /* C2: sbl_dim2 has a row for the root rows with dim_id 0..7 only. */
  {"C2 the same, key from root", "sbl_root", 3,
   {{"sbl_dim", nullptr, 0, "dim_id", -1, nullptr, false, false},
    {"sbl_dim2", nullptr, 0, "dim_id", -1, nullptr, true, false},
    {"sbl_leaf", nullptr, 2, "a_area", -1, nullptr, true, false}},
   2, {{1, "d_label"}, {0, "r_grp"}},
   3, "l_w", 30,
   "SELECT d.d_label, r.r_grp, " SBL_LEAF_AGGS " " SBL_ROOT_DIM
   "LEFT JOIN sbl_dim2 AS d2 ON d2.id = r.dim_id "
   "LEFT JOIN sbl_leaf AS l ON l.id = d2.a_area "
   "GROUP BY d.d_label, r.r_grp", 0},

  /* C3: a root row whose id 4 divides has no fact row, and sbl_leaf has
   * no row for leaf_id 25..29. */
  {"C3 LEFT scan in middle", "sbl_root", 3,
   {{"sbl_dim", nullptr, 0, "dim_id", -1, nullptr, false, false},
    {"sbl_fact", SBL_FACT_IDX, 0, "id", -1, nullptr, true, false},
    {"sbl_leaf", nullptr, 2, "leaf_id", -1, nullptr, true, false}},
   2, {{1, "d_label"}, {0, "r_grp"}},
   3, "l_w", 30,
   "SELECT d.d_label, r.r_grp, " SBL_LEAF_AGGS " " SBL_ROOT_DIM
   "LEFT JOIN sbl_fact AS f ON f.root_id = r.id "
   "LEFT JOIN sbl_leaf AS l ON l.id = f.leaf_id "
   "GROUP BY d.d_label, r.r_grp", 0},

  {"C4 the same, 2 lookups", "sbl_root", 4,
   {{"sbl_dim", nullptr, 0, "dim_id", -1, nullptr, false, false},
    {"sbl_dim2", nullptr, 1, "dim2_id", -1, nullptr, false, false},
    {"sbl_fact", SBL_FACT_IDX, 0, "id", -1, nullptr, true, false},
    {"sbl_leaf", nullptr, 3, "leaf_id", -1, nullptr, true, false}},
   3, {{2, "a_area"}, {1, "d_label"}, {0, "r_grp"}},
   4, "l_w", 50,
   "SELECT d2.a_area, d.d_label, r.r_grp, " SBL_LEAF_AGGS " " SBL_ROOT_DIM
   "JOIN sbl_dim2 AS d2 ON d2.id = d.dim2_id "
   "LEFT JOIN sbl_fact AS f ON f.root_id = r.id "
   "LEFT JOIN sbl_leaf AS l ON l.id = f.leaf_id "
   "GROUP BY d2.a_area, d.d_label, r.r_grp", 0},

  /* L0-L2: the keys are root columns, 350 groups for L0 and L1.  A root
   * row whose id 4 divides has no fact row, and a fact row whose id 3
   * divides has no sbl_det row. */
  {"L0 scan below scan", "sbl_root", 2,
   {{"sbl_fact", SBL_FACT_IDX, 0, "id", -1, nullptr, false, false},
    {"sbl_det", SBL_DET_IDX, 1, "id", -1, nullptr, false, false}},
   2, {{0, "r_grp"}, {0, "dim_id"}},
   2, "x_amt", 300,
   "SELECT r.r_grp, r.dim_id, " SBL_DET_AGGS " "
   "FROM sbl_root AS r JOIN sbl_fact AS f ON f.root_id = r.id "
   "JOIN sbl_det AS x ON x.fact_id = f.id "
   "GROUP BY r.r_grp, r.dim_id", 0},

  {"L1 LEFT scan below LEFT scan", "sbl_root", 2,
   {{"sbl_fact", SBL_FACT_IDX, 0, "id", -1, nullptr, true, false},
    {"sbl_det", SBL_DET_IDX, 1, "id", -1, nullptr, true, false}},
   2, {{0, "r_grp"}, {0, "dim_id"}},
   2, "x_amt", 300,
   "SELECT r.r_grp, r.dim_id, " SBL_DET_AGGS " "
   "FROM sbl_root AS r LEFT JOIN sbl_fact AS f ON f.root_id = r.id "
   "LEFT JOIN sbl_det AS x ON x.fact_id = f.id "
   "GROUP BY r.r_grp, r.dim_id", 0},

  {"L2 the same below a lookup", "sbl_root", 3,
   {{"sbl_dim", nullptr, 0, "dim_id", -1, nullptr, false, false},
    {"sbl_fact", SBL_FACT_IDX, 0, "id", -1, nullptr, true, false},
    {"sbl_det", SBL_DET_IDX, 2, "id", -1, nullptr, true, false}},
   2, {{1, "d_label"}, {0, "r_grp"}},
   3, "x_amt", 30,
   "SELECT d.d_label, r.r_grp, " SBL_DET_AGGS " " SBL_ROOT_DIM
   "LEFT JOIN sbl_fact AS f ON f.root_id = r.id "
   "LEFT JOIN sbl_det AS x ON x.fact_id = f.id "
   "GROUP BY d.d_label, r.r_grp", 0},

  /* X1-X3: the last operation is beside the one before it, below the
   * root.  The aggregation reads the root only. */
  {"X1 scan leaf beside lookup", "sbl_root", 2,
   {{"sbl_dim", nullptr, 0, "dim_id", -1, nullptr, false, false},
    {"sbl_fact", SBL_FACT_IDX, 0, "id", -1, nullptr, false, true}},
   1, {{0, "r_grp"}},
   2, "f_val", 7,
   "SELECT r.r_grp, " SBL_AGGS " " SBL_ROOT_DIM
   "JOIN sbl_fact AS f ON f.root_id = r.id "
   "GROUP BY r.r_grp", 0},

  {"X2 lookup leaf beside scan", "sbl_root", 2,
   {{"sbl_fact", SBL_FACT_IDX, 0, "id", -1, nullptr, false, false},
    {"sbl_dim", nullptr, 0, "dim_id", -1, nullptr, false, true}},
   1, {{0, "r_grp"}},
   2, "d_cut", 0, nullptr, offPathAggScan},

  {"X3 scan leaf beside scan", "sbl_root", 2,
   {{"sbl_fact", SBL_FACT_IDX, 0, "id", -1, nullptr, false, false},
    {"sbl_factp", "PRIMARY", 0, "id", -1, nullptr, false, true}},
   1, {{0, "r_grp"}},
   2, "f_val", 0, nullptr, offPathAggScan},

  {"X4 scan leaf beside LEFT lookup", "sbl_root", 2,
   {{"sbl_dim", nullptr, 0, "dim_id", -1, nullptr, true, false},
    {"sbl_fact", SBL_FACT_IDX, 0, "id", -1, nullptr, false, true}},
   1, {{0, "r_grp"}},
   2, "f_val", 7,
   "SELECT r.r_grp, " SBL_AGGS " FROM sbl_root AS r "
   "LEFT JOIN sbl_dim AS d ON d.id = r.dim_id "
   "JOIN sbl_fact AS f ON f.root_id = r.id "
   "GROUP BY r.r_grp", 0},

  /* X5: sbl_fact is beside sbl_dim below the root, sbl_det below
   * sbl_fact.  A root row whose id 4 divides has no fact row, a fact row
   * whose id 3 divides has no sbl_det row: both get their NULL-extended
   * row.  sbl_dim has no row for dim_id 40..49, and those root rows are
   * not in the join. */
  {"X5 LEFT scans beside INNER lookup", "sbl_root", 3,
   {{"sbl_dim", nullptr, 0, "dim_id", -1, nullptr, false, false},
    {"sbl_fact", SBL_FACT_IDX, 0, "id", -1, nullptr, true, true},
    {"sbl_det", SBL_DET_IDX, 2, "id", -1, nullptr, true, false}},
   1, {{0, "r_grp"}},
   3, "x_amt", 7,
   "SELECT r.r_grp, " SBL_DET_AGGS " " SBL_ROOT_DIM
   "LEFT JOIN sbl_fact AS f ON f.root_id = r.id "
   "LEFT JOIN sbl_det AS x ON x.fact_id = f.id "
   "GROUP BY r.r_grp", 0},

  /* E1-E3: the lookups hang below the fact scan, pinned with setParent,
   * sbl_dim keyed from the root.  The aggregation reads r_grp from the
   * root and f_val from the scan.  E1, E2: 35 groups, 42 with the NULL
   * d_label.  E3: sbl_dim2 has no row for dim2_id 8 and 9; 21 groups, 28
   * with the NULL a_area. */
  {"E1 lookup leaf below scan", "sbl_root", 2,
   {{"sbl_fact", SBL_FACT_IDX, 0, "id", -1, nullptr, false, false},
    {"sbl_dim", nullptr, 0, "dim_id", -1, nullptr, false, false}},
   2, {{0, "r_grp"}, {2, "d_label"}},
   1, "f_val", 30,
   "SELECT r.r_grp, d.d_label, " SBL_AGGS " " SBL_ROOT_FACT
   "JOIN sbl_dim AS d ON d.id = r.dim_id "
   "GROUP BY r.r_grp, d.d_label", 0},

  {"E2 LEFT lookup leaf below scan", "sbl_root", 2,
   {{"sbl_fact", SBL_FACT_IDX, 0, "id", -1, nullptr, false, false},
    {"sbl_dim", nullptr, 0, "dim_id", -1, nullptr, true, false}},
   2, {{0, "r_grp"}, {2, "d_label"}},
   1, "f_val", 35,
   "SELECT r.r_grp, d.d_label, " SBL_AGGS " " SBL_ROOT_FACT
   "LEFT JOIN sbl_dim AS d ON d.id = r.dim_id "
   "GROUP BY r.r_grp, d.d_label", 0},

  {"E3 lookup in middle", "sbl_root", 3,
   {{"sbl_fact", SBL_FACT_IDX, 0, "id", -1, nullptr, false, false},
    {"sbl_dim", nullptr, 0, "dim_id", -1, nullptr, false, false},
    {"sbl_dim2", nullptr, 2, "dim2_id", -1, nullptr, false, false}},
   2, {{0, "r_grp"}, {3, "a_area"}},
   1, "f_val", 15,
   "SELECT r.r_grp, d2.a_area, " SBL_AGGS " " SBL_ROOT_FACT
   "JOIN sbl_dim AS d ON d.id = r.dim_id "
   "JOIN sbl_dim2 AS d2 ON d2.id = d.dim2_id "
   "GROUP BY r.r_grp, d2.a_area", 0},

  {"E3 LEFT lookup in middle", "sbl_root", 3,
   {{"sbl_fact", SBL_FACT_IDX, 0, "id", -1, nullptr, false, false},
    {"sbl_dim", nullptr, 0, "dim_id", -1, nullptr, true, false},
    {"sbl_dim2", nullptr, 2, "dim2_id", -1, nullptr, true, false}},
   2, {{0, "r_grp"}, {3, "a_area"}},
   1, "f_val", 21,
   "SELECT r.r_grp, d2.a_area, " SBL_AGGS " " SBL_ROOT_FACT
   "LEFT JOIN sbl_dim AS d ON d.id = r.dim_id "
   "LEFT JOIN sbl_dim2 AS d2 ON d2.id = d.dim2_id "
   "GROUP BY r.r_grp, d2.a_area", 0},

  /* F1-F4: the lower scan hangs below the upper one, pinned with
   * setParent when it is bound from the root.  F1, F3: 35 groups of
   * r_grp and f_seq.  F2: sbl_leaf has no row for leaf_id 25..29; 42
   * groups of r_grp and l_w.  F4: x_seq is 0 or 1; 14 groups. */
  {"F1 scan below scan, bound from root", "sbl_root", 2,
   {{"sbl_fact", SBL_FACT_IDX, 0, "id", -1, nullptr, false, false},
    {"sbl_factp", "PRIMARY", 0, "id", -1, nullptr, false, false}},
   2, {{0, "r_grp"}, {1, "f_seq"}},
   2, "f_val", 30,
   "SELECT r.r_grp, f.f_seq, " SBL_FACTP_AGGS " " SBL_ROOT_FACT
   "JOIN sbl_factp AS p ON p.root_id = r.id "
   "GROUP BY r.r_grp, f.f_seq", 0},

  {"F2 lookup leaf below it", "sbl_root", 3,
   {{"sbl_factp", "PRIMARY", 0, "id", -1, nullptr, false, false},
    {"sbl_fact", SBL_FACT_IDX, 0, "id", -1, nullptr, false, false},
    {"sbl_leaf", nullptr, 2, "leaf_id", -1, nullptr, false, false}},
   2, {{0, "r_grp"}, {3, "l_w"}},
   3, "l_w", 35,
   "SELECT r.r_grp, l.l_w, " SBL_LEAF_AGGS " FROM sbl_root AS r "
   "JOIN sbl_factp AS p ON p.root_id = r.id "
   "JOIN sbl_fact AS f ON f.root_id = r.id "
   "JOIN sbl_leaf AS l ON l.id = f.leaf_id "
   "GROUP BY r.r_grp, l.l_w", 0},

  {"F3 LEFT scan leaf below scan, bound from root", "sbl_root", 2,
   {{"sbl_fact", SBL_FACT_IDX, 0, "id", -1, nullptr, false, false},
    {"sbl_det", SBL_DET_IDX, 0, "id", -1, nullptr, true, false}},
   2, {{0, "r_grp"}, {1, "f_seq"}},
   2, "x_amt", 30,
   "SELECT r.r_grp, f.f_seq, " SBL_DET_AGGS " " SBL_ROOT_FACT
   "LEFT JOIN sbl_det AS x ON x.fact_id = r.id "
   "GROUP BY r.r_grp, f.f_seq", 0},

  {"F4 lookup leaf below two scans", "sbl_root", 3,
   {{"sbl_fact", SBL_FACT_IDX, 0, "id", -1, nullptr, false, false},
    {"sbl_det", SBL_DET_IDX, 1, "id", -1, nullptr, false, false},
    {"sbl_leaf", nullptr, 2, "x_seq", -1, nullptr, false, false}},
   2, {{0, "r_grp"}, {3, "l_w"}},
   3, "l_w", 10,
   "SELECT r.r_grp, l.l_w, " SBL_LEAF_AGGS " " SBL_ROOT_FACT
   "JOIN sbl_det AS x ON x.fact_id = f.id "
   "JOIN sbl_leaf AS l ON l.id = x.x_seq "
   "GROUP BY r.r_grp, l.l_w", 0},
};

/* True if the case is to run: SBL_CASES unset or empty, or a prefix of
 * the label among its comma-separated prefixes */
static bool caseSelected(const char *label) {
  const char *selected = getenv("SBL_CASES");
  if (selected == nullptr || *selected == '\0') return true;
  const std::string list(selected);
  size_t start = 0;
  while (start <= list.size()) {
    size_t end = list.find(',', start);
    if (end == std::string::npos) end = list.size();
    const std::string prefix = list.substr(start, end - start);
    if (!prefix.empty() &&
        strncmp(label, prefix.c_str(), prefix.size()) == 0) {
      return true;
    }
    start = end + 1;
  }
  return false;
}

static int runCases(Ndb *ndb, MYSQL *conn) {
  const int numCases = sizeof(allCases) / sizeof(allCases[0]);
  int failed = 0;
  for (int c = 0; c < numCases; c++) {
    if (!caseSelected(allCases[c].label)) continue;
    if (checkCase(ndb, conn, allCases[c]) != 0) failed++;
  }
  if (failed != 0) {
    fprintf(stderr, "%d of %d cases failed\n", failed, numCases);
  }
  return failed == 0 ? 0 : -1;
}

/* The cases as they are, and again while the data nodes send groups to
 * the API before the scan is done (error insert 4041) */
static int runAll(Ndb *ndb, MYSQL *conn, const char *connectString) {
  V("\n=== Test: an index scan below a lookup, bound from above it ===\n");
  int result = 0;
  if (runCases(ndb, conn) != 0) result = -1;

  V("\n=== Test: the same, with groups sent early (error insert 4041) "
    "===\n");
  NdbRestarter restarter(connectString);
  if (restarter.insertErrorInAllNodes(4041) != 0) {
    fprintf(stderr, "FAIL: could not set error insert 4041\n");
    return -1;
  }
  if (runCases(ndb, conn) != 0) result = -1;
  if (restarter.insertErrorInAllNodes(0) != 0) {
    fprintf(stderr, "FAIL: could not clear error insert 4041\n");
    result = -1;
  }
  return result;
}

static void usage(const char *prog) {
  fprintf(stderr,
          "Usage: %s [options]\n"
          "  -c <connectstring>   NDB connect string (default: "
          "localhost:1186)\n"
          "  -m <port>            MySQL port (default: 3306)\n"
          "  -v, --verbose        Verbose output\n"
          "  -h, --help           Show help\n",
          prog);
}

int main(int argc, char **argv) {
  const char *connectString = "localhost:1186";
  int mysqlPort = 3306;

  for (int i = 1; i < argc; i++) {
    if (strcmp(argv[i], "-h") == 0 || strcmp(argv[i], "--help") == 0) {
      usage(argv[0]);
      return 0;
    } else if (strcmp(argv[i], "-v") == 0 ||
               strcmp(argv[i], "--verbose") == 0) {
      verbose = true;
    } else if (strcmp(argv[i], "-c") == 0 && i + 1 < argc) {
      connectString = argv[++i];
    } else if (strcmp(argv[i], "-m") == 0 && i + 1 < argc) {
      mysqlPort = atoi(argv[++i]);
    } else {
      fprintf(stderr, "Unknown option: %s\n", argv[i]);
      usage(argv[0]);
      return 1;
    }
  }

  /* Redirect stdout to stderr; only PASSED/FAILED goes to real stdout. */
  int mtr_fd = dup(fileno(stdout));
  dup2(fileno(stderr), fileno(stdout));

  printf("testJoinAggScanBelowLookup: an index scan below a lookup in a "
         "pushed join aggregation\n");
  printf("  Connect: %s  MySQL port: %d\n", connectString, mysqlPort);

  ndb_init();
  int result = 0;

  {
    Ndb_cluster_connection clusterConn(connectString);
    if (clusterConn.connect(30, 5, 1) != 0) {
      fprintf(stderr, "Cannot connect to cluster mgm %s: %s\n",
              connectString, clusterConn.get_latest_error_msg());
      ndb_end(0);
      return 1;
    }
    if (clusterConn.wait_until_ready(30, 0) < 0) {
      fprintf(stderr, "Cluster not ready within 30s\n");
      ndb_end(0);
      return 1;
    }

    MYSQL *mysqlConn = connectMysql(mysqlPort);
    if (mysqlConn == nullptr) {
      fprintf(stderr, "Cannot connect to MySQL on port %d\n", mysqlPort);
      ndb_end(0);
      return 1;
    }

    /* mysqld is the reference: it must not run these joins the way the
     * test does, as pushed joins. */
    if (runQuery(mysqlConn, "SET SESSION ndb_join_pushdown = OFF") != 0 ||
        setupSchema(mysqlConn) != 0) {
      dropSchema(mysqlConn);
      mysql_close(mysqlConn);
      ndb_end(0);
      return 1;
    }

    {
      Ndb ndb(&clusterConn, "test");
      if (ndb.init() != 0) {
        fprintf(stderr, "Ndb::init failed: %s\n", ndb.getNdbError().message);
        dropSchema(mysqlConn);
        mysql_close(mysqlConn);
        ndb_end(0);
        return 1;
      }
      NdbDictionary::Dictionary *dict = ndb.getDictionary();
      dict->invalidateTable("sbl_top");
      dict->invalidateTable("sbl_root");
      dict->invalidateTable("sbl_dim");
      dict->invalidateTable("sbl_dim2");
      dict->invalidateTable("sbl_fact");
      dict->invalidateTable("sbl_factp");
      dict->invalidateTable("sbl_leaf");
      dict->invalidateIndex("idx_sbl_root_top", "sbl_root");
      dict->invalidateIndex(SBL_FACT_IDX, "sbl_fact");
      dict->invalidateIndex("PRIMARY", "sbl_factp");
      if (runAll(&ndb, mysqlConn, connectString) != 0) result = 1;
    }

    dropSchema(mysqlConn);
    mysql_close(mysqlConn);
  }

  ndb_end(0);

  if (result == 0) {
    ssize_t written = write(mtr_fd, "PASSED\n", 7);
    if (written != 7) result = 1;
  } else {
    ssize_t written = write(mtr_fd, "FAILED\n", 7);
    if (written != 7) result = 1;
  }
  close(mtr_fd);

  return result;
}
