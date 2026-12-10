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
 * testGroupKeyExtract - the year of a DATE column as a GROUP BY key,
 * computed in the data nodes (RONDB-1124).
 *
 * NdbAggregator::GroupByExtract / GroupByLinkedExtract tell the data
 * node, with a kOpGroupKeyExtract word in the aggregation program, that
 * the key of a GROUP BY column is the year of the date in it, as MySQL's
 * EXTRACT(YEAR FROM d) gives it.  The data node replaces the date by its
 * year, an UNSIGNED, when it builds the group key of a row.
 *
 * Every case is run by mysqld as SQL too, and the groups must be the
 * same: each key value, COUNT(*) and a SUM.
 *
 *   One table        year(d); year(d2); both; the date and its year;
 *                    the year and an INT column, in both orders; under
 *                    a scan filter.  NULL dates, and the dates
 *                    1000-01-01 and 9999-12-31.
 *   Pushed joins     the date in the scanned table (a linked key), in
 *                    the table read by key (a key of the aggregation's
 *                    own table), in the middle table of three (a linked
 *                    key from a lookup), and a linked and an own key
 *                    in one program.
 *   Partial groups   the joins again with error insert 4041, which
 *                    makes the data nodes send groups before the scan is
 *                    done, so that the API merges groups of one year.
 *   Refusals         a column that is not a DATE, a unit that is not
 *                    YEAR, and such a program as the body of a CTE.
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
    fprintf(stderr, "SQL failed (%s): %s\n", sql, mysql_error(conn));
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

static const int numIds = 120;

/* The date of a row as an SQL literal, or NULL.  Ids 1 to 4 hold the
 * first and the last date of the type and the two days around a change
 * of year. */
static std::string dateOfD(int id) {
  if (id == 1) return "'1000-01-01'";
  if (id == 2) return "'9999-12-31'";
  if (id == 3) return "'1995-12-31'";
  if (id == 4) return "'1996-01-01'";
  if (id % 11 == 0) return "NULL";
  char buf[32];
  snprintf(buf, sizeof(buf), "'%04d-%02d-%02d'", 1992 + id % 7, 1 + id % 12,
           1 + id % 28);
  return buf;
}

static std::string dateOfD2(int id) {
  if (id % 7 == 0) return "NULL";
  char buf[32];
  snprintf(buf, sizeof(buf), "'%04d-%02d-%02d'", 2000 + id % 3, 1 + id % 5,
           1 + id % 9);
  return buf;
}

static std::string dateOfBd(int id) {
  if (id % 13 == 0) return "NULL";
  char buf[32];
  snprintf(buf, sizeof(buf), "'%04d-%02d-%02d'", 1990 + id % 5, 1 + id % 11,
           1 + id % 27);
  return buf;
}

/* gke_t: a row for each id.
 * gke_bal: a row for each id that 17 does not divide; amount is
 * different in every row, so the COUNT(*) and the SUM(amount) of a group
 * of a join tell which rows are in it.
 * gke_top: a row for each id that 9 does not divide. */
static int setupSchema(MYSQL *conn) {
  if (runQuery(conn, "DROP TABLE IF EXISTS gke_t, gke_bal, gke_top") != 0) {
    return -1;
  }
  if (runQuery(conn,
        "CREATE TABLE gke_t ("
        "  id INT NOT NULL PRIMARY KEY,"
        "  d DATE NULL,"
        "  d2 DATE NULL,"
        "  grp INT NOT NULL,"
        "  dt DATETIME NULL"
        ") ENGINE=NDB") != 0) return -1;
  if (runQuery(conn,
        "CREATE TABLE gke_bal ("
        "  id INT NOT NULL PRIMARY KEY,"
        "  amount BIGINT NOT NULL,"
        "  bd DATE NULL"
        ") ENGINE=NDB") != 0) return -1;
  if (runQuery(conn,
        "CREATE TABLE gke_top ("
        "  id INT NOT NULL PRIMARY KEY,"
        "  tag INT NOT NULL"
        ") ENGINE=NDB") != 0) return -1;

  std::string tSql = "INSERT INTO gke_t VALUES ";
  std::string balSql = "INSERT INTO gke_bal VALUES ";
  std::string topSql = "INSERT INTO gke_top VALUES ";
  bool firstBal = true;
  bool firstTop = true;
  for (int id = 1; id <= numIds; id++) {
    char num[64];
    snprintf(num, sizeof(num), "%s(%d, ", id == 1 ? "" : ", ", id);
    tSql += num;
    tSql += dateOfD(id) + ", " + dateOfD2(id);
    snprintf(num, sizeof(num), ", %d, '2001-02-03 04:05:06')", id % 4);
    tSql += num;
    if (id % 17 != 0) {
      snprintf(num, sizeof(num), "%s(%d, %d, ", firstBal ? "" : ", ", id,
               100000 + 37 * id);
      balSql += num;
      balSql += dateOfBd(id) + ")";
      firstBal = false;
    }
    if (id % 9 != 0) {
      snprintf(num, sizeof(num), "%s(%d, %d)", firstTop ? "" : ", ", id,
               id % 3);
      topSql += num;
      firstTop = false;
    }
  }
  if (runQuery(conn, tSql.c_str()) != 0) return -1;
  if (runQuery(conn, balSql.c_str()) != 0) return -1;
  return runQuery(conn, topSql.c_str());
}

static void dropSchema(MYSQL *conn) {
  runQuery(conn, "DROP TABLE IF EXISTS gke_t, gke_bal, gke_top");
}

/* ------------------------------------------------------------------ */
/* Keys and groups                                                     */
/* ------------------------------------------------------------------ */

/* A GROUP BY key: the column, or the year of the date in it */
struct KeySpec {
  const char *col;
  bool year;
};

static std::string keySql(const char *alias, const KeySpec &key) {
  std::string col = std::string(alias) + "." + key.col;
  if (key.year) {
    return "EXTRACT(YEAR FROM " + col + ")";
  }
  return col;
}

/* The value of a key the aggregation returned, as mysqld prints it.
 * A year key must be an UNSIGNED of four bytes. */
static int keyText(NdbAggregator::Column &col, const KeySpec &key,
                   std::string &text) {
  if (key.year && col.type() != NdbDictionary::Column::Unsigned) {
    fprintf(stderr, "The year of %s has type %d, expected Unsigned (%d)\n",
            key.col, (int)col.type(), (int)NdbDictionary::Column::Unsigned);
    return -1;
  }
  if (col.is_null()) {
    text = "NULL";
    return 0;
  }
  char buf[32];
  switch (col.type()) {
    case NdbDictionary::Column::Unsigned:
      if (col.byte_size() != sizeof(Uint32)) {
        fprintf(stderr, "An Unsigned key of %s has %u bytes\n", key.col,
                col.byte_size());
        return -1;
      }
      snprintf(buf, sizeof(buf), "%u", col.data_uint32());
      break;
    case NdbDictionary::Column::Int:
      snprintf(buf, sizeof(buf), "%d", col.data_int32());
      break;
    case NdbDictionary::Column::Date: {
      if (col.byte_size() != 3) {
        fprintf(stderr, "A Date key of %s has %u bytes\n", key.col,
                col.byte_size());
        return -1;
      }
      const unsigned char *p =
          reinterpret_cast<const unsigned char *>(col.data());
      const Uint32 packed =
          Uint32(p[0]) | (Uint32(p[1]) << 8) | (Uint32(p[2]) << 16);
      snprintf(buf, sizeof(buf), "%04u-%02u-%02u", packed >> 9,
               (packed >> 5) & 15, packed & 31);
      break;
    }
    default:
      fprintf(stderr, "Key %s has the unexpected type %d\n", key.col,
              (int)col.type());
      return -1;
  }
  text = buf;
  return 0;
}

/* The groups of a finished aggregation, one string each: the keys, the
 * COUNT and the SUM, as runRowsQuery writes a row */
static int fetchGroups(NdbAggregator *agg, const KeySpec *keys, int numKeys,
                       std::vector<std::string> &groups) {
  groups.clear();
  for (;;) {
    NdbAggregator::ResultRecord rec = agg->FetchResultRecord();
    if (rec.end()) break;
    std::string text;
    for (int k = 0; k < numKeys; k++) {
      NdbAggregator::Column col = rec.FetchGroupbyColumn();
      std::string value;
      if (col.end()) {
        fprintf(stderr, "Key %d of a group is missing\n", k);
        return -1;
      }
      if (keyText(col, keys[k], value) != 0) return -1;
      text += value + "|";
    }
    NdbAggregator::Column endCol = rec.FetchGroupbyColumn();
    NdbAggregator::Result count = rec.FetchAggregationResult();
    NdbAggregator::Result sum = rec.FetchAggregationResult();
    NdbAggregator::Result endRes = rec.FetchAggregationResult();
    if (!endCol.end() || count.end() || sum.end() || !endRes.end() ||
        count.is_null() || sum.is_null()) {
      fprintf(stderr, "A group does not have %d keys, a COUNT and a SUM\n",
              numKeys);
      return -1;
    }
    char buf[64];
    snprintf(buf, sizeof(buf), "%llu|%lld",
             (unsigned long long)count.data_uint64(),
             (long long)sum.data_int64());
    groups.push_back(text + buf);
  }
  return 0;
}

static void printGroups(const char *what,
                        const std::vector<std::string> &list) {
  fprintf(stderr, "  %s (%u groups):", what, (unsigned)list.size());
  for (size_t i = 0; i < list.size(); i++) {
    fprintf(stderr, " [%s]", list[i].c_str());
  }
  fprintf(stderr, "\n");
}

/* Compares the groups of mysqld with those of the data nodes.  A case
 * with fewer than minGroups groups tests nothing. */
static int compareGroups(const char *label, const std::string &sql,
                         std::vector<std::string> &expected,
                         std::vector<std::string> &actual,
                         unsigned minGroups) {
  std::sort(expected.begin(), expected.end());
  std::sort(actual.begin(), actual.end());
  if (expected != actual) {
    fprintf(stderr, "FAIL %s: %s (keys, COUNT(*) and SUM of each group)\n",
            label, sql.c_str());
    printGroups("mysqld    ", expected);
    printGroups("data nodes", actual);
    return -1;
  }
  if (expected.size() < minGroups) {
    fprintf(stderr, "FAIL %s: %s gives %u groups, so the case tests "
            "nothing\n", label, sql.c_str(), (unsigned)expected.size());
    return -1;
  }
  V("  OK  %-18s %3u groups  %s\n", label, (unsigned)expected.size(),
    sql.c_str());
  return 0;
}

static bool addKey(NdbAggregator &agg, const KeySpec &key) {
  if (key.year) {
    return agg.GroupByExtract(key.col, AGG_GB_EXTRACT_YEAR);
  }
  return agg.GroupBy(key.col);
}

/* ------------------------------------------------------------------ */
/* One table                                                           */
/* ------------------------------------------------------------------ */

struct ScanCase {
  const char *label;
  KeySpec keys[2];
  int numKeys;
  bool filtered;  /* WHERE grp < 2 */
  unsigned minGroups;
};

/* Scans gke_t with GROUP BY the keys, COUNT(*) and SUM(id) */
static int scanGroups(Ndb *ndb, const NdbDictionary::Table *tab,
                      const ScanCase &sc, std::vector<std::string> &groups) {
  groups.clear();
  NdbAggregator agg(tab);
  bool usesYear = false;
  for (int k = 0; k < sc.numKeys; k++) {
    if (!addKey(agg, sc.keys[k])) {
      fprintf(stderr, "GROUP BY %s failed: %s\n",
              keySql("t", sc.keys[k]).c_str(), agg.GetError().err_msg_);
      return -1;
    }
    usesYear = usesYear || sc.keys[k].year;
  }
  if (!agg.LoadColumn("id", 0) || !agg.Count(0, 0) || !agg.Sum(1, 0) ||
      !agg.Finalize()) {
    fprintf(stderr, "Aggregation program build failed: %s\n",
            agg.GetError().err_msg_);
    return -1;
  }
  if (agg.uses_group_key_extract() != usesYear) {
    fprintf(stderr, "uses_group_key_extract() is %d for a program %s a "
            "year key\n", (int)agg.uses_group_key_extract(),
            usesYear ? "with" : "without");
    return -1;
  }

  NdbInterpretedCode code(tab);
  if (sc.filtered) {
    const NdbDictionary::Column *grp = tab->getColumn("grp");
    const Int32 limit = 2;
    NdbScanFilter filter(&code);
    if (grp == nullptr || filter.begin(NdbScanFilter::AND) != 0 ||
        filter.cmp(NdbScanFilter::COND_LT, grp->getAttrId(), &limit,
                   sizeof(limit)) != 0 ||
        filter.end() != 0) {
      fprintf(stderr, "Filter build failed: %d %s\n",
              filter.getNdbError().code, filter.getNdbError().message);
      return -1;
    }
  }

  NdbTransaction *trans = ndb->startTransaction();
  if (trans == nullptr) {
    fprintf(stderr, "startTransaction failed: %s\n",
            ndb->getNdbError().message);
    return -1;
  }
  int result = -1;
  do {
    NdbScanOperation *scan = trans->getNdbScanOperation(tab);
    if (scan == nullptr) {
      fprintf(stderr, "getNdbScanOperation failed: %s\n",
              trans->getNdbError().message);
      break;
    }
    if (scan->readTuples(NdbOperation::LM_CommittedRead) != 0) {
      fprintf(stderr, "readTuples failed: %s\n",
              scan->getNdbError().message);
      break;
    }
    if (sc.filtered && scan->setInterpretedCode(&code) != 0) {
      fprintf(stderr, "setInterpretedCode failed: %d %s\n",
              scan->getNdbError().code, scan->getNdbError().message);
      break;
    }
    if (scan->setAggregationCode(&agg) != 0) {
      fprintf(stderr, "setAggregationCode failed: %d %s\n",
              scan->getNdbError().code, scan->getNdbError().message);
      break;
    }
    if (scan->DoAggregation() != 0) {
      fprintf(stderr, "DoAggregation failed: %d %s / %d %s\n",
              scan->getNdbError().code, scan->getNdbError().message,
              trans->getNdbError().code, trans->getNdbError().message);
      break;
    }
    if (fetchGroups(&agg, sc.keys, sc.numKeys, groups) != 0) break;
    result = 0;
  } while (false);
  ndb->closeTransaction(trans);
  return result;
}

static int checkScanCase(Ndb *ndb, MYSQL *conn,
                         const NdbDictionary::Table *tab,
                         const ScanCase &sc) {
  std::string keyList;
  for (int k = 0; k < sc.numKeys; k++) {
    if (k != 0) keyList += ", ";
    keyList += keySql("t", sc.keys[k]);
  }
  std::string sql = "SELECT " + keyList + ", COUNT(*), SUM(t.id) FROM gke_t "
                    "AS t";
  if (sc.filtered) {
    sql += " WHERE t.grp < 2";
  }
  sql += " GROUP BY " + keyList;

  std::vector<std::string> expected;
  std::vector<std::string> actual;
  if (runRowsQuery(conn, sql, expected) != 0) return -1;
  if (scanGroups(ndb, tab, sc, actual) != 0) {
    fprintf(stderr, "FAIL %s: aggregation scan failed (%s)\n", sc.label,
            sql.c_str());
    return -1;
  }
  return compareGroups(sc.label, sql, expected, actual, sc.minGroups);
}

static int runGroupBy(Ndb *ndb, MYSQL *conn,
                      const NdbDictionary::Table *tab) {
  V("\n=== Test: GROUP BY the year of a DATE, one table ===\n");
  const ScanCase cases[] = {
      {"year-d", {{"d", true}, {nullptr, false}}, 1, false, 10},
      {"year-d2", {{"d2", true}, {nullptr, false}}, 1, false, 4},
      {"year-d-year-d2", {{"d", true}, {"d2", true}}, 2, false, 20},
      {"d-year-d", {{"d", false}, {"d", true}}, 2, false, 60},
      {"year-d-d", {{"d", true}, {"d", false}}, 2, false, 60},
      {"year-d-grp", {{"d", true}, {"grp", false}}, 2, false, 20},
      {"grp-year-d", {{"grp", false}, {"d", true}}, 2, false, 20},
      {"year-d-filtered", {{"d", true}, {nullptr, false}}, 1, true, 8},
      /* No year key: the program of the other cases without the word */
      {"d-plain", {{"d", false}, {nullptr, false}}, 1, false, 60},
  };
  const int numCases = sizeof(cases) / sizeof(cases[0]);
  int failed = 0;
  for (int c = 0; c < numCases; c++) {
    if (checkScanCase(ndb, conn, tab, cases[c]) != 0) failed++;
  }
  if (failed != 0) {
    fprintf(stderr, "%d of %d GROUP BY cases failed\n", failed, numCases);
  }
  return failed == 0 ? 0 : -1;
}

/* ------------------------------------------------------------------ */
/* Pushed joins                                                        */
/* ------------------------------------------------------------------ */

enum JoinShape {
  /* gke_t is scanned, gke_bal read by key.  The aggregation runs at
   * gke_bal, where d is a linked value: GroupByLinkedExtract. */
  KeyFromRoot,
  /* gke_bal is scanned, gke_t read by key.  The aggregation runs at
   * gke_t: GroupByExtract of its own column; amount is the linked
   * value. */
  KeyFromLeaf,
  /* gke_top is scanned, gke_t read by key and gke_bal by the key of
   * gke_t.  The aggregation runs at gke_bal, and d is a linked value of
   * the lookup in the middle. */
  KeyFromMiddle,
  /* As KeyFromRoot, with the year of gke_bal.bd as a second key: a
   * linked and an own year key in one program. */
  LinkedAndOwn
};

static const char *joinShapeName(JoinShape shape) {
  switch (shape) {
    case KeyFromRoot: return "key from the scanned table";
    case KeyFromLeaf: return "key from the table read by key";
    case KeyFromMiddle: return "key from the middle table";
    case LinkedAndOwn: return "a linked and an own key";
  }
  return "?";
}

static int scanJoinGroups(Ndb *ndb, const NdbDictionary::Table *tTab,
                          const NdbDictionary::Table *balTab,
                          const NdbDictionary::Table *topTab,
                          JoinShape shape,
                          std::vector<std::string> &groups) {
  groups.clear();
  const NdbDictionary::Column *dCol = tTab->getColumn("d");
  const NdbDictionary::Column *amountCol = balTab->getColumn("amount");
  if (dCol == nullptr || amountCol == nullptr) {
    fprintf(stderr, "No column d or amount\n");
    return -1;
  }
  const KeySpec yearD = {"d", true};
  const KeySpec yearBd = {"bd", true};
  KeySpec keys[2] = {yearD, yearBd};
  const int numKeys = (shape == LinkedAndOwn) ? 2 : 1;
  const NdbDictionary::Table *leafTab =
      (shape == KeyFromLeaf) ? tTab : balTab;

  NdbAggregator agg(leafTab);
  bool ok = false;
  if (shape == KeyFromLeaf) {
    ok = agg.GroupByExtract("d", AGG_GB_EXTRACT_YEAR) &&
         agg.LoadLinkedColumn(0, 0, amountCol) && agg.Count(0, 0) &&
         agg.Sum(1, 0);
  } else {
    ok = agg.GroupByLinkedExtract(0, dCol, AGG_GB_EXTRACT_YEAR);
    if (ok && shape == LinkedAndOwn) {
      ok = agg.GroupByExtract("bd", AGG_GB_EXTRACT_YEAR);
    }
    ok = ok && agg.LoadColumn("amount", 0) && agg.Count(0, 0) &&
         agg.Sum(1, 0);
  }
  if (!ok || !agg.Finalize()) {
    fprintf(stderr, "Join aggregation program build failed: %s\n",
            agg.GetError().err_msg_);
    return -1;
  }

  NdbQueryBuilder *qb = NdbQueryBuilder::create();
  if (qb == nullptr) {
    fprintf(stderr, "NdbQueryBuilder::create failed\n");
    return -1;
  }
  const NdbQueryDef *queryDef = nullptr;
  do {
    const NdbDictionary::Table *rootTab = tTab;
    if (shape == KeyFromLeaf) rootTab = balTab;
    if (shape == KeyFromMiddle) rootTab = topTab;
    const NdbQueryTableScanOperationDef *rootOp = qb->scanTable(rootTab);
    if (rootOp == nullptr) {
      fprintf(stderr, "scanTable failed: %s\n", qb->getNdbError().message);
      break;
    }
    /* The operation whose row has the linked value and the key of the
     * leaf: the root, or the lookup of gke_t in the middle. */
    const NdbQueryOperationDef *parentOp = rootOp;
    if (shape == KeyFromMiddle) {
      const NdbQueryOperand *midKey[] = {qb->linkedValue(rootOp, "id"),
                                         nullptr};
      if (midKey[0] == nullptr) {
        fprintf(stderr, "linkedValue failed: %s\n",
                qb->getNdbError().message);
        break;
      }
      NdbQueryOptions midOpts;
      midOpts.setMatchType(NdbQueryOptions::MatchNonNull);
      parentOp = qb->readTuple(tTab, midKey, &midOpts);
      if (parentOp == nullptr) {
        fprintf(stderr, "readTuple of the middle table failed: %s\n",
                qb->getNdbError().message);
        break;
      }
    }
    const NdbQueryOperand *joinKey[] = {qb->linkedValue(parentOp, "id"),
                                        nullptr};
    const NdbLinkedOperand *linked =
        qb->linkedValue(parentOp, shape == KeyFromLeaf ? "amount" : "d");
    if (joinKey[0] == nullptr || linked == nullptr) {
      fprintf(stderr, "linkedValue failed: %s\n", qb->getNdbError().message);
      break;
    }
    NdbQueryOptions opts;
    opts.setMatchType(NdbQueryOptions::MatchNonNull);
    const int aggRc = opts.setAggregation(agg);
    if (aggRc != 0) {
      fprintf(stderr, "setAggregation failed: %d\n", aggRc);
      break;
    }
    if (opts.addLinkedProjection(linked) != 0) {
      fprintf(stderr, "addLinkedProjection failed\n");
      break;
    }
    if (qb->readTuple(leafTab, joinKey, &opts) == nullptr) {
      fprintf(stderr, "readTuple failed: %s\n", qb->getNdbError().message);
      break;
    }
    queryDef = qb->prepare(ndb);
    if (queryDef == nullptr) {
      fprintf(stderr, "prepare failed: %s\n", qb->getNdbError().message);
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
      fprintf(stderr, "execute failed: %d %s\n", trans->getNdbError().code,
              trans->getNdbError().message);
      break;
    }
    NdbQuery::NextResultOutcome outcome;
    while ((outcome = query->nextResult(true)) ==
           NdbQuery::NextResult_gotRow) {
    }
    if (outcome == NdbQuery::NextResult_error) {
      fprintf(stderr, "nextResult failed: %d %s\n",
              query->getNdbError().code, query->getNdbError().message);
      break;
    }
    NdbAggregator *resultAgg = query->getAggregator();
    if (resultAgg == nullptr) {
      fprintf(stderr, "The query has no aggregator\n");
      break;
    }
    if (!resultAgg->uses_group_key_extract()) {
      fprintf(stderr, "The aggregator of the result does not know the year "
              "key\n");
      break;
    }
    if (fetchGroups(resultAgg, keys, numKeys, groups) != 0) break;
    result = 0;
  } while (false);
  if (query != nullptr) {
    query->close();
  }
  ndb->closeTransaction(trans);
  queryDef->destroy();
  return result;
}

static int checkJoinGroups(Ndb *ndb, MYSQL *conn,
                           const NdbDictionary::Table *tTab,
                           const NdbDictionary::Table *balTab,
                           const NdbDictionary::Table *topTab,
                           const char *label, JoinShape shape) {
  std::string keyList = "EXTRACT(YEAR FROM t.d)";
  if (shape == LinkedAndOwn) {
    keyList += ", EXTRACT(YEAR FROM b.bd)";
  }
  std::string sql = "SELECT " + keyList + ", COUNT(*), SUM(b.amount) FROM ";
  if (shape == KeyFromMiddle) {
    sql += "gke_top AS p JOIN gke_t AS t ON t.id = p.id";
  } else {
    sql += "gke_t AS t";
  }
  sql += " JOIN gke_bal AS b ON b.id = t.id GROUP BY " + keyList;

  std::vector<std::string> expected;
  std::vector<std::string> actual;
  if (runRowsQuery(conn, sql, expected) != 0) return -1;
  if (scanJoinGroups(ndb, tTab, balTab, topTab, shape, actual) != 0) {
    fprintf(stderr, "FAIL %s: pushed join failed (%s; %s)\n", label,
            sql.c_str(), joinShapeName(shape));
    return -1;
  }
  return compareGroups(label, sql, expected, actual,
                       shape == LinkedAndOwn ? 20 : 10);
}

static int runJoinGroupBy(Ndb *ndb, MYSQL *conn,
                          const NdbDictionary::Table *tTab,
                          const NdbDictionary::Table *balTab,
                          const NdbDictionary::Table *topTab) {
  const JoinShape shapes[] = {KeyFromRoot, KeyFromLeaf, KeyFromMiddle,
                              LinkedAndOwn};
  const char *const labels[] = {"join-root", "join-leaf", "join-middle",
                                "join-linked-own"};
  const int numShapes = sizeof(shapes) / sizeof(shapes[0]);
  int failed = 0;
  for (int s = 0; s < numShapes; s++) {
    if (checkJoinGroups(ndb, conn, tTab, balTab, topTab, labels[s],
                        shapes[s]) != 0) {
      failed++;
    }
  }
  if (failed != 0) {
    fprintf(stderr, "%d of %d join GROUP BY cases failed\n", failed,
            numShapes);
  }
  return failed == 0 ? 0 : -1;
}

/* The join cases as they are, and again while the data nodes send groups
 * to the API before the scan is done (error insert 4041) */
static int runJoinTests(Ndb *ndb, MYSQL *conn, const char *connectString,
                        const NdbDictionary::Table *tTab,
                        const NdbDictionary::Table *balTab,
                        const NdbDictionary::Table *topTab) {
  V("\n=== Test: GROUP BY the year of a DATE in a pushed join ===\n");
  int result = 0;
  if (runJoinGroupBy(ndb, conn, tTab, balTab, topTab) != 0) result = -1;

  V("\n=== Test: the same, with groups sent early (error insert 4041) "
    "===\n");
  NdbRestarter restarter(connectString);
  if (restarter.insertErrorInAllNodes(4041) != 0) {
    fprintf(stderr, "FAIL: could not set error insert 4041\n");
    return -1;
  }
  if (runJoinGroupBy(ndb, conn, tTab, balTab, topTab) != 0) result = -1;
  if (restarter.insertErrorInAllNodes(0) != 0) {
    fprintf(stderr, "FAIL: could not clear error insert 4041\n");
    result = -1;
  }
  return result;
}

/* ------------------------------------------------------------------ */
/* Refusals                                                            */
/* ------------------------------------------------------------------ */

static int expectRefusal(const char *label, bool accepted,
                         NdbAggregator &agg, Uint32 expectedError) {
  if (accepted) {
    fprintf(stderr, "FAIL %s: accepted\n", label);
    return -1;
  }
  if (agg.GetError().errno_ != expectedError) {
    fprintf(stderr, "FAIL %s: refused with error %u (%s), expected %u\n",
            label, (unsigned)agg.GetError().errno_, agg.GetError().err_msg_,
            (unsigned)expectedError);
    return -1;
  }
  V("  OK  %-18s refused: %s\n", label, agg.GetError().err_msg_);
  return 0;
}

static int runRefusals(const NdbDictionary::Table *tTab) {
  V("\n=== Test: refusals ===\n");
  int result = 0;
  NdbAggregator agg(tTab);
  if (expectRefusal("year-of-int",
                    agg.GroupByExtract("grp", AGG_GB_EXTRACT_YEAR), agg,
                    kErrExtractColumn) != 0) {
    result = -1;
  }
  if (expectRefusal("year-of-datetime",
                    agg.GroupByExtract("dt", AGG_GB_EXTRACT_YEAR), agg,
                    kErrExtractColumn) != 0) {
    result = -1;
  }
  if (expectRefusal("unit-none",
                    agg.GroupByExtract("d", AGG_GB_EXTRACT_NONE), agg,
                    kErrExtractUnit) != 0) {
    result = -1;
  }
  if (expectRefusal("unit-unknown",
                    agg.GroupByExtract("d", AGG_GB_EXTRACT_YEAR + 1), agg,
                    kErrExtractUnit) != 0) {
    result = -1;
  }
  if (expectRefusal("linked-year-of-int",
                    agg.GroupByLinkedExtract(0, tTab->getColumn("grp"),
                                             AGG_GB_EXTRACT_YEAR),
                    agg, kErrExtractColumn) != 0) {
    result = -1;
  }
  if (agg.uses_group_key_extract()) {
    fprintf(stderr, "FAIL: a refused year key marked the program\n");
    result = -1;
  }
  return result;
}

/* A CTE types its columns from the columns its body groups by, so
 * NdbQueryBuilder::defineCte refuses a body that groups by the year of a
 * date. */
static int runCteRefusal(const NdbDictionary::Table *tTab) {
  V("\n=== Test: defineCte refuses GROUP BY the year of a DATE ===\n");
  NdbAggregator agg(tTab);
  if (!agg.GroupByExtract("d", AGG_GB_EXTRACT_YEAR) ||
      !agg.LoadColumn("id", 0) || !agg.Count(0, 0) || !agg.Finalize()) {
    fprintf(stderr, "FAIL cte: aggregation program build failed: %s\n",
            agg.GetError().err_msg_);
    return -1;
  }
  NdbQueryBuilder *qb = NdbQueryBuilder::create();
  if (qb == nullptr) {
    fprintf(stderr, "FAIL cte: NdbQueryBuilder::create failed\n");
    return -1;
  }
  const int rc = qb->defineCte(0, tTab, agg);
  qb->destroy();
  if (rc != 4003) {
    fprintf(stderr, "FAIL cte: defineCte returned %d, expected 4003\n", rc);
    return -1;
  }
  V("  OK  defineCte refused with 4003\n");
  return 0;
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

  printf("testGroupKeyExtract: the year of a DATE as a GROUP BY key\n");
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

    if (setupSchema(mysqlConn) != 0) {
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
      dict->invalidateTable("gke_t");
      dict->invalidateTable("gke_bal");
      dict->invalidateTable("gke_top");
      const NdbDictionary::Table *tTab = dict->getTable("gke_t");
      const NdbDictionary::Table *balTab = dict->getTable("gke_bal");
      const NdbDictionary::Table *topTab = dict->getTable("gke_top");
      if (tTab == nullptr || balTab == nullptr || topTab == nullptr) {
        fprintf(stderr, "Cannot find gke_t, gke_bal or gke_top: %s\n",
                dict->getNdbError().message);
        result = 1;
      } else {
        if (runGroupBy(&ndb, mysqlConn, tTab) != 0) result = 1;
        if (runJoinTests(&ndb, mysqlConn, connectString, tTab, balTab,
                         topTab) != 0) {
          result = 1;
        }
        if (runRefusals(tTab) != 0) result = 1;
        if (runCteRefusal(tTab) != 0) result = 1;
      }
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
