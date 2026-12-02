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
 * testSubstrPushdown — SUBSTRING(col, pos, len) evaluated in the data
 * nodes (RONDB-1167).
 *
 * Scan filters: NdbScanFilter::cmp_substr() emits READ_ATTR_SUBSTR_TO_MEM,
 * which writes the substring of the column to the interpreter memory, and
 * a BRANCH_MEM_OP_ARG_INLINE_TYPE, which compares it with the constant.
 * Each case scans substr_t with one filter and compares the ids of the
 * rows it returns with those of the same WHERE clause in mysqld, which
 * is the reference for what SUBSTRING and the comparison mean:
 *   - positions count characters (utf8mb4 columns with 2-byte characters);
 *   - a CHAR value loses its trailing pad before it is cut;
 *   - a position past the value gives the empty string;
 *   - the substring compares in the collation of the column: without
 *     regard to case (latin1_swedish_ci), to accents
 *     (utf8mb4_0900_ai_ci), and to trailing spaces under a PAD SPACE
 *     collation but not under a NO PAD one;
 *   - a NULL column is neither equal nor unequal to anything;
 *   - a substring or a constant of more than 255 bytes is compared as a
 *     LONGVARCHAR.
 *
 * GROUP BY keys: NdbAggregator::GroupBySubstr() adds kOpGroupKeySubstr
 * words to the aggregation program, and the data nodes group by the
 * substring of the column.  Each case runs an aggregation scan with
 * COUNT(*) and SUM(id) and compares the groups with those of the same
 * GROUP BY in mysqld; ids are unique, so equal counts and sums mean the
 * same rows in each group.  For a single key it also checks the key the
 * scan returns: its type (a VARCHAR, or a LONGVARCHAR when it can exceed
 * 255 bytes), that it is the substring of a row, byte for byte, and that
 * the rows whose substring equals it in mysqld are the rows of its group
 * (so groups follow the collation: case, accents and, for PAD SPACE,
 * trailing spaces; a NULL column is a group of its own).
 *
 * The same in a pushed join of substr_t with substr_bal (one row for most
 * rows of substr_t, by the same id): with substr_t as the root, where the
 * column reaches the aggregation at substr_bal as a linked value
 * (GroupByLinkedSubstr), and with substr_t as the table read by its key,
 * where the aggregation reads the column itself (GroupBySubstr).  Each
 * program also counts the column the key is taken of, which it loads
 * again after the key was cut out of it.  Every case runs a second time
 * with error insert 4041, which makes the data nodes send groups to the
 * API before the scan is done, so that the API merges partial groups by
 * their SUBSTRING keys (the error insert does nothing in a build without
 * ERROR_INSERT).
 *
 * Schema (created by this test through mysqld):
 *   substr_t (
 *     id    INT NOT NULL PRIMARY KEY,
 *     phone CHAR(15) CHARACTER SET latin1 NOT NULL,
 *     vname VARCHAR(20) CHARACTER SET latin1 NULL,
 *     uname VARCHAR(20) CHARACTER SET utf8mb4
 *           COLLATE utf8mb4_0900_ai_ci NULL,
 *     uchr  CHAR(6) CHARACTER SET utf8mb4
 *           COLLATE utf8mb4_0900_ai_ci NOT NULL,
 *     lname VARCHAR(300) CHARACTER SET latin1 NOT NULL,
 *     acct  INT NOT NULL
 *   ) ENGINE=NDB
 *   substr_bal (
 *     id     INT NOT NULL PRIMARY KEY,
 *     amount INT NOT NULL
 *   ) ENGINE=NDB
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

/* UTF-8 bytes of the characters the utf8mb4 columns use */
#define U_AA "\xC3\xA5"   /* a with ring above */
#define U_AE "\xC3\xA4"   /* a with diaeresis */
#define U_OE "\xC3\xB6"   /* o with diaeresis */
#define U_CAA "\xC3\x85"  /* A with ring above */
#define U_CAE "\xC3\x84"  /* A with diaeresis */
#define U_COE "\xC3\x96"  /* O with diaeresis */
#define U_GRIN "\xF0\x9F\x98\x80"  /* grinning face, 4 bytes */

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

/* The ids a query returns, in the order it returns them */
static int runIdQuery(MYSQL *conn, const std::string &sql,
                      std::vector<int> &ids) {
  ids.clear();
  if (mysql_query(conn, sql.c_str()) != 0) {
    fprintf(stderr, "SQL failed (%s): %s\n", sql.c_str(), mysql_error(conn));
    return -1;
  }
  MYSQL_RES *res = mysql_store_result(conn);
  if (res == nullptr) {
    fprintf(stderr, "No result (%s): %s\n", sql.c_str(), mysql_error(conn));
    return -1;
  }
  MYSQL_ROW row;
  while ((row = mysql_fetch_row(res)) != nullptr) {
    ids.push_back(atoi(row[0]));
  }
  mysql_free_result(res);
  return 0;
}

static std::string hexOf(const std::string &bytes) {
  static const char digits[] = "0123456789ABCDEF";
  std::string hex;
  for (size_t i = 0; i < bytes.size(); i++) {
    const unsigned char c = static_cast<unsigned char>(bytes[i]);
    hex.push_back(digits[c >> 4]);
    hex.push_back(digits[c & 15]);
  }
  return hex;
}

/* A string of the character set as an SQL literal.  It is written in
 * hex, so that the bytes mysqld compares are the bytes the scan filter
 * gets, whatever the character set of the connection is. */
static std::string sqlString(const char *charset, const std::string &bytes) {
  if (bytes.empty()) {
    return "''";
  }
  return std::string("_") + charset + " X'" + hexOf(bytes) + "'";
}

static std::string sqlStringOrNull(const char *charset, const char *bytes) {
  if (bytes == nullptr) {
    return "NULL";
  }
  return sqlString(charset, bytes);
}

struct Row {
  int id;
  const char *phone;
  const char *vname;      /* nullptr is NULL */
  const char *uname;      /* nullptr is NULL */
  const char *uchr;
  const char *lnameExpr;  /* an SQL expression */
  int acct;
};

static const Row rows[] = {
    {1, "13-555-1234", "Alice", U_AA U_AE U_OE, U_AA U_AE,
     "REPEAT('x',260)", 100},
    {2, "31-555-0000", "Bob", U_CAA "sa", "xyz",
     "CONCAT(REPEAT('x',258),'ab')", 200},
    {3, "13-000-9999", nullptr, "asa", "a b",
     "CONCAT(REPEAT('x',259),'c')", 300},
    {4, "23-111-2222", "", nullptr, "ab", "REPEAT('y',300)", 400},
    {5, "29-333-4444", "alice", "a b", "", "'short'", 500},
    {6, "30-444-5555", "ALICE", "a", "a", "''", 600},
    {7, "18-666-7777", "Al", "ab", U_AA U_AE U_OE,
     "CONCAT(REPEAT('x',260),'tail')", 700},
    {8, "17-888-9999", "Bo b", "", "abcdef", "REPEAT('x',261)", 800},
    {9, "1", "Carol", U_OE U_AE U_AA, U_OE U_AE, "'x'", 900},
    {10, "", "Dave", "zz", "zz", "'xx'", 1000},
    {11, "13", "Eve", "Zz", "ZZ", "REPEAT('x',255)", 1100},
    {12, "ab cd", "ab cd", "ab cd", "ab c", "REPEAT('x',256)", 1200},
    {13, "AB-777", "AB", "AB", "AB", "REPEAT('X',260)", 1300},
    {14, "ab", "ab", "ab", "ab", "'ab'", 1400},
    /* A CHAR(6) that fills its 24 bytes: its substring from 1 is longer
     * than the column by the length prefix */
    {15, "15-000-0000", "Zed", "zed",
     U_GRIN U_GRIN U_GRIN U_GRIN U_GRIN U_GRIN, "'e'", 1500},
};
static const int numRows = sizeof(rows) / sizeof(rows[0]);

/* Rows 20 to 59 are generated, so that every fragment has several */
static const int firstGeneratedId = 20;
static const int lastGeneratedId = 59;

static int insertRow(MYSQL *conn, int id, const char *phone,
                     const char *vname, const char *uname, const char *uchr,
                     const char *lnameExpr, int acct) {
  char num[32];
  std::string sql = "INSERT INTO substr_t VALUES (";
  snprintf(num, sizeof(num), "%d", id);
  sql += num;
  sql += ", " + sqlString("latin1", phone);
  sql += ", " + sqlStringOrNull("latin1", vname);
  sql += ", " + sqlStringOrNull("utf8mb4", uname);
  sql += ", " + sqlString("utf8mb4", uchr);
  sql += ", ";
  sql += lnameExpr;
  snprintf(num, sizeof(num), ", %d)", acct);
  sql += num;
  return runQuery(conn, sql.c_str());
}

static int setupSchema(MYSQL *conn) {
  if (runQuery(conn, "DROP TABLE IF EXISTS substr_t") != 0) return -1;
  if (runQuery(conn,
        "CREATE TABLE substr_t ("
        "  id INT NOT NULL PRIMARY KEY,"
        "  phone CHAR(15) CHARACTER SET latin1 NOT NULL,"
        "  vname VARCHAR(20) CHARACTER SET latin1 NULL,"
        "  uname VARCHAR(20) CHARACTER SET utf8mb4"
        "        COLLATE utf8mb4_0900_ai_ci NULL,"
        "  uchr CHAR(6) CHARACTER SET utf8mb4"
        "        COLLATE utf8mb4_0900_ai_ci NOT NULL,"
        "  lname VARCHAR(300) CHARACTER SET latin1 NOT NULL,"
        "  acct INT NOT NULL"
        ") ENGINE=NDB") != 0) return -1;
  for (int i = 0; i < numRows; i++) {
    const Row &r = rows[i];
    if (insertRow(conn, r.id, r.phone, r.vname, r.uname, r.uchr,
                  r.lnameExpr, r.acct) != 0) return -1;
  }
  for (int n = firstGeneratedId; n <= lastGeneratedId; n++) {
    char phone[32];
    char vname[32];
    char uname[32];
    char uchr[32];
    char lname[32];
    snprintf(phone, sizeof(phone), "%02d-%03d-%04d", 10 + n % 25, n, n * 7);
    snprintf(vname, sizeof(vname), "name%d", n);
    snprintf(uname, sizeof(uname), "u%d", n);
    snprintf(uchr, sizeof(uchr), "c%d", n);
    snprintf(lname, sizeof(lname), "'l%d'", n);
    if (insertRow(conn, n, phone, vname, uname, uchr, lname, n) != 0) {
      return -1;
    }
  }
  return 0;
}

/* substr_bal: a row for the rows of substr_t except id 10 and the
 * generated ids that 9 divides, and two rows, 100 and 101, without a row
 * in substr_t.  amount is different in every row, so the COUNT(*) and the
 * SUM(amount) of a group of a join tell which rows are in it. */
static int setupJoinSchema(MYSQL *conn) {
  if (runQuery(conn, "DROP TABLE IF EXISTS substr_bal") != 0) return -1;
  if (runQuery(conn,
        "CREATE TABLE substr_bal ("
        "  id INT NOT NULL PRIMARY KEY,"
        "  amount INT NOT NULL"
        ") ENGINE=NDB") != 0) return -1;
  std::string sql = "INSERT INTO substr_bal VALUES ";
  bool first = true;
  for (int id = 1; id <= 101; id++) {
    bool present = false;
    if (id <= rows[numRows - 1].id) {
      present = (id != 10);
    } else if (id >= firstGeneratedId && id <= lastGeneratedId) {
      present = (id % 9 != 0);
    } else {
      present = (id >= 100);
    }
    if (!present) continue;
    char row[64];
    snprintf(row, sizeof(row), "%s(%d, %d)", first ? "" : ", ", id,
             1000 + 3 * id);
    sql += row;
    first = false;
  }
  return runQuery(conn, sql.c_str());
}

static void dropSchema(MYSQL *conn) {
  runQuery(conn, "DROP TABLE IF EXISTS substr_bal");
  runQuery(conn, "DROP TABLE IF EXISTS substr_t");
}

/* Puts the conditions of one test into the filter */
typedef int (*BuildFilter)(NdbScanFilter &filter,
                           const NdbDictionary::Table *tab, void *arg);

/* Scan substr_t with the filter and return the ids, sorted */
static int scanIds(Ndb *ndb, const NdbDictionary::Table *tab,
                   BuildFilter build, void *arg, std::vector<int> &ids) {
  ids.clear();
  NdbInterpretedCode code(tab);
  {
    NdbScanFilter filter(&code);
    filter.setSqlCmpSemantics();
    if (build(filter, tab, arg) != 0) {
      fprintf(stderr, "Filter build failed: %d %s\n",
              filter.getNdbError().code, filter.getNdbError().message);
      return -1;
    }
  }
  if (!code.uses_substr()) {
    fprintf(stderr, "The filter program is not marked as using SUBSTRING\n");
    return -1;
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
    if (scan->setInterpretedCode(&code) != 0) {
      fprintf(stderr, "setInterpretedCode failed: %d %s\n",
              scan->getNdbError().code, scan->getNdbError().message);
      break;
    }
    NdbRecAttr *idAttr = scan->getValue("id");
    if (idAttr == nullptr) {
      fprintf(stderr, "getValue failed: %s\n", scan->getNdbError().message);
      break;
    }
    if (trans->execute(NdbTransaction::NoCommit) != 0) {
      fprintf(stderr, "execute failed: %d %s\n", trans->getNdbError().code,
              trans->getNdbError().message);
      break;
    }
    int rc;
    while ((rc = scan->nextResult(true)) == 0) {
      ids.push_back(idAttr->int32_value());
    }
    if (rc != 1) {
      fprintf(stderr, "nextResult failed: %d %s\n",
              scan->getNdbError().code, scan->getNdbError().message);
      break;
    }
    result = 0;
  } while (false);
  ndb->closeTransaction(trans);
  std::sort(ids.begin(), ids.end());
  return result;
}

static void printIds(const char *what, const std::vector<int> &ids) {
  fprintf(stderr, "  %s (%u):", what, (unsigned)ids.size());
  for (size_t i = 0; i < ids.size(); i++) {
    fprintf(stderr, " %d", ids[i]);
  }
  fprintf(stderr, "\n");
}

/* Run the WHERE clause in mysqld and the filter in the data nodes, and
 * compare the ids.  expectSome: the case is only a test when some rows,
 * but not all of them, match. */
static int checkFilter(Ndb *ndb, MYSQL *conn,
                       const NdbDictionary::Table *tab, const char *label,
                       const std::string &where, BuildFilter build,
                       void *arg, bool expectSome) {
  std::vector<int> expected;
  std::vector<int> actual;
  const std::string sql =
      "SELECT id FROM substr_t WHERE " + where + " ORDER BY id";
  if (runIdQuery(conn, sql, expected) != 0) return -1;
  if (scanIds(ndb, tab, build, arg, actual) != 0) {
    fprintf(stderr, "FAIL %s: scan failed (WHERE %s)\n", label,
            where.c_str());
    return -1;
  }
  if (expected != actual) {
    fprintf(stderr, "FAIL %s: WHERE %s\n", label, where.c_str());
    printIds("mysqld", expected);
    printIds("filter", actual);
    return -1;
  }
  const int allRows = numRows + (lastGeneratedId - firstGeneratedId + 1);
  if (expectSome && (expected.empty() || (int)expected.size() == allRows)) {
    fprintf(stderr, "FAIL %s: WHERE %s matches %u of %d rows, so the case "
            "tests nothing\n", label, where.c_str(),
            (unsigned)expected.size(), allRows);
    return -1;
  }
  V("  OK  %-12s %3u rows  WHERE %s\n", label, (unsigned)expected.size(),
    where.c_str());
  return 0;
}

/* One comparison of a substring with a constant */
struct Case {
  const char *label;
  const char *col;
  const char *charset;
  Uint32 pos;
  Uint32 len;  /* 0: no length, up to the end of the value */
  NdbScanFilter::BinaryCondition cond;
  const char *sqlOp;
  std::string lit;
  bool expectSome;
};

static std::string substrSql(const char *col, Uint32 pos, Uint32 len) {
  char buf[128];
  if (len == 0) {
    snprintf(buf, sizeof(buf), "SUBSTRING(%s, %u)", col, pos);
  } else {
    snprintf(buf, sizeof(buf), "SUBSTRING(%s, %u, %u)", col, pos, len);
  }
  return buf;
}

static std::string caseSql(const Case &c) {
  return substrSql(c.col, c.pos, c.len) + " " + c.sqlOp + " " +
         sqlString(c.charset, c.lit);
}

static int addSubstrCmp(NdbScanFilter &filter,
                        const NdbDictionary::Table *tab, const Case &c) {
  const NdbDictionary::Column *col = tab->getColumn(c.col);
  if (col == nullptr) {
    fprintf(stderr, "No column %s\n", c.col);
    return -1;
  }
  return filter.cmp_substr(c.cond, col->getAttrId(), c.pos, c.len,
                           c.lit.data(), (Uint32)c.lit.size());
}

static int buildOneCase(NdbScanFilter &filter,
                        const NdbDictionary::Table *tab, void *arg) {
  const Case *c = static_cast<const Case *>(arg);
  if (filter.begin(NdbScanFilter::AND) != 0) return -1;
  if (addSubstrCmp(filter, tab, *c) != 0) return -1;
  return filter.end();
}

static void addCase(std::vector<Case> &cases, const char *label,
                    const char *col, const char *charset, Uint32 pos,
                    Uint32 len, NdbScanFilter::BinaryCondition cond,
                    const char *sqlOp, const std::string &lit,
                    bool expectSome) {
  Case c;
  c.label = label;
  c.col = col;
  c.charset = charset;
  c.pos = pos;
  c.len = len;
  c.cond = cond;
  c.sqlOp = sqlOp;
  c.lit = lit;
  c.expectSome = expectSome;
  cases.push_back(c);
}

static int runSingleComparisons(Ndb *ndb, MYSQL *conn,
                                const NdbDictionary::Table *tab) {
  V("\n=== Test: one SUBSTRING comparison per scan ===\n");
  const char *const L = "latin1";
  const char *const U = "utf8mb4";
  const NdbScanFilter::BinaryCondition EQ = NdbScanFilter::COND_EQ;
  const NdbScanFilter::BinaryCondition NE = NdbScanFilter::COND_NE;
  const NdbScanFilter::BinaryCondition LT = NdbScanFilter::COND_LT;
  const NdbScanFilter::BinaryCondition LE = NdbScanFilter::COND_LE;
  const NdbScanFilter::BinaryCondition GT = NdbScanFilter::COND_GT;
  const NdbScanFilter::BinaryCondition GE = NdbScanFilter::COND_GE;

  std::vector<Case> cases;
  /* CHAR(15) latin1: the six conditions on the country code */
  addCase(cases, "phone-eq", "phone", L, 1, 2, EQ, "=", "13", true);
  addCase(cases, "phone-ne", "phone", L, 1, 2, NE, "<>", "13", true);
  addCase(cases, "phone-lt", "phone", L, 1, 2, LT, "<", "20", true);
  addCase(cases, "phone-le", "phone", L, 1, 2, LE, "<=", "17", true);
  addCase(cases, "phone-gt", "phone", L, 1, 2, GT, ">", "30", true);
  addCase(cases, "phone-ge", "phone", L, 1, 2, GE, ">=", "29", true);
  /* A substring inside the value, and up to its end */
  addCase(cases, "phone-mid", "phone", L, 4, 3, EQ, "=", "555", true);
  addCase(cases, "phone-tail", "phone", L, 2, 0, EQ, "=", "3", true);
  addCase(cases, "phone-tail2", "phone", L, 8, 0, GE, ">=", "5", true);
  /* latin1_swedish_ci: no regard to case, and PAD SPACE, so 'ab ' of
   * 'ab cd' equals 'ab', and the '1' of the value '1' equals '1 ' */
  addCase(cases, "phone-ci", "phone", L, 1, 2, EQ, "=", "AB", true);
  addCase(cases, "phone-pad", "phone", L, 1, 3, EQ, "=", "ab", true);
  addCase(cases, "phone-pad2", "phone", L, 1, 2, EQ, "=", "1 ", true);
  /* The empty string: an empty value, and a position past the value.
   * The pad of the CHAR is not part of the value. */
  addCase(cases, "phone-empty", "phone", L, 1, 1, EQ, "=", "", true);
  addCase(cases, "phone-past", "phone", L, 11, 2, EQ, "=", "", true);
  addCase(cases, "phone-past2", "phone", L, 3, 0, NE, "<>", "", true);
  addCase(cases, "phone-far", "phone", L, 16, 4, EQ, "=", "", false);

  /* VARCHAR(20) latin1 with NULLs */
  addCase(cases, "vname-eq", "vname", L, 1, 2, EQ, "=", "Al", true);
  addCase(cases, "vname-ne", "vname", L, 1, 2, NE, "<>", "Al", true);
  addCase(cases, "vname-ci", "vname", L, 1, 5, EQ, "=", "alice", true);
  addCase(cases, "vname-mid", "vname", L, 3, 2, EQ, "=", " b", true);
  addCase(cases, "vname-gt", "vname", L, 1, 1, GT, ">", "B", true);
  addCase(cases, "vname-past", "vname", L, 10, 3, EQ, "=", "", true);
  addCase(cases, "vname-tail", "vname", L, 5, 0, EQ, "=", "20", true);

  /* VARCHAR(20) utf8mb4_0900_ai_ci with NULLs: characters of two bytes,
   * no regard to accents or case, and NO PAD, so 'a ' is not 'a' */
  addCase(cases, "uname-ai", "uname", U, 1, 1, EQ, "=", "a", true);
  addCase(cases, "uname-nopad", "uname", U, 1, 2, EQ, "=", "a", true);
  addCase(cases, "uname-space", "uname", U, 1, 2, EQ, "=", "a ", true);
  addCase(cases, "uname-2nd", "uname", U, 2, 1, EQ, "=", U_AE, true);
  addCase(cases, "uname-3", "uname", U, 1, 3, EQ, "=", U_COE U_CAE U_CAA,
          true);
  addCase(cases, "uname-3rd", "uname", U, 3, 1, NE, "<>", U_OE, true);
  addCase(cases, "uname-tail", "uname", U, 2, 0, EQ, "=", U_AE U_OE, true);
  addCase(cases, "uname-lt", "uname", U, 1, 2, LT, "<", "b", true);

  /* CHAR(6) utf8mb4_0900_ai_ci: 24 bytes, padded */
  addCase(cases, "uchr-eq", "uchr", U, 1, 2, EQ, "=", U_AA U_AE, true);
  addCase(cases, "uchr-nopad", "uchr", U, 1, 2, EQ, "=", "a", true);
  addCase(cases, "uchr-space", "uchr", U, 1, 2, EQ, "=", "a ", true);
  addCase(cases, "uchr-full", "uchr", U, 1, 6, EQ, "=", "abcdef", true);
  addCase(cases, "uchr-tail", "uchr", U, 3, 0, EQ, "=", U_OE, true);
  addCase(cases, "uchr-ge", "uchr", U, 1, 1, GE, ">=", "x", true);
  addCase(cases, "uchr-empty", "uchr", U, 1, 3, EQ, "=", "", true);

  /* VARCHAR(300) latin1, a LONGVARCHAR: substrings and constants on
   * both sides of 255 bytes */
  addCase(cases, "lname-255", "lname", L, 1, 255, EQ, "=",
          std::string(255, 'x'), true);
  addCase(cases, "lname-256", "lname", L, 1, 256, EQ, "=",
          std::string(256, 'x'), true);
  addCase(cases, "lname-260", "lname", L, 1, 260, EQ, "=",
          std::string(260, 'x'), true);
  addCase(cases, "lname-longlit", "lname", L, 1, 10, LT, "<",
          std::string(260, 'x'), true);
  addCase(cases, "lname-end", "lname", L, 259, 2, EQ, "=", "ab", true);
  addCase(cases, "lname-end2", "lname", L, 260, 0, EQ, "=", "c", true);
  addCase(cases, "lname-tail", "lname", L, 2, 0, EQ, "=",
          std::string(259, 'x'), true);
  addCase(cases, "lname-short", "lname", L, 1, 5, EQ, "=", "short", true);
  addCase(cases, "lname-261", "lname", L, 261, 4, EQ, "=", "tail", true);

  int failed = 0;
  for (size_t i = 0; i < cases.size(); i++) {
    Case &c = cases[i];
    if (checkFilter(ndb, conn, tab, c.label, caseSql(c), buildOneCase, &c,
                    c.expectSome) != 0) {
      failed++;
    }
  }
  if (failed != 0) {
    fprintf(stderr, "FAIL: %d of %u single comparisons\n", failed,
            (unsigned)cases.size());
    return -1;
  }
  V("  %u single comparisons agree with mysqld\n", (unsigned)cases.size());
  return 0;
}

/* SUBSTRING(phone, 1, 2) IN (...): an OR of equalities, as RonSQL sends
 * the IN list of TPC-H Q22 */
static const char *const countryCodes[] = {"13", "31", "23", "29",
                                           "30", "18", "17"};
static const int numCountryCodes =
    sizeof(countryCodes) / sizeof(countryCodes[0]);

static int buildInList(NdbScanFilter &filter,
                       const NdbDictionary::Table *tab, void *) {
  const NdbDictionary::Column *col = tab->getColumn("phone");
  if (col == nullptr) return -1;
  if (filter.begin(NdbScanFilter::OR) != 0) return -1;
  for (int i = 0; i < numCountryCodes; i++) {
    if (filter.cmp_substr(NdbScanFilter::COND_EQ, col->getAttrId(), 1, 2,
                          countryCodes[i], 2) != 0) {
      return -1;
    }
  }
  return filter.end();
}

/* NOT (SUBSTRING(vname, 1, 2) = 'Al'): a NULL vname stays unknown */
static int buildNot(NdbScanFilter &filter, const NdbDictionary::Table *tab,
                    void *) {
  const NdbDictionary::Column *col = tab->getColumn("vname");
  if (col == nullptr) return -1;
  if (filter.begin(NdbScanFilter::NAND) != 0) return -1;
  if (filter.cmp_substr(NdbScanFilter::COND_EQ, col->getAttrId(), 1, 2, "Al",
                        2) != 0) {
    return -1;
  }
  return filter.end();
}

/* SUBSTRING(phone, 1, 2) = '13' AND acct >= 200: a substring comparison
 * beside a comparison of a whole column */
static int buildAndColumn(NdbScanFilter &filter,
                          const NdbDictionary::Table *tab, void *) {
  const NdbDictionary::Column *phone = tab->getColumn("phone");
  const NdbDictionary::Column *acct = tab->getColumn("acct");
  if (phone == nullptr || acct == nullptr) return -1;
  const Int32 limit = 200;
  if (filter.begin(NdbScanFilter::AND) != 0) return -1;
  if (filter.cmp_substr(NdbScanFilter::COND_EQ, phone->getAttrId(), 1, 2,
                        "13", 2) != 0) {
    return -1;
  }
  if (filter.cmp(NdbScanFilter::COND_GE, acct->getAttrId(), &limit,
                 sizeof(limit)) != 0) {
    return -1;
  }
  return filter.end();
}

/* SUBSTRING(vname, 1, 1) = 'A' OR SUBSTRING(uname, 1, 1) = 'z': two
 * columns that can be NULL, and (a AND b) nested in the OR */
static int buildOrNullable(NdbScanFilter &filter,
                           const NdbDictionary::Table *tab, void *) {
  const NdbDictionary::Column *vname = tab->getColumn("vname");
  const NdbDictionary::Column *uname = tab->getColumn("uname");
  const NdbDictionary::Column *phone = tab->getColumn("phone");
  if (vname == nullptr || uname == nullptr || phone == nullptr) return -1;
  if (filter.begin(NdbScanFilter::OR) != 0) return -1;
  if (filter.cmp_substr(NdbScanFilter::COND_EQ, vname->getAttrId(), 1, 1,
                        "A", 1) != 0) {
    return -1;
  }
  if (filter.cmp_substr(NdbScanFilter::COND_EQ, uname->getAttrId(), 1, 1,
                        "z", 1) != 0) {
    return -1;
  }
  if (filter.begin(NdbScanFilter::AND) != 0) return -1;
  if (filter.cmp_substr(NdbScanFilter::COND_GE, phone->getAttrId(), 1, 2,
                        "30", 2) != 0) {
    return -1;
  }
  if (filter.cmp_substr(NdbScanFilter::COND_LT, phone->getAttrId(), 4, 3,
                        "030", 3) != 0) {
    return -1;
  }
  if (filter.end() != 0) return -1;
  return filter.end();
}

static int runCombinedFilters(Ndb *ndb, MYSQL *conn,
                              const NdbDictionary::Table *tab) {
  V("\n=== Test: SUBSTRING comparisons under OR, NOT and AND ===\n");
  int failed = 0;
  if (checkFilter(ndb, conn, tab, "in-list",
                  "SUBSTRING(phone, 1, 2) IN "
                  "('13','31','23','29','30','18','17')",
                  buildInList, nullptr, true) != 0) {
    failed++;
  }
  if (checkFilter(ndb, conn, tab, "not",
                  "NOT (SUBSTRING(vname, 1, 2) = 'Al')", buildNot, nullptr,
                  true) != 0) {
    failed++;
  }
  if (checkFilter(ndb, conn, tab, "and-column",
                  "SUBSTRING(phone, 1, 2) = '13' AND acct >= 200",
                  buildAndColumn, nullptr, true) != 0) {
    failed++;
  }
  if (checkFilter(ndb, conn, tab, "or-nullable",
                  "SUBSTRING(vname, 1, 1) = 'A' OR "
                  "SUBSTRING(uname, 1, 1) = 'z' OR "
                  "(SUBSTRING(phone, 1, 2) >= '30' AND "
                  "SUBSTRING(phone, 4, 3) < '030')",
                  buildOrNullable, nullptr, true) != 0) {
    failed++;
  }
  return failed == 0 ? 0 : -1;
}

/* What cmp_substr must refuse.  Returns 0 when it refused. */
static int expectRefusal(const NdbDictionary::Table *tab, const char *label,
                         NdbScanFilter::BinaryCondition cond,
                         const char *colName, Uint32 pos, Uint32 len,
                         int expectedError) {
  const NdbDictionary::Column *col = tab->getColumn(colName);
  if (col == nullptr) {
    fprintf(stderr, "No column %s\n", colName);
    return -1;
  }
  NdbInterpretedCode code(tab);
  NdbScanFilter filter(&code);
  if (filter.begin(NdbScanFilter::AND) != 0) {
    fprintf(stderr, "FAIL %s: begin failed\n", label);
    return -1;
  }
  if (filter.cmp_substr(cond, col->getAttrId(), pos, len, "13", 2) == 0) {
    fprintf(stderr, "FAIL %s: cmp_substr was accepted\n", label);
    return -1;
  }
  if (filter.getNdbError().code != expectedError) {
    fprintf(stderr, "FAIL %s: error %d, expected %d\n", label,
            filter.getNdbError().code, expectedError);
    return -1;
  }
  V("  OK  %s refused with %d\n", label, expectedError);
  return 0;
}

static int runRefusals(const NdbDictionary::Table *tab) {
  V("\n=== Test: what cmp_substr refuses ===\n");
  int failed = 0;
  /* 4803: an operand of the wrong type; 4262: a condition out of bounds */
  if (expectRefusal(tab, "int column", NdbScanFilter::COND_EQ, "acct", 1, 2,
                    4803) != 0) {
    failed++;
  }
  if (expectRefusal(tab, "position 0", NdbScanFilter::COND_EQ, "phone", 0, 2,
                    4803) != 0) {
    failed++;
  }
  if (expectRefusal(tab, "position 65536", NdbScanFilter::COND_EQ, "phone",
                    65536, 2, 4803) != 0) {
    failed++;
  }
  if (expectRefusal(tab, "length 65536", NdbScanFilter::COND_EQ, "phone", 1,
                    65536, 4803) != 0) {
    failed++;
  }
  if (expectRefusal(tab, "LIKE", NdbScanFilter::COND_LIKE, "phone", 1, 2,
                    4262) != 0) {
    failed++;
  }
  return failed == 0 ? 0 : -1;
}

/* ------------------------------------------------------------------ */
/* GROUP BY SUBSTRING(col, pos [, len])                               */
/* ------------------------------------------------------------------ */

/* A GROUP BY key: SUBSTRING(col, pos [, len]), or the column itself when
 * pos is 0 */
struct KeySpec {
  const char *col;
  const char *charset;
  Uint32 pos;
  Uint32 len;  /* 0: no length, up to the end of the value */
  NdbDictionary::Column::Type type;  /* the type the key must have */
};

struct KeyValue {
  bool isNull;
  std::string bytes;  /* without the length prefix */
};

struct Group {
  std::vector<KeyValue> keys;
  Uint64 count;
  Int64 sum;
};

struct CountSum {
  Uint64 count;
  Int64 sum;
};

static bool countSumLess(const CountSum &a, const CountSum &b) {
  if (a.count != b.count) return a.count < b.count;
  return a.sum < b.sum;
}

static bool countSumEqual(const CountSum &a, const CountSum &b) {
  return a.count == b.count && a.sum == b.sum;
}

static std::string keySql(const KeySpec &key) {
  if (key.pos == 0) {
    return key.col;
  }
  return substrSql(key.col, key.pos, key.len);
}

/* COUNT(*) and SUM(id) of each row a query returns */
static int runCountSumQuery(MYSQL *conn, const std::string &sql,
                            std::vector<CountSum> &rowsOut) {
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
  MYSQL_ROW row;
  while ((row = mysql_fetch_row(res)) != nullptr) {
    CountSum cs;
    cs.count = strtoull(row[0], nullptr, 10);
    cs.sum = (row[1] == nullptr) ? 0 : strtoll(row[1], nullptr, 10);
    rowsOut.push_back(cs);
  }
  mysql_free_result(res);
  return 0;
}

/* The bytes of a key the aggregation returned */
static int decodeKey(NdbAggregator::Column &col, KeyValue &value) {
  value.isNull = col.is_null();
  value.bytes.clear();
  if (value.isNull) {
    return 0;
  }
  const unsigned char *p =
      reinterpret_cast<const unsigned char *>(col.data());
  const Uint32 size = col.byte_size();
  switch (col.type()) {
    case NdbDictionary::Column::Varchar:
      if (size < 1 || Uint32(p[0]) + 1 != size) return -1;
      value.bytes.assign(reinterpret_cast<const char *>(p) + 1, p[0]);
      return 0;
    case NdbDictionary::Column::Longvarchar: {
      if (size < 2) return -1;
      const Uint32 len = Uint32(p[0]) | (Uint32(p[1]) << 8);
      if (len + 2 != size) return -1;
      value.bytes.assign(reinterpret_cast<const char *>(p) + 2, len);
      return 0;
    }
    default:
      value.bytes.assign(reinterpret_cast<const char *>(p), size);
      return 0;
  }
}

/* Scan substr_t with GROUP BY the keys, COUNT(*) and SUM(id), under the
 * filter if there is one, and return the groups */
static int scanGroups(Ndb *ndb, const NdbDictionary::Table *tab,
                      const KeySpec *keys, int numKeys, BuildFilter build,
                      void *arg, std::vector<Group> &groups) {
  groups.clear();
  NdbAggregator agg(tab);
  for (int k = 0; k < numKeys; k++) {
    const bool ok = (keys[k].pos != 0)
                        ? agg.GroupBySubstr(keys[k].col, keys[k].pos,
                                            keys[k].len)
                        : agg.GroupBy(keys[k].col);
    if (!ok) {
      fprintf(stderr, "GROUP BY %s failed: %s\n", keySql(keys[k]).c_str(),
              agg.GetError().err_msg_);
      return -1;
    }
  }
  if (!agg.LoadColumn("id", 0) || !agg.Count(0, 0) || !agg.Sum(1, 0) ||
      !agg.Finalize()) {
    fprintf(stderr, "Aggregation program build failed: %s\n",
            agg.GetError().err_msg_);
    return -1;
  }
  if (!agg.uses_group_key_substr()) {
    fprintf(stderr, "The aggregation program is not marked as grouping by "
            "a SUBSTRING\n");
    return -1;
  }

  NdbInterpretedCode code(tab);
  if (build != nullptr) {
    NdbScanFilter filter(&code);
    filter.setSqlCmpSemantics();
    if (build(filter, tab, arg) != 0) {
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
    if (build != nullptr && scan->setInterpretedCode(&code) != 0) {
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
    bool bad = false;
    while (!bad) {
      NdbAggregator::ResultRecord rec = agg.FetchResultRecord();
      if (rec.end()) break;
      Group group;
      for (int k = 0; k < numKeys && !bad; k++) {
        NdbAggregator::Column col = rec.FetchGroupbyColumn();
        const NdbDictionary::Column *tabCol = tab->getColumn(keys[k].col);
        KeyValue value;
        if (col.end() || tabCol == nullptr) {
          fprintf(stderr, "Key %d of a group is missing\n", k);
          bad = true;
        } else if (col.type() != keys[k].type) {
          fprintf(stderr, "Key %s has type %d, expected %d\n",
                  keySql(keys[k]).c_str(), (int)col.type(),
                  (int)keys[k].type);
          bad = true;
        } else if (col.id() != (Uint32)tabCol->getAttrId()) {
          fprintf(stderr, "Key %s has column id %u, expected %d\n",
                  keySql(keys[k]).c_str(), col.id(), tabCol->getAttrId());
          bad = true;
        } else if (decodeKey(col, value) != 0) {
          fprintf(stderr, "Key %s: %u bytes do not hold a value of its "
                  "type\n", keySql(keys[k]).c_str(), col.byte_size());
          bad = true;
        } else {
          group.keys.push_back(value);
        }
      }
      if (bad) break;
      NdbAggregator::Column endCol = rec.FetchGroupbyColumn();
      NdbAggregator::Result count = rec.FetchAggregationResult();
      NdbAggregator::Result sum = rec.FetchAggregationResult();
      NdbAggregator::Result endRes = rec.FetchAggregationResult();
      if (!endCol.end() || count.end() || sum.end() || !endRes.end() ||
          count.is_null() || sum.is_null()) {
        fprintf(stderr, "A group does not have %d keys, a COUNT and a "
                "SUM\n", numKeys);
        bad = true;
        break;
      }
      group.count = count.data_uint64();
      group.sum = sum.data_int64();
      groups.push_back(group);
    }
    if (!bad) {
      result = 0;
    }
  } while (false);
  ndb->closeTransaction(trans);
  return result;
}

static void printCountSums(const char *what,
                           const std::vector<CountSum> &list) {
  fprintf(stderr, "  %s (%u groups):", what, (unsigned)list.size());
  for (size_t i = 0; i < list.size(); i++) {
    fprintf(stderr, " %llu/%lld", (unsigned long long)list[i].count,
            (long long)list[i].sum);
  }
  fprintf(stderr, "\n");
}

/* One GROUP BY test */
struct GroupCase {
  const char *label;
  KeySpec keys[3];
  int numKeys;
  const char *where;  /* nullptr: all rows */
  BuildFilter build;  /* the filter for `where` */
  unsigned minGroups; /* the case is only a test with this many groups */
};

/* The rows of the group in mysqld: those whose key is NULL, or equals the
 * key the scan returned under the collation of the column */
static int checkGroupKey(MYSQL *conn, const GroupCase &gc,
                         const Group &group) {
  const KeySpec &key = gc.keys[0];
  const KeyValue &value = group.keys[0];
  const std::string expr = keySql(key);
  const std::string filter =
      (gc.where == nullptr) ? std::string("")
                            : " AND (" + std::string(gc.where) + ")";
  const std::string shown =
      value.isNull ? std::string("NULL") : "X'" + hexOf(value.bytes) + "'";
  std::vector<CountSum> found;

  if (!value.isNull) {
    /* The key is the substring of a row, byte for byte */
    const std::string sql =
        "SELECT COUNT(*), 0 FROM substr_t WHERE HEX(" + expr + ") = '" +
        hexOf(value.bytes) + "'" + filter;
    if (runCountSumQuery(conn, sql, found) != 0) return -1;
    if (found.size() != 1 || found[0].count == 0) {
      fprintf(stderr, "FAIL %s: key %s of %s is not the substring of any "
              "row\n", gc.label, shown.c_str(), expr.c_str());
      return -1;
    }
  }
  const std::string cond =
      value.isNull ? expr + " IS NULL"
                   : expr + " = " + sqlString(key.charset, value.bytes);
  const std::string sql =
      "SELECT COUNT(*), SUM(id) FROM substr_t WHERE " + cond + filter;
  if (runCountSumQuery(conn, sql, found) != 0) return -1;
  if (found.size() != 1 || found[0].count != group.count ||
      found[0].sum != group.sum) {
    fprintf(stderr, "FAIL %s: the group with key %s of %s has COUNT %llu "
            "and SUM(id) %lld, mysqld has %llu and %lld for the rows with "
            "that key\n", gc.label, shown.c_str(), expr.c_str(),
            (unsigned long long)group.count, (long long)group.sum,
            (unsigned long long)(found.empty() ? 0 : found[0].count),
            (long long)(found.empty() ? 0 : found[0].sum));
    return -1;
  }
  return 0;
}

static int checkGroups(Ndb *ndb, MYSQL *conn,
                       const NdbDictionary::Table *tab,
                       const GroupCase &gc) {
  std::string groupBy;
  for (int k = 0; k < gc.numKeys; k++) {
    if (k != 0) groupBy += ", ";
    groupBy += keySql(gc.keys[k]);
  }
  std::string sql = "SELECT COUNT(*), SUM(id) FROM substr_t";
  if (gc.where != nullptr) {
    sql += " WHERE ";
    sql += gc.where;
  }
  sql += " GROUP BY " + groupBy;

  std::vector<CountSum> expected;
  if (runCountSumQuery(conn, sql, expected) != 0) return -1;
  std::vector<Group> groups;
  if (scanGroups(ndb, tab, gc.keys, gc.numKeys, gc.build, nullptr,
                 groups) != 0) {
    fprintf(stderr, "FAIL %s: aggregation scan failed (GROUP BY %s)\n",
            gc.label, groupBy.c_str());
    return -1;
  }
  std::vector<CountSum> actual;
  for (size_t i = 0; i < groups.size(); i++) {
    CountSum cs;
    cs.count = groups[i].count;
    cs.sum = groups[i].sum;
    actual.push_back(cs);
  }
  std::sort(expected.begin(), expected.end(), countSumLess);
  std::sort(actual.begin(), actual.end(), countSumLess);
  if (expected.size() != actual.size() ||
      !std::equal(expected.begin(), expected.end(), actual.begin(),
                  countSumEqual)) {
    fprintf(stderr, "FAIL %s: %s (COUNT(*)/SUM(id) of each group)\n",
            gc.label, sql.c_str());
    printCountSums("mysqld", expected);
    printCountSums("scan  ", actual);
    return -1;
  }
  if (expected.size() < gc.minGroups) {
    fprintf(stderr, "FAIL %s: %s gives %u groups, so the case tests "
            "nothing\n", gc.label, sql.c_str(), (unsigned)expected.size());
    return -1;
  }
  if (gc.numKeys == 1) {
    for (size_t i = 0; i < groups.size(); i++) {
      if (checkGroupKey(conn, gc, groups[i]) != 0) return -1;
    }
  }
  V("  OK  %-14s %3u groups  %s\n", gc.label, (unsigned)expected.size(),
    sql.c_str());
  return 0;
}

static KeySpec makeKey(const char *col, const char *charset, Uint32 pos,
                       Uint32 len, NdbDictionary::Column::Type type) {
  KeySpec key;
  key.col = col;
  key.charset = charset;
  key.pos = pos;
  key.len = len;
  key.type = type;
  return key;
}

static void addGroupCase(std::vector<GroupCase> &cases, const char *label,
                         const KeySpec *keys, int numKeys,
                         unsigned minGroups) {
  GroupCase gc;
  gc.label = label;
  for (int k = 0; k < 3; k++) {
    gc.keys[k] = (k < numKeys)
                     ? keys[k]
                     : makeKey("", "", 0, 0, NdbDictionary::Column::Undefined);
  }
  gc.numKeys = numKeys;
  gc.where = nullptr;
  gc.build = nullptr;
  gc.minGroups = minGroups;
  cases.push_back(gc);
}

static void addGroupCase1(std::vector<GroupCase> &cases, const char *label,
                          const char *col, const char *charset, Uint32 pos,
                          Uint32 len, NdbDictionary::Column::Type type,
                          unsigned minGroups) {
  const KeySpec key = makeKey(col, charset, pos, len, type);
  addGroupCase(cases, label, &key, 1, minGroups);
}

static int runGroupBy(Ndb *ndb, MYSQL *conn,
                      const NdbDictionary::Table *tab) {
  V("\n=== Test: GROUP BY SUBSTRING(col, pos [, len]) ===\n");
  const NdbDictionary::Column::Type vc = NdbDictionary::Column::Varchar;
  const NdbDictionary::Column::Type lvc = NdbDictionary::Column::Longvarchar;
  const NdbDictionary::Column::Type ch = NdbDictionary::Column::Char;
  std::vector<GroupCase> cases;

  /* CHAR(15) latin1: the country code of TPC-H Q22, and other cuts */
  addGroupCase1(cases, "phone-1-2", "phone", "latin1", 1, 2, vc, 10);
  addGroupCase1(cases, "phone-4-3", "phone", "latin1", 4, 3, vc, 10);
  addGroupCase1(cases, "phone-1", "phone", "latin1", 1, 0, vc, 20);
  /* '-', and '' with ' ' (PAD SPACE) */
  addGroupCase1(cases, "phone-3-1", "phone", "latin1", 3, 1, vc, 2);
  /* Past every value: one group, the empty string */
  addGroupCase1(cases, "phone-past", "phone", "latin1", 16, 0, vc, 1);
  /* VARCHAR(20) latin1, NULL in one row: case and trailing spaces do not
   * split a group, a NULL is a group of its own */
  addGroupCase1(cases, "vname-1-2", "vname", "latin1", 1, 2, vc, 6);
  addGroupCase1(cases, "vname-1-1", "vname", "latin1", 1, 1, vc, 5);
  addGroupCase1(cases, "vname-2-2", "vname", "latin1", 2, 2, vc, 6);
  addGroupCase1(cases, "vname-3", "vname", "latin1", 3, 0, vc, 6);
  /* VARCHAR(20) utf8mb4_0900_ai_ci, NULL in one row: positions count
   * characters, accents and case do not split a group */
  addGroupCase1(cases, "uname-1-1", "uname", "utf8mb4", 1, 1, vc, 4);
  addGroupCase1(cases, "uname-2-2", "uname", "utf8mb4", 2, 2, vc, 6);
  addGroupCase1(cases, "uname-2", "uname", "utf8mb4", 2, 0, vc, 6);
  /* CHAR(6) utf8mb4_0900_ai_ci, NO PAD: a trailing space of the substring
   * counts.  From position 1 the key of row 15 is 25 bytes, one more
   * than the column. */
  addGroupCase1(cases, "uchr-1-2", "uchr", "utf8mb4", 1, 2, vc, 6);
  addGroupCase1(cases, "uchr-1", "uchr", "utf8mb4", 1, 0, vc, 10);
  addGroupCase1(cases, "uchr-2-1", "uchr", "utf8mb4", 2, 1, vc, 4);
  /* VARCHAR(300) latin1: a key that can exceed 255 bytes is a
   * LONGVARCHAR, one that cannot is a VARCHAR */
  addGroupCase1(cases, "lname-1", "lname", "latin1", 1, 0, lvc, 10);
  addGroupCase1(cases, "lname-1-255", "lname", "latin1", 1, 255, vc, 8);
  addGroupCase1(cases, "lname-1-256", "lname", "latin1", 1, 256, lvc, 8);
  addGroupCase1(cases, "lname-259", "lname", "latin1", 259, 0, lvc, 4);

  /* Several keys: a substring before and after a whole column, and two
   * substrings.  The key of uchr from 1 grows by its length prefix in
   * front of the next key. */
  KeySpec keys[3];
  keys[0] = makeKey("phone", "latin1", 1, 1, vc);
  keys[1] = makeKey("uchr", "utf8mb4", 0, 0, ch);
  addGroupCase(cases, "sub-col", keys, 2, 10);
  keys[0] = makeKey("uchr", "utf8mb4", 0, 0, ch);
  keys[1] = makeKey("phone", "latin1", 1, 2, vc);
  addGroupCase(cases, "col-sub", keys, 2, 10);
  keys[0] = makeKey("uchr", "utf8mb4", 1, 0, vc);
  keys[1] = makeKey("vname", "latin1", 1, 1, vc);
  keys[2] = makeKey("phone", "latin1", 1, 1, vc);
  addGroupCase(cases, "sub-sub-sub", keys, 3, 10);
  keys[0] = makeKey("vname", "latin1", 1, 2, vc);
  keys[1] = makeKey("uname", "utf8mb4", 2, 0, vc);
  addGroupCase(cases, "null-null", keys, 2, 10);

  /* The WHERE and the GROUP BY of TPC-H Q22 on one scan */
  addGroupCase1(cases, "q22", "phone", "latin1", 1, 2, vc, 7);
  cases.back().where = "SUBSTRING(phone, 1, 2) IN "
                       "('13','31','23','29','30','18','17')";
  cases.back().build = buildInList;

  int failed = 0;
  for (size_t i = 0; i < cases.size(); i++) {
    if (checkGroups(ndb, conn, tab, cases[i]) != 0) {
      failed++;
    }
  }
  if (failed != 0) {
    fprintf(stderr, "%d of %u GROUP BY cases failed\n", failed,
            (unsigned)cases.size());
  }
  return failed == 0 ? 0 : -1;
}

/* What GroupBySubstr must refuse.  Returns 0 when it refused. */
static int expectGroupByRefusal(const NdbDictionary::Table *tab,
                                const char *label, const char *colName,
                                Uint32 pos, Uint32 len,
                                Uint32 expectedError) {
  NdbAggregator agg(tab);
  if (agg.GroupBySubstr(colName, pos, len)) {
    fprintf(stderr, "FAIL %s: GroupBySubstr was accepted\n", label);
    return -1;
  }
  if (agg.GetError().errno_ != expectedError) {
    fprintf(stderr, "FAIL %s: error %u (%s), expected %u\n", label,
            agg.GetError().errno_, agg.GetError().err_msg_, expectedError);
    return -1;
  }
  V("  OK  %s refused: %s\n", label, agg.GetError().err_msg_);
  return 0;
}

static int runGroupByRefusals(const NdbDictionary::Table *tab) {
  V("\n=== Test: what GroupBySubstr refuses ===\n");
  int failed = 0;
  if (expectGroupByRefusal(tab, "int column", "acct", 1, 2,
                           kErrSubstrColumn) != 0) {
    failed++;
  }
  if (expectGroupByRefusal(tab, "position 0", "phone", 0, 2,
                           kErrSubstrRange) != 0) {
    failed++;
  }
  if (expectGroupByRefusal(tab, "position 65536", "phone", 65536, 2,
                           kErrSubstrRange) != 0) {
    failed++;
  }
  if (expectGroupByRefusal(tab, "length 65536", "phone", 1, 65536,
                           kErrSubstrRange) != 0) {
    failed++;
  }
  if (expectGroupByRefusal(tab, "no such column", "nosuch", 1, 2,
                           kErrInvalidColumnName) != 0) {
    failed++;
  }
  return failed == 0 ? 0 : -1;
}

/* ------------------------------------------------------------------ */
/* GROUP BY SUBSTRING(col, pos [, len]) in a pushed join               */
/* ------------------------------------------------------------------ */

/* COUNT(*), SUM(amount) and COUNT(col) of one group of the join */
struct JoinGroup {
  Uint64 count;
  Int64 sum;
  Uint64 colCount;
};

static bool joinGroupLess(const JoinGroup &a, const JoinGroup &b) {
  if (a.count != b.count) return a.count < b.count;
  if (a.sum != b.sum) return a.sum < b.sum;
  return a.colCount < b.colCount;
}

static bool joinGroupEqual(const JoinGroup &a, const JoinGroup &b) {
  return a.count == b.count && a.sum == b.sum && a.colCount == b.colCount;
}

static int runJoinGroupQuery(MYSQL *conn, const std::string &sql,
                             std::vector<JoinGroup> &groups) {
  groups.clear();
  if (mysql_query(conn, sql.c_str()) != 0) {
    fprintf(stderr, "SQL failed (%s): %s\n", sql.c_str(), mysql_error(conn));
    return -1;
  }
  MYSQL_RES *res = mysql_store_result(conn);
  if (res == nullptr) {
    fprintf(stderr, "No result (%s): %s\n", sql.c_str(), mysql_error(conn));
    return -1;
  }
  MYSQL_ROW row;
  while ((row = mysql_fetch_row(res)) != nullptr) {
    JoinGroup g;
    g.count = strtoull(row[0], nullptr, 10);
    g.sum = (row[1] == nullptr) ? 0 : strtoll(row[1], nullptr, 10);
    g.colCount = strtoull(row[2], nullptr, 10);
    groups.push_back(g);
  }
  mysql_free_result(res);
  return 0;
}

/* SELECT COUNT(*), SUM(amount), COUNT(col) FROM substr_t JOIN substr_bal
 * ON substr_bal.id = substr_t.id GROUP BY SUBSTRING(col, pos [, len]), as
 * a pushed join.
 *
 * keyFromRoot: substr_t is scanned and substr_bal is read by its key.
 * The aggregation runs at substr_bal, where the column of substr_t is a
 * linked value: the key is GroupByLinkedSubstr of it, and COUNT(col)
 * loads the same linked value.
 * Otherwise substr_bal is scanned and substr_t is read by its key.  The
 * aggregation runs at substr_t: the key is GroupBySubstr of its column,
 * which COUNT(col) reads again, and amount is the linked value. */
static int scanJoinGroups(Ndb *ndb, const NdbDictionary::Table *tTab,
                          const NdbDictionary::Table *balTab,
                          const KeySpec &key, bool keyFromRoot,
                          std::vector<JoinGroup> &groups) {
  groups.clear();
  const NdbDictionary::Column *keyCol = tTab->getColumn(key.col);
  const NdbDictionary::Column *amountCol = balTab->getColumn("amount");
  if (keyCol == nullptr || amountCol == nullptr) {
    fprintf(stderr, "No column %s or amount\n", key.col);
    return -1;
  }
  const NdbDictionary::Table *rootTab = keyFromRoot ? tTab : balTab;
  const NdbDictionary::Table *leafTab = keyFromRoot ? balTab : tTab;

  NdbAggregator agg(leafTab);
  bool ok = false;
  if (keyFromRoot) {
    ok = agg.GroupByLinkedSubstr(0, keyCol, key.pos, key.len) &&
         agg.LoadColumn("amount", 0) && agg.Count(0, 0) && agg.Sum(1, 0) &&
         agg.LoadLinkedColumn(0, 1, keyCol) && agg.Count(2, 1);
  } else {
    ok = agg.GroupBySubstr(key.col, key.pos, key.len) &&
         agg.LoadLinkedColumn(0, 0, amountCol) && agg.Count(0, 0) &&
         agg.Sum(1, 0) && agg.LoadColumn(key.col, 1) && agg.Count(2, 1);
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
    const NdbQueryTableScanOperationDef *rootOp = qb->scanTable(rootTab);
    if (rootOp == nullptr) {
      fprintf(stderr, "scanTable failed: %s\n", qb->getNdbError().message);
      break;
    }
    const NdbQueryOperand *joinKey[] = {qb->linkedValue(rootOp, "id"),
                                        nullptr};
    const NdbLinkedOperand *linked =
        qb->linkedValue(rootOp, keyFromRoot ? key.col : "amount");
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
    bool bad = false;
    while (!bad) {
      NdbAggregator::ResultRecord rec = resultAgg->FetchResultRecord();
      if (rec.end()) break;
      NdbAggregator::Column keyValue = rec.FetchGroupbyColumn();
      NdbAggregator::Column endCol = rec.FetchGroupbyColumn();
      NdbAggregator::Result count = rec.FetchAggregationResult();
      NdbAggregator::Result sum = rec.FetchAggregationResult();
      NdbAggregator::Result colCount = rec.FetchAggregationResult();
      NdbAggregator::Result endRes = rec.FetchAggregationResult();
      KeyValue decoded;
      if (keyValue.end() || !endCol.end() || count.end() || sum.end() ||
          colCount.end() || !endRes.end() || count.is_null() ||
          sum.is_null()) {
        fprintf(stderr, "A group does not have a key, a COUNT, a SUM and a "
                "COUNT\n");
        bad = true;
      } else if (keyValue.type() != key.type) {
        fprintf(stderr, "Key %s has type %d, expected %d\n",
                keySql(key).c_str(), (int)keyValue.type(), (int)key.type);
        bad = true;
      } else if (decodeKey(keyValue, decoded) != 0) {
        fprintf(stderr, "Key %s: %u bytes do not hold a value of its "
                "type\n", keySql(key).c_str(), keyValue.byte_size());
        bad = true;
      } else {
        JoinGroup g;
        g.count = count.data_uint64();
        g.sum = sum.data_int64();
        g.colCount = colCount.is_null() ? 0 : colCount.data_uint64();
        groups.push_back(g);
      }
    }
    if (!bad) {
      result = 0;
    }
  } while (false);
  if (query != nullptr) {
    query->close();
  }
  ndb->closeTransaction(trans);
  queryDef->destroy();
  return result;
}

static void printJoinGroups(const char *what,
                            const std::vector<JoinGroup> &list) {
  fprintf(stderr, "  %s (%u groups):", what, (unsigned)list.size());
  for (size_t i = 0; i < list.size(); i++) {
    fprintf(stderr, " %llu/%lld/%llu", (unsigned long long)list[i].count,
            (long long)list[i].sum, (unsigned long long)list[i].colCount);
  }
  fprintf(stderr, "\n");
}

static int checkJoinGroups(Ndb *ndb, MYSQL *conn,
                           const NdbDictionary::Table *tTab,
                           const NdbDictionary::Table *balTab,
                           const char *label, const KeySpec &key,
                           bool keyFromRoot) {
  const std::string sql =
      std::string("SELECT COUNT(*), SUM(substr_bal.amount), COUNT(") +
      key.col + ") FROM substr_t JOIN substr_bal ON substr_bal.id = "
      "substr_t.id GROUP BY " + keySql(key);
  std::vector<JoinGroup> expected;
  std::vector<JoinGroup> actual;
  if (runJoinGroupQuery(conn, sql, expected) != 0) return -1;
  if (scanJoinGroups(ndb, tTab, balTab, key, keyFromRoot, actual) != 0) {
    fprintf(stderr, "FAIL %s: pushed join failed (GROUP BY %s, key from "
            "the %s)\n", label, keySql(key).c_str(),
            keyFromRoot ? "root" : "table read by key");
    return -1;
  }
  std::sort(expected.begin(), expected.end(), joinGroupLess);
  std::sort(actual.begin(), actual.end(), joinGroupLess);
  if (expected.size() != actual.size() ||
      !std::equal(expected.begin(), expected.end(), actual.begin(),
                  joinGroupEqual)) {
    fprintf(stderr, "FAIL %s: %s, key from the %s (COUNT(*)/SUM(amount)/"
            "COUNT(col) of each group)\n", label, sql.c_str(),
            keyFromRoot ? "root" : "table read by key");
    printJoinGroups("mysqld", expected);
    printJoinGroups("join  ", actual);
    return -1;
  }
  if (expected.size() < 3) {
    fprintf(stderr, "FAIL %s: %s gives %u groups, so the case tests "
            "nothing\n", label, sql.c_str(), (unsigned)expected.size());
    return -1;
  }
  V("  OK  %-14s %-5s %3u groups  %s\n", label,
    keyFromRoot ? "root" : "leaf", (unsigned)expected.size(), sql.c_str());
  return 0;
}

static int runJoinGroupBy(Ndb *ndb, MYSQL *conn,
                          const NdbDictionary::Table *tTab,
                          const NdbDictionary::Table *balTab) {
  const NdbDictionary::Column::Type vc = NdbDictionary::Column::Varchar;
  const NdbDictionary::Column::Type lvc = NdbDictionary::Column::Longvarchar;
  const KeySpec keys[] = {
      makeKey("phone", "latin1", 1, 2, vc),
      makeKey("vname", "latin1", 1, 2, vc),
      makeKey("uname", "utf8mb4", 1, 1, vc),
      /* The key of row 15 is one byte longer than the CHAR(6) */
      makeKey("uchr", "utf8mb4", 1, 0, vc),
      makeKey("lname", "latin1", 1, 0, lvc),
  };
  const char *const labels[] = {"join-phone", "join-vname", "join-uname",
                                "join-uchr", "join-lname"};
  const int numKeys = sizeof(keys) / sizeof(keys[0]);
  int failed = 0;
  for (int k = 0; k < numKeys; k++) {
    if (checkJoinGroups(ndb, conn, tTab, balTab, labels[k], keys[k],
                        true) != 0) {
      failed++;
    }
    if (checkJoinGroups(ndb, conn, tTab, balTab, labels[k], keys[k],
                        false) != 0) {
      failed++;
    }
  }
  if (failed != 0) {
    fprintf(stderr, "%d of %d join GROUP BY cases failed\n", failed,
            2 * numKeys);
  }
  return failed == 0 ? 0 : -1;
}

/* The join cases as they are, and again while the data nodes send groups
 * to the API before the scan is done (error insert 4041) */
static int runJoinTests(Ndb *ndb, MYSQL *conn, const char *connectString,
                        const NdbDictionary::Table *tTab,
                        const NdbDictionary::Table *balTab) {
  V("\n=== Test: GROUP BY SUBSTRING in a pushed join ===\n");
  int result = 0;
  if (runJoinGroupBy(ndb, conn, tTab, balTab) != 0) result = -1;

  V("\n=== Test: the same, with groups sent early (error insert 4041) "
    "===\n");
  NdbRestarter restarter(connectString);
  if (restarter.insertErrorInAllNodes(4041) != 0) {
    fprintf(stderr, "FAIL: could not set error insert 4041\n");
    return -1;
  }
  if (runJoinGroupBy(ndb, conn, tTab, balTab) != 0) result = -1;
  if (restarter.insertErrorInAllNodes(0) != 0) {
    fprintf(stderr, "FAIL: could not clear error insert 4041\n");
    result = -1;
  }
  return result;
}

/* A CTE types its columns from the columns its body groups by, so
 * NdbQueryBuilder::defineCte refuses a body that groups by a SUBSTRING. */
static int runCteRefusal(const NdbDictionary::Table *tTab) {
  V("\n=== Test: defineCte refuses GROUP BY SUBSTRING ===\n");
  NdbAggregator agg(tTab);
  if (!agg.GroupBySubstr("phone", 1, 2) || !agg.LoadColumn("id", 0) ||
      !agg.Count(0, 0) || !agg.Finalize()) {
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

  printf("testSubstrPushdown: SUBSTRING evaluated in the data nodes\n");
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

    if (setupSchema(mysqlConn) != 0 || setupJoinSchema(mysqlConn) != 0) {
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
      dict->invalidateTable("substr_t");
      const NdbDictionary::Table *tab = dict->getTable("substr_t");
      if (tab == nullptr) {
        fprintf(stderr, "Cannot find substr_t: %s\n",
                dict->getNdbError().message);
        result = 1;
      } else {
        if (runSingleComparisons(&ndb, mysqlConn, tab) != 0) result = 1;
        if (runCombinedFilters(&ndb, mysqlConn, tab) != 0) result = 1;
        if (runRefusals(tab) != 0) result = 1;
        if (runGroupBy(&ndb, mysqlConn, tab) != 0) result = 1;
        if (runGroupByRefusals(tab) != 0) result = 1;
        dict->invalidateTable("substr_bal");
        const NdbDictionary::Table *balTab = dict->getTable("substr_bal");
        if (balTab == nullptr) {
          fprintf(stderr, "Cannot find substr_bal: %s\n",
                  dict->getNdbError().message);
          result = 1;
        } else {
          if (runJoinTests(&ndb, mysqlConn, connectString, tab, balTab) != 0) {
            result = 1;
          }
        }
        if (runCteRefusal(tab) != 0) result = 1;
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
