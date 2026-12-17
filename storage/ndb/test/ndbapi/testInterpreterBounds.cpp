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
 * testInterpreterBounds
 *
 * Bounds that the data node must check for an interpreted program, each of
 * them was missing or wrong (RONDB-1168):
 *
 * Test 1: the loads and stores that take their memory offset from a
 *   register fail with 877 for a negative offset.  They checked the
 *   offset against the end of the interpreter's memory only.
 *
 * Test 2: APPEND_ATTR_FROM_MEM fails with 829 when the value gets longer
 *   than the column.  One byte too many, or two for a column with two
 *   length bytes, was accepted, and the next read of the row failed the
 *   data node on require(srcBytes <= max_var_size) in
 *   Dbtup::varsize_reader.
 *
 * Test 3: interpret_exit_last_row in a scan filter, the row is returned
 *   and the scan of the fragment ends with it.  Each scan runs as a
 *   standard scan and as a continous scan (the data node scans the next
 *   batch ahead while the API handles the one it has), and both must
 *   return the same rows.  In a continous scan the last row failed the
 *   data node when it came in a batch scanned ahead, on
 *   ndbrequire(!scanCompleted) in Dblqh::sendScanFragConf.
 *
 *   A continous scan needs ContinousScan=1 in the configuration of the
 *   API node of this program, see ndb_interpreter_bounds.cnf: without it
 *   both scans are standard scans and Test 3 proves nothing.  The MTR
 *   test prints the setting of the node.
 *
 * The tables are created by the MTR test ndb_interpreter_bounds, in the
 * database test.
 *
 * Usage: testInterpreterBounds -c <connect_string> [-v]
 */

#include <ndb_global.h>
#include <NdbApi.hpp>
#include <NdbInterpretedCode.hpp>

#include <algorithm>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <vector>
#include <unistd.h>

static bool verbose = false;
#define V(...) do { if (verbose) printf(__VA_ARGS__); } while (0)

static const char *TEST_DB = "test";

static Uint32
attrId(const NdbDictionary::Table *tab, const char *name)
{
  const NdbDictionary::Column *col = tab->getColumn(name);
  if (col == NULL) return 0xFFFFFFFF;
  return (Uint32)col->getColumnNo();
}

/* A scan of scan_last_row_1 with the program as its filter.  Returns the
 * number of rows, or minus the error code of the scan. */
static int
scanWithFilter(Ndb *ndb, const NdbDictionary::Table *tab,
               const NdbInterpretedCode *code)
{
  NdbTransaction *trans = ndb->startTransaction();
  if (trans == NULL) {
    printf("(startTransaction: %s) ", ndb->getNdbError().message);
    return -1;
  }
  NdbScanOperation *scan = trans->getNdbScanOperation(tab);
  if (scan == NULL ||
      scan->readTuples(NdbOperation::LM_CommittedRead) != 0 ||
      scan->getValue("pk") == NULL ||
      scan->setInterpretedCode(code) != 0) {
    printf("(scan: %u %s) ",
           trans->getNdbError().code, trans->getNdbError().message);
    trans->close();
    return -1;
  }
  int rows = 0;
  int error = 0;
  if (trans->execute(NdbTransaction::NoCommit) != 0) {
    error = trans->getNdbError().code;
  } else {
    int rc;
    while ((rc = scan->nextResult(true)) == 0) rows++;
    if (rc != 1) {
      error = scan->getNdbError().code;
      if (error == 0) error = trans->getNdbError().code;
      if (error == 0) error = 1;
    }
  }
  trans->close();
  return (error != 0) ? -error : rows;
}

/* The loads and stores that take their memory offset from a register:
 * `width` bytes (1, 2, 4 or 8) at the offset in register 0.  Register 1
 * holds the value of a store. */
static int
buildMemRegProgram(NdbInterpretedCode *code, bool store, Uint32 width,
                   Uint64 offset)
{
  /* The value of a store in register 1.  The stores check its type (the
   * typed registers of 26.10): an 8 byte store takes a signed value, as
   * load_const_u16 gives, the 1, 2 and 4 byte stores an unsigned one, as
   * a read from memory gives.  The value is put at memory offset 0
   * (register 2) and read from there; register 3 gets its size. */
  static const char value[8] = { 10, 0, 0, 0, 0, 0, 0, 0 };
  if (store && width < 8) {
    if (code->load_const_u16(2, 0) != 0 ||
        code->load_const_mem(2, 3, sizeof(value), value) != 0) {
      return -1;
    }
    int load;
    switch (width) {
      case 1: load = code->read_uint8_to_reg_const(1, 0); break;
      case 2: load = code->read_uint16_to_reg_const(1, 0); break;
      default: load = code->read_uint32_to_reg_const(1, 0); break;
    }
    if (load != 0) {
      return -1;
    }
  } else if (code->load_const_u16(1, 10) != 0) {
    return -1;
  }
  if (code->load_const_u64(0, offset) != 0) {
    return -1;
  }
  int ret;
  if (store) {
    switch (width) {
      case 1: ret = code->write_uint8_reg_to_mem_reg(1, 0); break;
      case 2: ret = code->write_uint16_reg_to_mem_reg(1, 0); break;
      case 4: ret = code->write_uint32_reg_to_mem_reg(1, 0); break;
      default: ret = code->write_int64_reg_to_mem_reg(1, 0); break;
    }
  } else {
    switch (width) {
      case 1: ret = code->read_uint8_to_reg_reg(3, 0); break;
      case 2: ret = code->read_uint16_to_reg_reg(3, 0); break;
      case 4: ret = code->read_uint32_to_reg_reg(3, 0); break;
      default: ret = code->read_int64_to_reg_reg(3, 0); break;
    }
  }
  if (ret != 0 ||
      code->interpret_exit_ok() != 0 ||
      code->finalise() != 0) {
    return -1;
  }
  return 0;
}

/* Each of the eight instructions runs at offset 8, to show that the
 * program is otherwise right, and fails with 877 at -1 and at -8. */
static int
testNegativeMemoryOffsets(Ndb *ndb)
{
  const int MEMORY_OFFSET_ERROR = 877;
  const int N_ROWS = 200;
  static const Uint32 widths[] = { 1, 2, 4, 8 };
  static const struct { Uint64 offset; const char *text; } negative[] = {
    { 0xFFFFFFFFFFFFFFFFULL, "-1" },
    { 0xFFFFFFFFFFFFFFF8ULL, "-8" }
  };
  const NdbDictionary::Table *tab =
      ndb->getDictionary()->getTable("scan_last_row_1");
  if (tab == NULL) {
    printf("Test 1: negative memory offsets ... FAILED (no table)\n");
    return -1;
  }
  Uint32 buf[64];
  int rc = 0;
  char letter = 'a';

  for (int store = 0; store <= 1; store++) {
    for (Uint32 w = 0; w < 4; w++) {
      const char *what = store ? "store" : "load";
      {
        NdbInterpretedCode code(tab, buf, 64);
        printf("Test 1%c: %s of %u bytes at offset 8 in a register ... ",
               letter, what, widths[w]);
        int res = -1;
        if (buildMemRegProgram(&code, store != 0, widths[w], 8) != 0 ||
            (res = scanWithFilter(ndb, tab, &code)) != N_ROWS) {
          printf("FAILED (%d)\n", res);
          rc = -1;
        } else {
          printf("OK\n");
        }
      }
      for (Uint32 n = 0; n < 2; n++) {
        NdbInterpretedCode code(tab, buf, 64);
        printf("Test 1%c.%u: %s of %u bytes rejects offset %s ... ",
               letter, n + 1, what, widths[w], negative[n].text);
        int res = -1;
        if (buildMemRegProgram(&code, store != 0, widths[w],
                               negative[n].offset) != 0 ||
            (res = scanWithFilter(ndb, tab, &code)) !=
                -MEMORY_OFFSET_ERROR) {
          printf("FAILED (expected error %d, got %d)\n",
                 MEMORY_OFFSET_ERROR, res);
          rc = -1;
        } else {
          printf("OK\n");
        }
      }
      letter++;
    }
  }
  return rc;
}

/* An update of the row of interp_append that appends nBytes bytes of
 * 'X' to a column.  The appended value has its own length bytes in
 * front, as many as the column has.  Returns 0 when the update succeeds
 * with expectedError 0, or fails with expectedError. */
static int
appendToColumn(Ndb *ndb, const NdbDictionary::Table *tab,
               const char *column, Uint32 lengthBytes, Uint32 nBytes,
               int expectedError)
{
  const Uint32 MEM_OFFSET = 8;
  char mem[64];
  Uint32 buf[128];
  if (lengthBytes + nBytes > sizeof(mem)) return -1;
  memset(mem, 'X', sizeof(mem));
  mem[0] = (char)nBytes;
  if (lengthBytes == 2) mem[1] = 0;

  /* The value at memory offset 8, its size in register 1.  The
   * instruction uses the 8 bytes in front of the value. */
  NdbInterpretedCode code(tab, buf, 128);
  const Uint32 attr = attrId(tab, column);
  if (attr == 0xFFFFFFFF ||
      code.load_const_u16(0, MEM_OFFSET) != 0 ||
      code.load_const_mem(0, 1, (Uint16)(lengthBytes + nBytes), mem) != 0 ||
      code.load_const_u16(2, 0) != 0 ||
      code.append_from_mem(attr, 2, 1) != 0 ||
      code.interpret_exit_ok() != 0 ||
      code.finalise() != 0) {
    printf("(build) ");
    return -1;
  }

  const NdbRecord *rec = tab->getDefaultRecord();
  Uint32 pkOffset = 0;
  if (!NdbDictionary::getOffset(rec, attrId(tab, "pk"), pkOffset)) {
    printf("(getOffset) ");
    return -1;
  }
  std::vector<char> row(NdbDictionary::getRecordRowLength(rec), 0);
  const Int32 pk = 1;
  memcpy(&row[pkOffset], &pk, sizeof(pk));
  /* No column is set by the update itself */
  unsigned char mask[8];
  memset(mask, 0, sizeof(mask));

  NdbOperation::OperationOptions opts;
  memset(&opts, 0, sizeof(opts));
  opts.optionsPresent = NdbOperation::OperationOptions::OO_INTERPRETED;
  opts.interpretedCode = &code;

  NdbTransaction *trans = ndb->startTransaction();
  if (trans == NULL) {
    printf("(startTransaction: %s) ", ndb->getNdbError().message);
    return -1;
  }
  if (trans->updateTuple(rec, &row[0], rec, &row[0], mask,
                         &opts, sizeof(opts)) == NULL) {
    printf("(updateTuple: %s) ", trans->getNdbError().message);
    trans->close();
    return -1;
  }
  const int execRc = trans->execute(NdbTransaction::Commit,
                                    NdbOperation::AbortOnError);
  const int error = (execRc == 0) ? 0 : trans->getNdbError().code;
  trans->close();
  if (error != expectedError) {
    printf("(append of %u bytes: expected error %d, got %d) ",
           nBytes, expectedError, error);
    return -1;
  }
  return 0;
}

/* Reads a column of the row of interp_append and compares its stored
 * value, the length bytes and the data, with nFill bytes of `fill`
 * followed by nAppended bytes of 'X'. */
static int
expectAppendColumn(Ndb *ndb, const NdbDictionary::Table *tab,
                   const char *column, Uint32 lengthBytes, char fill,
                   Uint32 nFill, Uint32 nAppended)
{
  NdbTransaction *trans = ndb->startTransaction();
  if (trans == NULL) {
    printf("(startTransaction: %s) ", ndb->getNdbError().message);
    return -1;
  }
  NdbOperation *op = trans->getNdbOperation(tab);
  NdbRecAttr *value = NULL;
  if (op == NULL ||
      op->readTuple(NdbOperation::LM_CommittedRead) != 0 ||
      op->equal("pk", (Int32)1) != 0 ||
      (value = op->getValue(column)) == NULL ||
      trans->execute(NdbTransaction::Commit) != 0) {
    printf("(read of %s: %u %s) ", column,
           trans->getNdbError().code, trans->getNdbError().message);
    trans->close();
    return -1;
  }

  const Uint32 dataLen = nFill + nAppended;
  std::vector<unsigned char> expected(lengthBytes + dataLen);
  expected[0] = (unsigned char)(dataLen & 255);
  if (lengthBytes == 2) expected[1] = (unsigned char)(dataLen >> 8);
  memset(&expected[lengthBytes], fill, nFill);
  memset(&expected[lengthBytes + nFill], 'X', nAppended);

  int rc = 0;
  if (value->isNULL() != 0 ||
      value->get_size_in_bytes() != expected.size() ||
      memcmp(value->aRef(), &expected[0], expected.size()) != 0) {
    printf("(%s: expected %u bytes of data, stored size %u) ", column,
           dataLen, value->isNULL() ? 0 : value->get_size_in_bytes());
    rc = -1;
  }
  trans->close();
  return rc;
}

/* APPEND_ATTR_FROM_MEM at the size limit of the column.  An append that
 * made the value one byte too long, or two for a column with two length
 * bytes, was accepted (Dbtup::handle_append_write compared the new
 * length without the length bytes with the maximum size, which includes
 * them): the next read of the row failed the data node on
 * require(srcBytes <= max_var_size) in Dbtup::varsize_reader.
 *
 * Each column of the row is 10 bytes short of full.  10 more bytes fill
 * it, and after that an append of 1, 2 or 3 bytes fails with 829 and
 * leaves the value as it was. */
static int
testAppendAtColumnLimit(Ndb *ndb)
{
  const int INCONSISTENCY_ERROR = 829;
  const NdbDictionary::Table *tab =
      ndb->getDictionary()->getTable("interp_append");
  if (tab == NULL) {
    printf("Test 2: append at the column limit ... FAILED (no table)\n");
    return -1;
  }
  static const struct {
    const char *column;
    const char *text;
    Uint32 lengthBytes;
    Uint32 maxLen;
    char fill;
  } columns[] = {
    { "s", "VARBINARY(20)", 1, 20, 'a' },
    { "m", "VARBINARY(255)", 1, 255, 'b' },
    { "l", "VARBINARY(300)", 2, 300, 'c' },
    { "ln", "nullable VARBINARY(300)", 2, 300, 'd' }
  };
  int rc = 0;
  char letter = 'a';
  for (Uint32 i = 0; i < 4; i++) {
    const char *column = columns[i].column;
    const Uint32 lengthBytes = columns[i].lengthBytes;
    const Uint32 nFill = columns[i].maxLen - 10;
    const char fill = columns[i].fill;

    printf("Test 2%c: %s, an append that fills the column ... ",
           letter, columns[i].text);
    if (appendToColumn(ndb, tab, column, lengthBytes, 10, 0) != 0 ||
        expectAppendColumn(ndb, tab, column, lengthBytes, fill,
                           nFill, 10) != 0) {
      printf("FAILED\n");
      rc = -1;
      /* Appending more to this column proves nothing now */
      letter++;
      continue;
    }
    printf("OK\n");

    for (Uint32 extra = 1; extra <= 3; extra++) {
      printf("Test 2%c.%u: %s, %u more than the column holds ... ",
             letter, extra, columns[i].text, extra);
      if (appendToColumn(ndb, tab, column, lengthBytes, extra,
                         INCONSISTENCY_ERROR) != 0 ||
          expectAppendColumn(ndb, tab, column, lengthBytes, fill,
                             nFill, 10) != 0) {
        printf("FAILED\n");
        rc = -1;
        /* The value may be too long for its column now: reading it
         * again would fail the data node. */
        break;
      }
      printf("OK\n");
    }
    letter++;
  }
  return rc;
}

enum ScanKind {
  TABLE_SCAN = 0,
  INDEX_SCAN = 1,
  ORDERED_INDEX_SCAN = 2
};

static const char *scanKindText[] = {
  "table scan", "index scan", "ordered index scan"
};

/* Scans with a filter that returns every row, and ends the scan of the
 * fragment with the first row that has pk >= lastFrom.  The pk of the
 * rows are returned in the order they arrived. */
static int
runScan(Ndb *ndb, const NdbDictionary::Table *tab, ScanKind kind,
        bool standardScan, Uint32 lastFrom, Uint32 batch,
        std::vector<int> *pksOut)
{
  const Uint32 LAST = 0;
  Uint32 buf[32];
  NdbInterpretedCode code(tab, buf, 32);
  const NdbDictionary::Column *pkCol = tab->getColumn("pk");
  if (pkCol == NULL ||
      code.read_attr(0, pkCol) != 0 ||
      code.load_const_u32(1, lastFrom) != 0 ||
      code.branch_ge(0, 1, LAST) != 0 ||
      code.interpret_exit_ok() != 0 ||
      code.def_label(LAST) != 0 ||
      code.interpret_exit_last_row() != 0 ||
      code.finalise() != 0) {
    printf("(program: %d) ", code.getNdbError().code);
    return -1;
  }

  const NdbRecord *rowRec = tab->getDefaultRecord();
  Uint32 pkOffset = 0;
  if (!NdbDictionary::getOffset(rowRec, pkCol->getColumnNo(), pkOffset)) {
    printf("(getOffset) ");
    return -1;
  }

  NdbScanOperation::ScanOptions opts;
  memset(&opts, 0, sizeof(opts));
  opts.optionsPresent = NdbScanOperation::ScanOptions::SO_INTERPRETED |
                        NdbScanOperation::ScanOptions::SO_BATCH;
  opts.interpretedCode = &code;
  opts.batch = batch;
  if (standardScan) {
    opts.optionsPresent |=
        NdbScanOperation::ScanOptions::SO_USE_STANDARD_SCAN;
  }
  if (kind == ORDERED_INDEX_SCAN) {
    opts.optionsPresent |= NdbScanOperation::ScanOptions::SO_SCANFLAGS;
    opts.scan_flags = NdbScanOperation::SF_OrderBy;
  }

  NdbTransaction *trans = ndb->startTransaction();
  if (trans == NULL) {
    printf("(startTransaction: %s) ", ndb->getNdbError().message);
    return -1;
  }

  NdbScanOperation *scan = NULL;
  if (kind == TABLE_SCAN) {
    scan = trans->scanTable(rowRec, NdbOperation::LM_CommittedRead, NULL,
                            &opts, sizeof(opts));
  } else {
    const NdbDictionary::Index *index =
        ndb->getDictionary()->getIndex("PRIMARY", tab->getName());
    if (index == NULL) {
      printf("(getIndex: %s) ",
             ndb->getDictionary()->getNdbError().message);
      trans->close();
      return -1;
    }
    scan = trans->scanIndex(index->getDefaultRecord(), rowRec,
                            NdbOperation::LM_CommittedRead, NULL, NULL,
                            &opts, sizeof(opts));
  }
  if (scan == NULL) {
    printf("(scan: %u %s) ",
           trans->getNdbError().code, trans->getNdbError().message);
    trans->close();
    return -1;
  }
  if (trans->execute(NdbTransaction::NoCommit) != 0) {
    printf("(execute: %u %s) ",
           trans->getNdbError().code, trans->getNdbError().message);
    trans->close();
    return -1;
  }

  pksOut->clear();
  const char *row = NULL;
  int rc;
  while ((rc = scan->nextResult(&row, true, false)) == 0) {
    Int32 pk;
    memcpy(&pk, row + pkOffset, sizeof(pk));
    pksOut->push_back(pk);
  }
  if (rc != 1) {
    const NdbError &err = (scan->getNdbError().code != 0)
                              ? scan->getNdbError()
                              : trans->getNdbError();
    printf("(nextResult: %u %s) ", err.code, err.message);
    trans->close();
    return -1;
  }
  trans->close();
  return 0;
}

/* What every scan with the filter must return: no row twice, and from
 * each fragment one row with pk >= lastFrom (each fragment has such
 * rows).  An ordered index scan of the one fragment table returns
 * exactly the rows 1 to lastFrom, in that order. */
static int
checkRows(const NdbDictionary::Table *tab, ScanKind kind, Uint32 lastFrom,
          const std::vector<int> &pks)
{
  std::vector<int> sorted(pks);
  std::sort(sorted.begin(), sorted.end());
  Uint32 nLast = 0;
  for (size_t i = 0; i < sorted.size(); i++) {
    if (i > 0 && sorted[i] == sorted[i - 1]) {
      printf("(pk %d returned twice) ", sorted[i]);
      return -1;
    }
    if ((Uint32)sorted[i] >= lastFrom) nLast++;
  }
  const Uint32 fragments = tab->getFragmentCount();
  if (nLast != fragments) {
    printf("(%u last rows from %u fragments) ", nLast, fragments);
    return -1;
  }
  if (kind != TABLE_SCAN && fragments == 1) {
    bool ok = pks.size() == lastFrom;
    for (size_t i = 0; ok && i < sorted.size(); i++) {
      ok = (Uint32)sorted[i] == i + 1;
    }
    if (ok && kind == ORDERED_INDEX_SCAN) ok = (pks == sorted);
    if (!ok) {
      printf("(expected the rows 1 to %u, got %u rows) ",
             lastFrom, (Uint32)pks.size());
      return -1;
    }
  }
  return 0;
}

static int
testTable(Ndb *ndb, const char *testName, const char *tableName,
          Uint32 lastFrom, Uint32 batch)
{
  const NdbDictionary::Table *tab =
      ndb->getDictionary()->getTable(tableName);
  if (tab == NULL) {
    printf("Test 3%s: FAILED (getTable %s: %s)\n", testName, tableName,
           ndb->getDictionary()->getNdbError().message);
    return -1;
  }
  int rc = 0;
  for (int kind = TABLE_SCAN; kind <= ORDERED_INDEX_SCAN; kind++) {
    printf("Test 3%s: %s, %u fragments, last row from pk %u, batch %u ... ",
           testName, scanKindText[kind], tab->getFragmentCount(), lastFrom,
           batch);
    std::vector<int> standard;
    std::vector<int> continous;
    if (runScan(ndb, tab, (ScanKind)kind, true, lastFrom, batch,
                &standard) != 0 ||
        checkRows(tab, (ScanKind)kind, lastFrom, standard) != 0) {
      printf("FAILED (standard scan)\n");
      rc = -1;
      continue;
    }
    if (runScan(ndb, tab, (ScanKind)kind, false, lastFrom, batch,
                &continous) != 0 ||
        checkRows(tab, (ScanKind)kind, lastFrom, continous) != 0) {
      printf("FAILED (continous scan)\n");
      rc = -1;
      continue;
    }
    V("%u rows ", (Uint32)standard.size());
    std::sort(standard.begin(), standard.end());
    std::sort(continous.begin(), continous.end());
    if (standard != continous) {
      printf("FAILED (standard scan %u rows, continous scan %u rows)\n",
             (Uint32)standard.size(), (Uint32)continous.size());
      rc = -1;
      continue;
    }
    printf("OK\n");
  }
  return rc;
}

static int
testLastRow(Ndb *ndb)
{
  int rc = 0;
  /* The last row in a batch scanned ahead, far into the fragment */
  if (testTable(ndb, "a", "scan_last_row_1", 150, 7) != 0) rc = -1;
  /* The last row in the first batch, before anything is scanned ahead */
  if (testTable(ndb, "b", "scan_last_row_1", 3, 7) != 0) rc = -1;
  /* The last row as the last row of a batch, and as the first of one */
  if (testTable(ndb, "c", "scan_last_row_1", 14, 7) != 0) rc = -1;
  if (testTable(ndb, "d", "scan_last_row_1", 15, 7) != 0) rc = -1;
  /* One row in each batch */
  if (testTable(ndb, "e", "scan_last_row_1", 20, 1) != 0) rc = -1;
  /* Several fragments, each ends at its own last row */
  if (testTable(ndb, "f", "scan_last_row_n", 1500, 7) != 0) rc = -1;
  if (testTable(ndb, "g", "scan_last_row_n", 1500, 64) != 0) rc = -1;
  /* All of them end in their first batch */
  if (testTable(ndb, "h", "scan_last_row_n", 1, 7) != 0) rc = -1;
  return rc;
}

int main(int argc, char **argv)
{
  const char *connectString = "localhost:1186";

  for (int i = 1; i < argc; i++) {
    if (strcmp(argv[i], "-c") == 0 && i + 1 < argc)
      connectString = argv[++i];
    else if (strcmp(argv[i], "-v") == 0 || strcmp(argv[i], "--verbose") == 0)
      verbose = true;
    else if (strcmp(argv[i], "-h") == 0 || strcmp(argv[i], "--help") == 0) {
      printf("Usage: %s -c <connect_string> [-v]\n", argv[0]);
      return 0;
    }
  }

  printf("=== testInterpreterBounds ===\n");
  printf("Connect: %s\n\n", connectString);

  /* MTR records stdout: only the verdict goes there */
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
      Ndb ndb(&clusterConn, TEST_DB);
      if (ndb.init() != 0) {
        fprintf(stderr, "Ndb::init failed: %s\n",
                ndb.getNdbError().message);
        exitCode = 1;
      } else {
        if (testNegativeMemoryOffsets(&ndb) != 0) exitCode = 1;
        if (testAppendAtColumnLimit(&ndb) != 0) exitCode = 1;
        if (testLastRow(&ndb) != 0) exitCode = 1;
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
