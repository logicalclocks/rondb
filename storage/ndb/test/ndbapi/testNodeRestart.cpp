/*
   Copyright (c) 2003, 2026, Oracle and/or its affiliates.
   Copyright (c) 2021, 2026, Hopsworks and/or its affiliates.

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

#include <BlockNumbers.h>
#include <NdbEnv.h>
#include <NdbHost.h>
#include <NdbSleep.h>
#include <ndb_rand.h>
#include <Bitmask.hpp>
#include <HugoTransactions.hpp>
#include <InputStream.hpp>
#include <NDBT.hpp>
#include <NDBT_Test.hpp>
#include <NdbConfig.hpp>
#include <NdbMgmd.hpp>
#include <NdbRestarter.hpp>
#include <NdbRestarts.hpp>
#include <RefConvert.hpp>
#include <UtilTransactions.hpp>
#include <Vector.hpp>
#include <algorithm>
#include <cstring>
#include <NdbAggregator.hpp>
#include <ndbapi/NdbAggregationCommon.hpp>
#include <signaldata/DbspjErr.hpp>
#include <signaldata/DumpStateOrd.hpp>
#include <signaldata/SchemaTrans.hpp>
#include "../../src/ndbapi/NdbInfo.hpp"
#include "../../src/ndbapi/NdbQueryBuilder.hpp"
#include "../../src/ndbapi/NdbQueryOperation.hpp"
#include <CteQueryUtil.hpp>
#include "../../src/ndbapi/NdbDictionaryImpl.hpp"
#include "mgmapi_debug.h"
#include "mgmapi_internal.h"
#include "my_sys.h"
#include "mysql/strings/m_ctype.h"
#include "util/ndb_barrier.h"
#include "util/require.h"

static int changeStartPartitionedTimeout(NDBT_Context *ctx, NDBT_Step *step) {
  int result = NDBT_FAILED;
  Config conf;
  NdbRestarter restarter;
  Uint32 startPartitionedTimeout =
      ctx->getProperty("STARTPARTITIONTIMEOUT", (Uint32)60000);
  Uint32 defaultValue = Uint32(~0);

  do {
    NdbMgmd mgmd;
    mgmd.use_tls(opt_tls_search_path, opt_mgm_tls);
    if (!mgmd.connect()) {
      g_err << "Failed to connect to ndb_mgmd." << endl;
      break;
    }
    if (!mgmd.get_config(conf)) {
      g_err << "Failed to get config from ndb_mgmd." << endl;
      break;
    }
    g_err << "Setting StartPartitionedTimeout to " << startPartitionedTimeout
          << endl;
    ConfigValues::Iterator iter(conf.m_configuration->m_config_values);
    for (int idx = 0; iter.openSection(CFG_SECTION_NODE, idx); idx++) {
      Uint32 oldValue = 0;
      if (iter.get(CFG_DB_START_PARTITION_TIMEOUT, oldValue)) {
        if (defaultValue == Uint32(~0)) {
          defaultValue = oldValue;
        } else if (oldValue != defaultValue) {
          g_err << "StartPartitionedTimeout is not consistent across data node"
                   "sections"
                << endl;
          break;
        }
      }
      iter.set(CFG_DB_START_PARTITION_TIMEOUT, startPartitionedTimeout);
      iter.closeSection();
    }
    /* Save old config value */
    ctx->setProperty("STARTPARTITIONTIMEOUT", Uint32(defaultValue));

    if (!mgmd.set_config(conf)) {
      g_err << "Failed to set config in ndb_mgmd." << endl;
      break;
    }
    g_err << "Restarting nodes to apply config change" << endl;
    NdbSleep_SecSleep(3);  // Give MGM server time to restart
    if (restarter.restartAll()) {
      g_err << "Failed to restart nodes." << endl;
      break;
    }
    if (restarter.waitClusterStarted(120) != 0) {
      g_err << "Failed waiting for nodes to start." << endl;
      break;
    }
    g_err << "Nodes restarted with StartPartitionedTimeout = "
          << startPartitionedTimeout << endl;
    result = NDBT_OK;
  } while (0);
  return result;
}

#define CHECK(b, m)                                                   \
  {                                                                   \
    int _xx = b;                                                      \
    if (!(_xx)) {                                                     \
      ndbout << "ERR: " << m << "   "                                 \
             << "File: " << __FILE__ << " (Line: " << __LINE__ << ")" \
             << "- " << _xx << endl;                                  \
      return NDBT_FAILED;                                             \
    }                                                                 \
  }

#define CHECK2(b)                                                         \
  if (!(b)) {                                                             \
    g_err << "ERR: " << step->getName() << " failed on line " << __LINE__ \
          << endl;                                                        \
    result = NDBT_FAILED;                                                 \
    break;                                                                \
  }

int runLoadTable(NDBT_Context *ctx, NDBT_Step *step) {
  int records = ctx->getNumRecords();
  HugoTransactions hugoTrans(*ctx->getTab());
  if (hugoTrans.loadTable(GETNDB(step), records) != 0) {
    return NDBT_FAILED;
  }
  g_err << "Latest GCI = " << hugoTrans.get_high_latest_gci() << endl;
  return NDBT_OK;
}

int runFillTable(NDBT_Context *ctx, NDBT_Step *step) {
  HugoTransactions hugoTrans(*ctx->getTab());
  if (hugoTrans.fillTable(GETNDB(step)) != 0) {
    return NDBT_FAILED;
  }
  g_err << "Latest GCI = " << hugoTrans.get_high_latest_gci() << endl;
  return NDBT_OK;
}

int runInsertUntilStopped(NDBT_Context *ctx, NDBT_Step *step) {
  int result = NDBT_OK;
  int records = ctx->getNumRecords();
  int i = 0;
  HugoTransactions hugoTrans(*ctx->getTab());
  while (ctx->isTestStopped() == false) {
    g_info << i << ": ";
    if (hugoTrans.loadTable(GETNDB(step), records) != 0) {
      return NDBT_FAILED;
    }
    i++;
  }
  return result;
}

int runClearTable(NDBT_Context *ctx, NDBT_Step *step) {
  int records = ctx->getNumRecords();

  UtilTransactions utilTrans(*ctx->getTab());
  if (utilTrans.clearTable(GETNDB(step), records) != 0) {
    return NDBT_FAILED;
  }
  g_err << "Latest GCI = " << utilTrans.get_high_latest_gci() << endl;
  return NDBT_OK;
}

int runClearTableUntilStopped(NDBT_Context *ctx, NDBT_Step *step) {
  int records = ctx->getNumRecords();
  int i = 0;

  UtilTransactions utilTrans(*ctx->getTab());
  while (ctx->isTestStopped() == false) {
    g_info << i << ": ";
    if (utilTrans.clearTable(GETNDB(step), records) != 0) {
      return NDBT_FAILED;
    }
    i++;
  }
  return NDBT_OK;
}

int runScanReadUntilStopped(NDBT_Context *ctx, NDBT_Step *step) {
  int result = NDBT_OK;
  int records = ctx->getNumRecords();
  int i = 0;
  HugoTransactions hugoTrans(*ctx->getTab());
  while (ctx->isTestStopped() == false) {
    g_info << i << ": ";
    if (hugoTrans.scanReadRecords(GETNDB(step), records) != 0) {
      return NDBT_FAILED;
    }
    i++;
  }
  return result;
}

int runPkReadUntilStopped(NDBT_Context *ctx, NDBT_Step *step) {
  int result = NDBT_OK;
  int records = ctx->getNumRecords();
  NdbOperation::LockMode lm = (NdbOperation::LockMode)ctx->getProperty(
      "ReadLockMode", (Uint32)NdbOperation::LM_Read);
  int i = 0;
  HugoTransactions hugoTrans(*ctx->getTab());
  while (ctx->isTestStopped() == false) {
    g_info << i << ": ";
    int rows = (rand() % records) + 1;
    int batch = (rand() % rows) + 1;
    if (hugoTrans.pkReadRecords(GETNDB(step), rows, batch, lm) != 0) {
      return NDBT_FAILED;
    }
    i++;
  }
  return result;
}

static int start_transaction_on_specific_place(
    Vector<HugoOperations *> op_array, Uint32 index, Ndb *pNdb, NodeId node_id,
    Uint32 instance_id) {
  if (op_array[index]->startTransaction(pNdb, node_id, instance_id) !=
      NDBT_OK) {
    return NDBT_FAILED;
  }
  NdbConnection *pCon = op_array[index]->getTransaction();
  Uint32 transNode = pCon->getConnectedNodeId();
  if (transNode == node_id) {
    return NDBT_OK;
  }
  op_array[index]->closeTransaction(pNdb);
  return NDBT_FAILED;
}

static void cleanup_op_array(Vector<HugoOperations *> &op_array, Ndb *pNdb,
                             int num_instances) {
  for (int instance_id = 0; instance_id < num_instances; instance_id++) {
    op_array[instance_id]->closeTransaction(pNdb);
  }
}

/**
 * This test case is about stress testing our TC failover code.
 * We always run this with a special config with 4 data nodes
 * where node 2 has more transaction records than node 1 and
 * node 3. Node 4 has 4 TC instances and has more operation
 * records than node 1 and node 3.
 *
 * So in order to test we fill up all transaction records with
 * small transactions in node 2 and instance 1. This is done
 * by runManyTransactions.
 *
 * We also fill up all operation records in instance 1 through
 * 4. This is done by runLargeTransactions since we execute
 * this by fairly large transactions, few transactions enough to
 * be able to handle all transactions, but too many operations to
 * handle. This will ensure that each TC failover step will make
 * progress.
 *
 * We don't commit the transactions, instead we crash the node
 * 2 and 4 (we do this by a special error insert that crashes
 * node 4 when node 2 fails. This ensures that both the nodes
 * have to handle TC failover in the same failover batch. This
 * is important to ensure that we also test the failed node
 * queue handling in DBTC.
 */
int run_multiTCtakeover(NDBT_Context *ctx, NDBT_Step *step) {
  int records = ctx->getNumRecords();
  HugoTransactions hugoTrans(*ctx->getTab());
  if (hugoTrans.loadTable(GETNDB(step), records, 12) != 0) {
    ndbout << "Failed to load table for multiTC takeover test" << endl;
    return NDBT_FAILED;
  }
  ctx->setProperty("runLargeDone", (Uint32)0);
  ctx->setProperty("restartsDone", (Uint32)0);
  return NDBT_OK;
}

int runLargeTransactions(NDBT_Context *ctx, NDBT_Step *step) {
  int multiop = 50;
  int trans_per_instance = 10;
  int num_instances = 4;
  int op_instances = num_instances * trans_per_instance;
  Vector<HugoOperations *> op_array;
  int records = ctx->getNumRecords();
  Ndb *pNdb = GETNDB(step);

  for (int i = 0; i < op_instances; i++) {
    op_array.push_back(new HugoOperations(*ctx->getTab()));
    if (op_array[i] == NULL) {
      ndbout << "Failed to allocate HugoOperations instance " << i << endl;
      cleanup_op_array(op_array, pNdb, i);
      return NDBT_FAILED;
    }
  }

  for (int instance_id = 1; instance_id <= num_instances; instance_id++) {
    for (int i = 0; i < trans_per_instance; i++) {
      Uint32 index = (instance_id - 1) * trans_per_instance + i;
      if (start_transaction_on_specific_place(op_array, index, pNdb,
                                              4, /* node id */
                                              instance_id) != NDBT_OK) {
        ndbout << "Failed to start transaction, index = " << index << endl;
        cleanup_op_array(op_array, pNdb, op_instances);
        return NDBT_FAILED;
      }
      for (int j = 0; j < multiop; j++) {
        int record_no = records + (index * multiop) + j;
        if (op_array[index]->pkInsertRecord(pNdb, record_no, 1, rand())) {
          ndbout << "Failed to insert record number = " << record_no << endl;
          cleanup_op_array(op_array, pNdb, op_instances);
          return NDBT_FAILED;
        }
      }
      if (op_array[index]->execute_NoCommit(pNdb) != 0) {
        ndbout << "Failed to execute no commit, index = " << index << endl;
        cleanup_op_array(op_array, pNdb, op_instances);
        return NDBT_FAILED;
      }
    }
  }
  /**
   * Wait until all preparations are complete until we restart node 4 that
   * holds those transactions.
   */
  ndbout << "runLargeTransactions prepare done" << endl;
  ctx->setProperty("runLargeDone", (Uint32)1);
  while (ctx->getProperty("restartsDone", (Uint32)0) != 1) {
    ndbout << "Waiting for restarts to complete" << endl;
    NdbSleep_SecSleep(10);
  }
  cleanup_op_array(op_array, pNdb, op_instances);
  return NDBT_OK;
}

int runManyTransactions(NDBT_Context *ctx, NDBT_Step *step) {
  NdbRestarter restarter;
  int multi_trans = 400;
  int result = NDBT_OK;
  int records = ctx->getNumRecords();
  Ndb *pNdb = GETNDB(step);
  Vector<HugoOperations *> op_array;

  if (restarter.getNumDbNodes() != 4) {
    ndbout << "Need to have exactly 4 DB nodes for this test" << endl;
    ctx->stopTest();
    return NDBT_FAILED;
  }

  for (int i = 0; i < multi_trans; i++) {
    op_array.push_back(new HugoOperations(*ctx->getTab()));
    if (op_array[i] == NULL) {
      ndbout << "Failed to allocate HugoOperations instance " << i << endl;
      cleanup_op_array(op_array, pNdb, i);
      return NDBT_FAILED;
    }
  }
  for (int i = 0; i < multi_trans; i++) {
    if (start_transaction_on_specific_place(op_array, i, pNdb, 2, /* node id */
                                            1) != NDBT_OK) {
      ndbout << "Failed to start transaction, i = " << i << endl;
      cleanup_op_array(op_array, pNdb, multi_trans);
      return NDBT_FAILED;
    }
    int record_no = records + (50 * 4 * 10) + i;
    if (op_array[i]->pkInsertRecord(pNdb, record_no, 1, rand())) {
      ndbout << "Failed to insert record no = " << record_no << endl;
      cleanup_op_array(op_array, pNdb, multi_trans);
      return NDBT_FAILED;
    }
    if (op_array[i]->execute_NoCommit(pNdb) != 0) {
      ndbout << "Failed to execute transaction " << i << endl;
      cleanup_op_array(op_array, pNdb, multi_trans);
      return NDBT_FAILED;
    }
  }

  /**
   * Wait until all preparations are complete until we restart node 2 that
   * holds those transactions.
   */
  ndbout << "Run many transactions done" << endl;
  while (ctx->getProperty("runLargeDone", (Uint32)0) != 1) {
    NdbSleep_SecSleep(1);
  }
  /**
   * We ensure that node 2 and 4 fail together by inserting
   * error number 941 that fails in PREP_FAILREQ handling
   */
  if (restarter.insertErrorInNode(4, 941)) {
    ndbout << "Failed to insert error 941" << endl;
    result = NDBT_FAILED;
    goto end;
  }
  ndbout << "Restart node "
         << "2" << endl;
  if (restarter.restartOneDbNode(2, false, false, true) != 0) {
    g_err << "Failed to restart Node 2" << endl;
    result = NDBT_FAILED;
    goto end;
  }
  ndbout << "Wait for node 2 and 4 to restart" << endl;
  if (restarter.waitClusterStarted() != 0) {
    g_err << "Cluster failed to start" << endl;
    result = NDBT_FAILED;
    goto end;
  }
  CHK_NDB_READY(pNdb);
  ndbout << "Cluster restarted" << endl;
end:
  ctx->setProperty("restartsDone", (Uint32)1);
  cleanup_op_array(op_array, pNdb, multi_trans);
  return result;
}

int runPkUpdateUntilStopped(NDBT_Context *ctx, NDBT_Step *step) {
  int result = NDBT_OK;
  int records = ctx->getNumRecords();
  int multiop = ctx->getProperty("MULTI_OP", 1);
  int slowdown = ctx->getProperty("SLOWDOWN", Uint32(0));
  Ndb *pNdb = GETNDB(step);
  int i = 0;

  HugoOperations hugoOps(*ctx->getTab());
  while (ctx->isTestStopped() == false) {
    g_info << i << ": ";
    int batch = (rand() % records) + 1;
    int row = rand() % records;

    if (batch > 25) batch = 25;

    if (row + batch > records) batch = records - row;

    if (hugoOps.startTransaction(pNdb) != 0) goto err;

    if (hugoOps.pkUpdateRecord(pNdb, row, batch, rand()) != 0) goto err;

    for (int j = 1; j < multiop; j++) {
      if (hugoOps.execute_NoCommit(pNdb) != 0) goto err;

      if (hugoOps.pkUpdateRecord(pNdb, row, batch, rand()) != 0) goto err;
    }

    if (hugoOps.execute_Commit(pNdb) != 0) goto err;

    hugoOps.closeTransaction(pNdb);

    continue;

  err:
    NdbConnection *pCon = hugoOps.getTransaction();
    if (pCon == 0) continue;
    NdbError error = pCon->getNdbError();
    hugoOps.closeTransaction(pNdb);
    if (error.status == NdbError::TemporaryError) {
      NdbSleep_MilliSleep(50);
      continue;
    }
    return NDBT_FAILED;

    i++;
    if (slowdown > 0 && (i % 100 == 0)) {
      /* Slow down a bit to avoid overloading REDO logs */
      NdbSleep_MilliSleep(10);
    }
  }
  return result;
}

int runPkReadPkUpdateUntilStopped(NDBT_Context *ctx, NDBT_Step *step) {
  int records = ctx->getNumRecords();
  Ndb *pNdb = GETNDB(step);
  int i = 0;
  HugoOperations hugoOps(*ctx->getTab());
  while (ctx->isTestStopped() == false) {
    g_info << i++ << ": ";
    int rows = (rand() % records) + 1;
    int batch = (rand() % rows) + 1;
    int row = (records - rows) ? rand() % (records - rows) : 0;

    int j, k;
    for (j = 0; j < rows; j += batch) {
      k = batch;
      if (j + k > rows) k = rows - j;

      if (hugoOps.startTransaction(pNdb) != 0) goto err;

      if (hugoOps.pkReadRecord(pNdb, row + j, k, NdbOperation::LM_Exclusive) !=
          0)
        goto err;

      if (hugoOps.execute_NoCommit(pNdb) != 0) goto err;

      if (hugoOps.pkUpdateRecord(pNdb, row + j, k, rand()) != 0) goto err;

      if (hugoOps.execute_Commit(pNdb) != 0) goto err;

      if (hugoOps.closeTransaction(pNdb) != 0) return NDBT_FAILED;
    }

    continue;
  err:
    NdbConnection *pCon = hugoOps.getTransaction();
    if (pCon == 0) continue;
    NdbError error = pCon->getNdbError();
    hugoOps.closeTransaction(pNdb);
    if (error.status == NdbError::TemporaryError) {
      NdbSleep_MilliSleep(50);
      continue;
    }
    return NDBT_FAILED;
  }
  return NDBT_OK;
}

int runPkReadPkUpdatePkUnlockUntilStopped(NDBT_Context *ctx, NDBT_Step *step) {
  int records = ctx->getNumRecords();
  Ndb *pNdb = GETNDB(step);
  int i = 0;
  HugoOperations hugoOps(*ctx->getTab());
  while (ctx->isTestStopped() == false) {
    g_info << i++ << ": ";
    int rows = (rand() % records) + 1;
    int batch = (rand() % rows) + 1;
    int row = (records - rows) ? rand() % (records - rows) : 0;

    int j, k;
    for (j = 0; j < rows; j += batch) {
      k = batch;
      if (j + k > rows) k = rows - j;

      Vector<const NdbLockHandle *> lockHandles;

      if (hugoOps.startTransaction(pNdb) != 0) goto err;

      if (hugoOps.pkReadRecordLockHandle(pNdb, lockHandles, row + j, k,
                                         NdbOperation::LM_Exclusive) != 0)
        goto err;

      if (hugoOps.execute_NoCommit(pNdb) != 0) goto err;

      if (hugoOps.pkUpdateRecord(pNdb, row + j, k, rand()) != 0) goto err;

      if (hugoOps.execute_NoCommit(pNdb) != 0) goto err;

      if (hugoOps.pkUnlockRecord(pNdb, lockHandles) != 0) goto err;

      if (hugoOps.execute_Commit(pNdb) != 0) goto err;

      if (hugoOps.closeTransaction(pNdb) != 0) return NDBT_FAILED;
    }

    continue;
  err:
    NdbConnection *pCon = hugoOps.getTransaction();
    if (pCon == 0) continue;
    NdbError error = pCon->getNdbError();
    hugoOps.closeTransaction(pNdb);
    if (error.status == NdbError::TemporaryError) {
      NdbSleep_MilliSleep(50);
      continue;
    }
    return NDBT_FAILED;
  }
  return NDBT_OK;
}

int runDeleteInsertUntilStopped(NDBT_Context *ctx, NDBT_Step *step) {
  int result = NDBT_OK;
  int records = ctx->getNumRecords();
  int i = 0;
  HugoTransactions hugoTrans(*ctx->getTab());
  UtilTransactions utilTrans(*ctx->getTab());
  while (ctx->isTestStopped() == false) {
    g_info << i << ": ";
    if (utilTrans.clearTable(GETNDB(step), records) != 0) {
      result = NDBT_FAILED;
      break;
    }
    if (hugoTrans.loadTable(GETNDB(step), records, 50000) != 0) {
      result = NDBT_FAILED;
      break;
    }
    i++;
  }

  return result;
}

int runScanUpdateUntilStopped(NDBT_Context *ctx, NDBT_Step *step) {
  int result = NDBT_OK;
  int records = ctx->getNumRecords();
  int parallelism = ctx->getProperty("Parallelism", 1);
  int abort = ctx->getProperty("AbortProb", (Uint32)0);
  int check = ctx->getProperty("ScanUpdateNoRowCountCheck", (Uint32)0);
  int retry_max = ctx->getProperty("RetryMax", Uint32(100));
  int slowdown = ctx->getProperty("SLOWDOWN", Uint32(0));

  if (check) records = 0;

  int i = 0;
  HugoTransactions hugoTrans(*ctx->getTab());
  ndbout_c("Set RetryMax to %u", retry_max);
  hugoTrans.setRetryMax(retry_max);
  while (ctx->isTestStopped() == false) {
    g_info << i << ": ";
    if (hugoTrans.scanUpdateRecords(GETNDB(step), records, abort,
                                    parallelism) == NDBT_FAILED) {
      return NDBT_FAILED;
    }
    i++;
    if (slowdown > 0) {
      /* Slow down a bit to avoid overloading REDO logs */
      NdbSleep_MilliSleep(20);
    }
  }
  return result;
}

int runScanReadVerify(NDBT_Context *ctx, NDBT_Step *step) {
  int records = ctx->getNumRecords();
  HugoTransactions hugoTrans(*ctx->getTab());

  if (hugoTrans.scanReadRecords(GETNDB(step), records, 0, 64) != 0) {
    return NDBT_FAILED;
  }
  return NDBT_OK;
}

int runRestarter(NDBT_Context *ctx, NDBT_Step *step) {
  int result = NDBT_OK;
  int loops = ctx->getNumLoops();
  int sync_threads = ctx->getProperty("SyncThreads", (unsigned)0);
  int sleep0 = ctx->getProperty("Sleep0", (unsigned)0);
  int sleep1 = ctx->getProperty("Sleep1", (unsigned)0);
  int randnode = ctx->getProperty("RandNode", (unsigned)0);
  /* Set again on each restarted node, since a restart loses them */
  const bool nrKeyDebug = ctx->getProperty("NrKeyDebug", (unsigned)0) != 0;
  const bool hugoRowCheck =
      ctx->getProperty("HugoRowCheck", (unsigned)0) != 0;
  const int restartErrorInsert =
      ctx->getProperty("RestartErrorInsert", (unsigned)0);
  NdbRestarter restarter;
  int i = 0;
  int lastId = 0;

  if (restarter.getNumDbNodes() < 2) {
    ctx->stopTest();
    return NDBT_OK;
  }

  if (restarter.waitClusterStarted() != 0) {
    g_err << "Cluster failed to start" << endl;
    return NDBT_FAILED;
  }

  loops *= (restarter.getNumDbNodes() > 2 ? 2 : restarter.getNumDbNodes());
  if (loops < restarter.getNumDbNodes()) loops = restarter.getNumDbNodes();

  while (i < loops && result != NDBT_FAILED && !ctx->isTestStopped()) {
    int id = lastId % restarter.getNumDbNodes();
    if (randnode == 1) {
      id = rand() % restarter.getNumDbNodes();
    }
    int nodeId = restarter.getDbNodeId(id);
    ndbout << "Restart node " << nodeId << endl;
    if (restarter.restartOneDbNode(nodeId, false, true, true) != 0) {
      g_err << "Failed to restartNextDbNode" << endl;
      result = NDBT_FAILED;
      break;
    }

    if (restarter.waitNodesNoStart(&nodeId, 1)) {
      g_err << "Failed to waitNodesNoStart" << endl;
      result = NDBT_FAILED;
      break;
    }

    if (nrKeyDebug) {
      const int dump[] = {DumpStateOrd::LqhNrKeyDebug, 1};
      if (restarter.dumpStateOneNode(nodeId, dump, 2)) {
        g_err << "Failed to turn on NR key debug in node " << nodeId << endl;
        result = NDBT_FAILED;
        break;
      }
    }

    if (hugoRowCheck) {
      /* Before the node restores and copies its rows */
      const int dump[] = {DumpStateOrd::TupHugoRowCheck,
                          (int)ctx->getTab()->getTableId()};
      if (restarter.dumpStateOneNode(nodeId, dump, 2)) {
        g_err << "Failed to turn on the Hugo row check in node " << nodeId
              << endl;
        result = NDBT_FAILED;
        break;
      }
    }

    if (restartErrorInsert != 0 &&
        restarter.insertErrorInNode(nodeId, restartErrorInsert)) {
      g_err << "Failed to insert error " << restartErrorInsert << " in node "
            << nodeId << endl;
      result = NDBT_FAILED;
      break;
    }

    if (sleep1) NdbSleep_MilliSleep(sleep1);

    if (restarter.startNodes(&nodeId, 1)) {
      g_err << "Failed to start node" << endl;
      result = NDBT_FAILED;
      break;
    }

    if (restarter.waitClusterStarted() != 0) {
      g_err << "Cluster failed to start" << endl;
      result = NDBT_FAILED;
      break;
    }

    if (sleep0) NdbSleep_MilliSleep(sleep0);

    ctx->sync_up_and_wait("PauseThreads", sync_threads);

    lastId++;
    i++;
  }

  ctx->stopTest();

  return result;
}

int runCheckAllNodesStarted(NDBT_Context *ctx, NDBT_Step *step) {
  NdbRestarter restarter;

  if (restarter.waitClusterStarted(1) != 0) {
    g_err << "All nodes was not started " << endl;
    return NDBT_FAILED;
  }

  return NDBT_OK;
}

/* runNamedRestartTest()
   This will call into a test-specific function in NdbRestarts.cpp based on
   the name of the test case.
*/
int runNamedRestartTest(NDBT_Context *ctx, NDBT_Step *step) {
  int result = NDBT_OK;
  int loops = ctx->getNumLoops();
  NDBT_TestCase *pCase = ctx->getCase();
  NdbRestarts restarts;
  int i = 0;
  int timeout = 480;

  while (i < loops && result != NDBT_FAILED && !ctx->isTestStopped()) {
    int safety = 0;
    if (i > 0) safety = 15;

    if (ctx->closeToTimeout(safety)) break;

    if (restarts.executeRestart(ctx, pCase->getName(), timeout, safety) != 0) {
      g_err << "Failed to executeRestart(" << pCase->getName() << ")" << endl;
      result = NDBT_FAILED;
      break;
    }
    i++;
  }
  ctx->stopTest();
  return result;
}

int runDirtyRead(NDBT_Context *ctx, NDBT_Step *step) {
  int result = NDBT_OK;
  int loops = ctx->getNumLoops();
  int records = ctx->getNumRecords();
  NdbRestarter restarter;
  HugoOperations hugoOps(*ctx->getTab());
  Ndb *pNdb = GETNDB(step);

  int i = 0;
  while (i < loops && result != NDBT_FAILED && !ctx->isTestStopped()) {
    g_info << i << ": ";

    int id = i % restarter.getNumDbNodes();
    int nodeId = restarter.getDbNodeId(id);
    ndbout << "Restart node " << nodeId << endl;
    restarter.insertErrorInNode(nodeId, 5041);
    restarter.insertErrorInAllNodes(8048 + (i & 1));

    for (int j = 0; j < records; j++) {
      if (hugoOps.startTransaction(pNdb) != 0) return NDBT_FAILED;

      if (hugoOps.pkReadRecord(pNdb, j, 1, NdbOperation::LM_CommittedRead) != 0)
        goto err;

      int res;
      if ((res = hugoOps.execute_Commit(pNdb)) == 4119) goto done;

      if (res != 0) goto err;

      if (hugoOps.closeTransaction(pNdb) != 0) return NDBT_FAILED;
    }
  done:
    if (hugoOps.closeTransaction(pNdb) != 0) return NDBT_FAILED;

    i++;
    restarter.waitClusterStarted(60);
    CHK_NDB_READY(pNdb);
  }
  CHECK(restarter.insertErrorInAllNodes(0) == 0, "Failed to clear insertError");
  return result;
err:
  hugoOps.closeTransaction(pNdb);
  return NDBT_FAILED;
}

int runLateCommit(NDBT_Context *ctx, NDBT_Step *step) {
  int result = NDBT_OK;
  int loops = ctx->getNumLoops();
  NdbRestarter restarter;
  HugoOperations hugoOps(*ctx->getTab());
  Ndb *pNdb = GETNDB(step);

  int i = 0;
  while (i < loops && result != NDBT_FAILED && !ctx->isTestStopped()) {
    g_info << i << ": ";

    if (hugoOps.startTransaction(pNdb) != 0) return NDBT_FAILED;

    if (hugoOps.pkUpdateRecord(pNdb, 1, 128) != 0) return NDBT_FAILED;

    if (hugoOps.execute_NoCommit(pNdb) != 0) return NDBT_FAILED;

    Uint32 transNode = hugoOps.getTransaction()->getConnectedNodeId();
    int id = i % restarter.getNumDbNodes();
    int nodeId;
    while ((nodeId = restarter.getDbNodeId(id)) == (int)transNode)
      id = (id + 1) % restarter.getNumDbNodes();

    ndbout << "Restart node " << nodeId << endl;

    restarter.restartOneDbNode(nodeId,
                               /** initial */ false,
                               /** nostart */ true,
                               /** abort   */ true);

    restarter.waitNodesNoStart(&nodeId, 1);

    int res;
    if (i & 1)
      res = hugoOps.execute_Commit(pNdb);
    else
      res = hugoOps.execute_Rollback(pNdb);

    ndbout_c("res= %d", res);

    hugoOps.closeTransaction(pNdb);

    restarter.startNodes(&nodeId, 1);
    restarter.waitNodesStarted(&nodeId, 1);

    if (i & 1) {
      if (res != 286) return NDBT_FAILED;
    } else {
      if (res != 0) return NDBT_FAILED;
    }
    i++;
  }

  return NDBT_OK;
}

int runBug15587(NDBT_Context *ctx, NDBT_Step *step) {
  NdbRestarter restarter;

  Uint32 tableId = ctx->getTab()->getTableId();
  int dump[2] = {DumpStateOrd::LqhErrorInsert5042, 0};
  dump[1] = tableId;

  int nodeId = restarter.getDbNodeId(1);

  ndbout << "Restart node " << nodeId << endl;

  if (restarter.restartOneDbNode(nodeId,
                                 /** initial */ false,
                                 /** nostart */ true,
                                 /** abort   */ true))
    return NDBT_FAILED;

  if (restarter.waitNodesNoStart(&nodeId, 1)) return NDBT_FAILED;

  int val2[] = {DumpStateOrd::CmvmiSetRestartOnErrorInsert, 1};

  if (restarter.dumpStateOneNode(nodeId, val2, 2)) return NDBT_FAILED;

  if (restarter.dumpStateOneNode(nodeId, dump, 2)) return NDBT_FAILED;

  if (restarter.startNodes(&nodeId, 1)) return NDBT_FAILED;

  restarter.waitNodesStartPhase(&nodeId, 1, 3);

  if (restarter.waitNodesNoStart(&nodeId, 1)) return NDBT_FAILED;

  if (restarter.dumpStateOneNode(nodeId, val2, 1)) return NDBT_FAILED;

  if (restarter.startNodes(&nodeId, 1)) return NDBT_FAILED;

  if (restarter.waitNodesStarted(&nodeId, 1)) return NDBT_FAILED;

  ctx->stopTest();
  return NDBT_OK;
}

#define NO_NODE_GROUP int(-1)

static int numNodeGroups;
static int numNoNodeGroups;
static int nodeGroup[MAX_NDB_NODE_GROUPS];
static int nodeGroupIds[MAX_NDB_NODE_GROUPS];

void getNodeGroups(NdbRestarter &restarter) {
  Uint32 nextFreeNodeGroup = 0;

  numNoNodeGroups = 0;
  for (Uint32 i = 0; i < MAX_NDB_NODE_GROUPS; i++) {
    nodeGroup[i] = NO_NODE_GROUP;
    nodeGroupIds[i] = NO_NODE_GROUP;
  }

  int numDbNodes = restarter.getNumDbNodes();
  for (int i = 0; i < numDbNodes; i++) {
    int nodeId = restarter.getDbNodeId(i);
    int nodeGroupId = restarter.getNodeGroup(nodeId);
    ndbout_c("nodeId: %d", nodeId);
    require(nodeId != -1);
    ndbout_c("nodeGroupId: %d", nodeGroupId);
    require(nodeGroupId != -1);
    nodeGroup[nodeId] = nodeGroupId;
    if (nodeGroupId == NDBT_NO_NODE_GROUP_ID) {
      numNoNodeGroups++;
    } else {
      bool found = false;
      for (Uint32 i = 0; i < nextFreeNodeGroup; i++) {
        if (nodeGroupIds[i] == nodeGroupId) {
          found = true;
          break;
        }
      }
      if (!found) {
        nodeGroupIds[nextFreeNodeGroup++] = nodeGroupId;
      }
    }
  }
  numNodeGroups = nextFreeNodeGroup;
}

void crash_nodes_together(NdbRestarter &restarter, int *dead_nodes,
                          int num_dead_nodes) {
  /**
   * This method ensures that all nodes sent in the dead_nodes
   * array will die at the same time. We accomplish this by
   * first inserting ERROR_INSERT code 1006. This code will
   * perform a CRASH_INSERTION if NODE_FAILREP is received
   * when this error insert is set.
   *
   * Next we fail all nodes with a forced graceful shutdown.
   * As soon as one node fails the other nodes will also fail
   * at the same time due to the error insert.
   */
  for (int i = 0; i < num_dead_nodes; i++) {
    int nodeId = dead_nodes[i];
    ndbout_c("Kill node %d", nodeId);
    restarter.insertErrorInNode(nodeId, 1006);
  }
  restarter.restartNodes(dead_nodes, num_dead_nodes,
                         NdbRestarter::NRRF_NOSTART | NdbRestarter::NRRF_FORCE);
  restarter.waitNodesNoStart(dead_nodes, num_dead_nodes);
}

int getFirstNodeInNodeGroup(NdbRestarter &restarter, int nodeGroupRequested) {
  require(nodeGroupRequested < MAX_NDB_NODE_GROUPS ||
          nodeGroupRequested == NO_NODE_GROUP);
  int numDbNodes = restarter.getNumDbNodes();
  for (int i = 0; i < numDbNodes; i++) {
    int nodeId = restarter.getDbNodeId(i);
    require(nodeId != -1);
    int nodeGroupId = nodeGroup[nodeId];
    require(nodeGroupId != NO_NODE_GROUP);
    if (nodeGroupRequested != NO_NODE_GROUP &&
        nodeGroupId != nodeGroupRequested)
      continue;
    if (nodeGroupId != NDBT_NO_NODE_GROUP_ID) {
      return nodeId;
    }
  }
  require(false);
  return 0;
}

int getNextNodeInNodeGroup(NdbRestarter &restarter, int prev_node_id,
                           int nodeGroupRequested) {
  require(nodeGroupRequested < MAX_NDB_NODE_GROUPS);
  int numDbNodes = restarter.getNumDbNodes();
  require(prev_node_id != 0);
  bool found = false;
  for (int i = 0; i < numDbNodes; i++) {
    int nodeId = restarter.getDbNodeId(i);
    require(nodeId != -1);
    int nodeGroupId = nodeGroup[nodeId];
    require(nodeGroupId != NO_NODE_GROUP);
    if (nodeGroupId == NDBT_NO_NODE_GROUP_ID) continue;
    if (nodeGroupRequested != NO_NODE_GROUP &&
        nodeGroupId != nodeGroupRequested)
      continue;
    if (found) return nodeId;
    if (nodeId == prev_node_id) found = true;
  }
  return 0;
}

void crash_first_node_group(NdbRestarter &restarter, int *dead_nodes,
                            int &num_dead_nodes) {
  num_dead_nodes = 0;
  int node_id = getFirstNodeInNodeGroup(restarter, NO_NODE_GROUP);
  int first_node_group = restarter.getNodeGroup(node_id);
  dead_nodes[num_dead_nodes] = node_id;
  num_dead_nodes++;
  while ((node_id = getNextNodeInNodeGroup(restarter, node_id,
                                           first_node_group)) != 0) {
    dead_nodes[num_dead_nodes] = node_id;
    num_dead_nodes++;
  }
  crash_nodes_together(restarter, dead_nodes, num_dead_nodes);
}

/**
 * Crash one node per node group, index specifies which one
 * to crash in each node. This makes it possible to call this
 * multiple times with different index to ensure that we kill
 * one node per node group at a time until we're out of nodes
 * in the node group(s).
 */
void crash_one_node_per_node_group(NdbRestarter &restarter, int *dead_nodes,
                                   int &num_dead_nodes, int index) {
  int local_dead_nodes[ABS_MAX_NDB_NODES];
  int num_local_dead_nodes = 0;

  for (int i = 0; i < numNodeGroups; i++) {
    int node_id = getFirstNodeInNodeGroup(restarter, nodeGroupIds[i]);
    int loop_count = 0;
    do {
      if (index == loop_count) {
        dead_nodes[num_dead_nodes++] = node_id;
        local_dead_nodes[num_local_dead_nodes++] = node_id;
        break;
      }
      node_id = getNextNodeInNodeGroup(restarter, node_id, nodeGroupIds[i]);
      loop_count++;
    } while (1);
  }
  crash_nodes_together(restarter, &local_dead_nodes[0], num_local_dead_nodes);
}

void crash_x_nodes_per_node_group(NdbRestarter &restarter, int *dead_nodes,
                                  int &num_dead_nodes,
                                  int crash_node_count_per_ng) {
  num_dead_nodes = 0;
  for (int i = 0; i < numNodeGroups; i++) {
    int node_id = getFirstNodeInNodeGroup(restarter, nodeGroupIds[i]);
    for (int j = 0; j < crash_node_count_per_ng; j++) {
      dead_nodes[num_dead_nodes++] = node_id;
      node_id = getNextNodeInNodeGroup(restarter, node_id, nodeGroupIds[i]);
    }
  }
  crash_nodes_together(restarter, dead_nodes, num_dead_nodes);
}

void crash_all_except_one_plus_one_nodegroup_untouched(NdbRestarter &restarter,
                                                       int *dead_nodes,
                                                       int &num_dead_nodes,
                                                       int num_replicas) {
  num_dead_nodes = 0;
  int node_group_to_not_crash = 0;
  for (int i = 0; i < numNodeGroups; i++) {
    if (i == node_group_to_not_crash) continue;  // Skip first node group
    int j = 0;
    int node_id = getFirstNodeInNodeGroup(restarter, nodeGroupIds[i]);
    do {
      j++;
      dead_nodes[num_dead_nodes++] = node_id;
      node_id = getNextNodeInNodeGroup(restarter, node_id, nodeGroupIds[i]);
    } while (j < (num_replicas - 1));
  }
  crash_nodes_together(restarter, dead_nodes, num_dead_nodes);
}

void prepare_all_nodes_for_death(NdbRestarter &restarter) {
  int numDbNodes = restarter.getNumDbNodes();
  for (int i = 0; i < numDbNodes; i++) {
    int nodeId = restarter.getDbNodeId(i);
    restarter.insertErrorInNode(nodeId, 944);
  }
}

void set_all_dead(NdbRestarter &restarter, int *dead_nodes,
                  int &num_dead_nodes) {
  int numDbNodes = restarter.getNumDbNodes();
  for (int i = 0; i < numDbNodes; i++) {
    int nodeId = restarter.getDbNodeId(i);
    dead_nodes[i] = nodeId;
  }
  num_dead_nodes = numDbNodes;
}

int runMultiCrashTest(NDBT_Context *ctx, NDBT_Step *step) {
  NdbRestarter restarter;
  int numDbNodes = restarter.getNumDbNodes();
  getNodeGroups(restarter);
  int num_replicas = (numDbNodes - numNoNodeGroups) / numNodeGroups;
  int dead_nodes[ABS_MAX_NDB_NODES];
  int num_dead_nodes = 0;

  ndbout_c(
      "numDbNodes: %d, numNoNodeGroups: %d, numNodeGroups: %d, num_replicas: "
      "%d",
      numDbNodes, numNoNodeGroups, numNodeGroups, num_replicas);

  Uint32 expect_0 = (numDbNodes - numNoNodeGroups) % numNodeGroups;
  require(expect_0 == 0);
  require(num_replicas > 0);
  require(num_replicas <= 4);

  /**
   * We start by verifying that we never survive a complete node
   * group failure.
   */
  ndbout_c("Crash first node group");
  prepare_all_nodes_for_death(restarter);
  crash_first_node_group(restarter, dead_nodes, num_dead_nodes);
  set_all_dead(restarter, dead_nodes, num_dead_nodes);
  if (!restarter.checkClusterState(dead_nodes, num_dead_nodes)) {
    return NDBT_FAILED;
  }
  if (restarter.startAll() != 0) return NDBT_FAILED;
  if (restarter.waitClusterStarted()) return NDBT_FAILED;

  num_dead_nodes = 0;
  if (num_replicas == 1) return NDBT_OK;
  /**
   * With 2 replicas we expect to survive all types of crashes
   * that don't crash two nodes in the same node group.
   *
   * We test the obvious case of surviving one node failure in
   * each node group.
   *
   * Next we verify that crashing one more node per node group
   * crashes the entire cluster.
   *
   * With 3 replicas we expect to survive all crashes with
   * at most 1 crash per node group. We also expect to
   * survive all crashes of at most 2 crashes per node
   * group AND one node group with no crashes. We also
   * expect to survive crashes where half of the nodes
   * crash.
   *
   * With 4 nodes we also expect to survive 2 crashes
   * in a node group.
   *
   * We start by verifying that we survive one node at
   * at a time per node group to crash until we shut
   * down the 3rd replica in each node group when we
   * expect a complete failure.
   *
   * Next we verify that we don't survive a failure of
   * 2 replicas in each node group if there are 3
   * replicas, for 4 replicas we expect to survive.
   *
   * Finally we verify that we can survive a failure of
   * all replicas except one when the first node group
   * survives completely.
   */

  num_dead_nodes = 0;
  for (int i = 1; i <= num_replicas; i++) {
    ndbout_c("Crash one node per group, index: %d", i - 1);
    if (i == num_replicas) {
      prepare_all_nodes_for_death(restarter);
    }
    crash_one_node_per_node_group(restarter, dead_nodes, num_dead_nodes, i - 1);
    if (i == num_replicas) {
      set_all_dead(restarter, dead_nodes, num_dead_nodes);
    }
    if (!restarter.checkClusterState(dead_nodes, num_dead_nodes)) {
      return NDBT_FAILED;
    }
    NdbSleep_SecSleep(2);
  }

  if (restarter.startNodes(dead_nodes, num_dead_nodes) != 0) return NDBT_FAILED;
  if (restarter.waitClusterStarted()) return NDBT_FAILED;

  if (num_replicas == 2) return NDBT_OK;

  ndbout_c("Crash two nodes per node group");
  if (num_replicas == 3) {
    // Inject error 644 in all nodes. It will eventually hit in one node
    // in Qmgr::stateArbitCrash.
    prepare_all_nodes_for_death(restarter);
    int val[] = {DumpStateOrd::CmvmiSetRestartOnErrorInsert, 1};
    if (restarter.dumpStateAllNodes(val, 2)) {
      return NDBT_FAILED;
    }
  }
  /*
   * Restart 2 nodes in nostart mode via error insert 1006, in a 3 replica
   * configuration 3rd node will eventually crash as well. In a 4 replica
   * configuration remaining nodes will survive.
   */
  crash_x_nodes_per_node_group(restarter, dead_nodes, num_dead_nodes, 2);
  if (num_replicas == 3) {
    set_all_dead(restarter, dead_nodes, num_dead_nodes);
  }
  if (!restarter.checkClusterState(dead_nodes, num_dead_nodes)) {
    return NDBT_FAILED;
  }

  if (num_replicas == 3) {
    /*
     * In 3 replica setup all 3 nodes are restarted, 2 via EI 1006 1 via EI 644.
     * Wait until al nodes enter the NOSTART state, then we can start all nodes
     * again.
     */
    if (restarter.waitClusterNoStart()) {
      return NDBT_FAILED;
    }
  }
  if (restarter.startNodes(dead_nodes, num_dead_nodes) != 0) return NDBT_FAILED;
  if (restarter.waitClusterStarted()) return NDBT_FAILED;

  if (num_replicas == 4) {
    ndbout_c("Crash three nodes per node group");

    int val[] = {DumpStateOrd::CmvmiSetRestartOnErrorInsert, 1};
    if (restarter.dumpStateAllNodes(val, 2)) {
      return NDBT_FAILED;
    }
    prepare_all_nodes_for_death(restarter);

    /*
     * Restart 3 nodes in nostart mode via error insert 1006, the remaining node
     * will eventually crash as well.
     */
    crash_x_nodes_per_node_group(restarter, dead_nodes, num_dead_nodes, 3);
    set_all_dead(restarter, dead_nodes, num_dead_nodes);
    if (!restarter.checkClusterState(dead_nodes, num_dead_nodes)) {
      return NDBT_FAILED;
    }

    /*
     * All 4 nodes are restarted, 3 via EI 1006 1 via EI 644. Wait until all
     * nodes enter the NOSTART state, then we can start all nodes again.
     */
    if (restarter.waitClusterNoStart()) {
      return NDBT_FAILED;
    }
    if (restarter.startNodes(dead_nodes, num_dead_nodes) != 0)
      return NDBT_FAILED;
    if (restarter.waitClusterStarted()) return NDBT_FAILED;
  }

  if (numNodeGroups == 1) return NDBT_OK;

  ndbout_c(
      "Crash all except one per node group except one node group untouched");
  crash_all_except_one_plus_one_nodegroup_untouched(
      restarter, dead_nodes, num_dead_nodes, num_replicas);

  if (!restarter.checkClusterState(dead_nodes, num_dead_nodes)) {
    return NDBT_FAILED;
  }
  NdbSleep_SecSleep(3);
  if (restarter.startNodes(dead_nodes, num_dead_nodes) != 0) return NDBT_FAILED;
  if (restarter.waitClusterStarted()) return NDBT_FAILED;
  return NDBT_OK;
}

int run_suma_handover_test(NDBT_Context *ctx, NDBT_Step *step) {
  NdbRestarter restarter;
  int numDbNodes = restarter.getNumDbNodes();
  getNodeGroups(restarter);
  int num_replicas = (numDbNodes - numNoNodeGroups) / numNodeGroups;
  if (num_replicas < 3) {
    return NDBT_OK;
  }
  int restart_node_id = getFirstNodeInNodeGroup(restarter, 0);
  int delay_node_id = getNextNodeInNodeGroup(restarter, restart_node_id, 0);
  if (restarter.insertErrorInNode(delay_node_id, 13054)) return NDBT_FAILED;
  if (restarter.restartOneDbNode(restart_node_id,
                                 /** initial */ false,
                                 /** nostart */ false,
                                 /** abort   */ false))
    return NDBT_FAILED;
  if (restarter.waitClusterStarted()) return NDBT_FAILED;
  if (restarter.insertErrorInNode(delay_node_id, 0)) return NDBT_FAILED;
  return NDBT_OK;
}

int run_suma_handover_with_node_failure(NDBT_Context *ctx, NDBT_Step *step) {
  NdbRestarter restarter;
  int numDbNodes = restarter.getNumDbNodes();
  getNodeGroups(restarter);
  int num_replicas = (numDbNodes - numNoNodeGroups) / numNodeGroups;
  if (num_replicas < 3) {
    return NDBT_OK;
  }
  int restart_node = getFirstNodeInNodeGroup(restarter, 0);
  int takeover_node = getNextNodeInNodeGroup(restarter, restart_node, 0);

  // restart_node is shutdown and starts handing over buckets to takeover_node
  // crash another node after starting takeover to interleave node-failure
  // handling with shutdown takeover
  if (restarter.insertErrorInNode(takeover_node, 13056)) return NDBT_FAILED;

  int val2[] = {DumpStateOrd::CmvmiSetRestartOnErrorInsert, 1};
  if (restarter.dumpStateAllNodes(val2, 2)) return NDBT_FAILED;

  if (restarter.restartOneDbNode(restart_node,
                                 /** initial */ false,
                                 /** nostart */ true,
                                 /** abort   */ false))
    return NDBT_FAILED;

  if (restarter.startAll()) return NDBT_FAILED;
  if (restarter.waitClusterStarted()) return NDBT_FAILED;
  if (restarter.insertErrorInNode(takeover_node, 0)) return NDBT_FAILED;
  return NDBT_OK;
}

int runBug15632(NDBT_Context *ctx, NDBT_Step *step) {
  NdbRestarter restarter;

  int nodeId = restarter.getDbNodeId(1);

  ndbout << "Restart node " << nodeId << endl;

  if (restarter.restartOneDbNode(nodeId,
                                 /** initial */ false,
                                 /** nostart */ true,
                                 /** abort   */ true))
    return NDBT_FAILED;

  if (restarter.waitNodesNoStart(&nodeId, 1)) return NDBT_FAILED;

  if (restarter.insertErrorInNode(nodeId, 7165)) return NDBT_FAILED;

  if (restarter.startNodes(&nodeId, 1)) return NDBT_FAILED;

  if (restarter.waitNodesStarted(&nodeId, 1)) return NDBT_FAILED;

  if (restarter.restartOneDbNode(nodeId,
                                 /** initial */ false,
                                 /** nostart */ true,
                                 /** abort   */ true))
    return NDBT_FAILED;

  if (restarter.waitNodesNoStart(&nodeId, 1)) return NDBT_FAILED;

  if (restarter.insertErrorInNode(nodeId, 7171)) return NDBT_FAILED;

  if (restarter.startNodes(&nodeId, 1)) return NDBT_FAILED;

  if (restarter.waitNodesStarted(&nodeId, 1)) return NDBT_FAILED;

  ctx->stopTest();
  return NDBT_OK;
}

int runBug15685(NDBT_Context *ctx, NDBT_Step *step) {
  Ndb *pNdb = GETNDB(step);
  HugoOperations hugoOps(*ctx->getTab());
  NdbRestarter restarter;

  HugoTransactions hugoTrans(*ctx->getTab());
  if (hugoTrans.loadTable(GETNDB(step), 10) != 0) {
    return NDBT_FAILED;
  }

  if (hugoOps.startTransaction(pNdb) != 0) goto err;

  if (hugoOps.pkUpdateRecord(pNdb, 0, 1, rand()) != 0) goto err;

  if (hugoOps.execute_NoCommit(pNdb) != 0) goto err;

  if (restarter.insertErrorInAllNodes(5100)) return NDBT_FAILED;

  hugoOps.execute_Rollback(pNdb);

  if (restarter.waitClusterStarted() != 0) goto err;

  if (restarter.insertErrorInAllNodes(0)) return NDBT_FAILED;

  ctx->stopTest();
  return NDBT_OK;

err:
  ctx->stopTest();
  return NDBT_FAILED;
}

int runBug16772(NDBT_Context *ctx, NDBT_Step *step) {
  NdbRestarter restarter;
  if (restarter.getNumDbNodes() < 2) {
    g_err << "[SKIPPED] Test skipped. Requires at least 2 nodes" << endl;
    ctx->stopTest();
    return NDBT_SKIPPED;
  }

  int aliveNodeId = restarter.getRandomNotMasterNodeId(rand());
  int deadNodeId = aliveNodeId;
  while (deadNodeId == aliveNodeId)
    deadNodeId = restarter.getDbNodeId(rand() % restarter.getNumDbNodes());

  // Suppress NDB_FAILCONF; simulates that it arrives late,
  // or out of order, relative to node restart.
  if (restarter.insertErrorInNode(aliveNodeId, 930)) return NDBT_FAILED;

  ndbout << "Restart node " << deadNodeId << endl;

  if (restarter.restartOneDbNode(deadNodeId,
                                 /** initial       */ false,
                                 /** nostart       */ true,
                                 /** abort         */ true,
                                 /** force         */ false) == 0) {
    g_err << "Restart of node " << deadNodeId << " succeeded when it should "
          << "have failed";
    return NDBT_FAILED;
  }

  // It should now be hanging since we throw away NDB_FAILCONF
  const int ret = restarter.waitNodesNoStart(&deadNodeId, 1);

  // So this should fail...i.e node should not restart (yet)
  if (ret) {
    // Now send a NDB_FAILCONF for deadNo
    int dump[] = {7020, 323, 252, 0};
    dump[3] = deadNodeId;
    if (restarter.dumpStateOneNode(aliveNodeId, dump, 4)) return NDBT_FAILED;

    // Got (the delayed) NDB_NODECONF, and should now start.
    if (restarter.waitNodesNoStart(&deadNodeId, 1)) return NDBT_FAILED;
  }

  if (restarter.startNodes(&deadNodeId, 1)) return NDBT_FAILED;

  if (restarter.waitNodesStarted(&deadNodeId, 1)) return NDBT_FAILED;

  return ret ? NDBT_OK : NDBT_FAILED;
}

int runBug18414(NDBT_Context *ctx, NDBT_Step *step) {
  NdbRestarter restarter;
  if (restarter.getNumDbNodes() < 2) {
    g_err << "[SKIPPED] Test skipped. Requires at least 2 nodes" << endl;
    ctx->stopTest();
    return NDBT_SKIPPED;
  }

  Ndb *pNdb = GETNDB(step);
  HugoOperations hugoOps(*ctx->getTab());
  HugoTransactions hugoTrans(*ctx->getTab());
  int loop = 0;
  do {
    if (hugoOps.startTransaction(pNdb) != 0) goto err;

    if (hugoOps.pkUpdateRecord(pNdb, 0, 128, rand()) != 0) goto err;

    if (hugoOps.execute_NoCommit(pNdb) != 0) goto err;

    int node1 = hugoOps.getTransaction()->getConnectedNodeId();
    int node2 = restarter.getRandomNodeSameNodeGroup(node1, rand());

    if (node1 == -1 || node2 == -1) break;

    if (loop & 1) {
      if (restarter.insertErrorInNode(node1, 8080)) goto err;
    }

    int val2[] = {DumpStateOrd::CmvmiSetRestartOnErrorInsert, 1};
    if (restarter.dumpStateOneNode(node2, val2, 2)) goto err;

    if (restarter.insertErrorInNode(node2, 5003)) goto err;

    /** int res= */ hugoOps.execute_Rollback(pNdb);

    if (restarter.waitNodesNoStart(&node2, 1) != 0) goto err;

    if (restarter.insertErrorInAllNodes(0)) goto err;

    if (restarter.startNodes(&node2, 1) != 0) goto err;

    if (restarter.waitClusterStarted() != 0) goto err;
    CHK_NDB_READY(pNdb);
    if (hugoTrans.scanUpdateRecords(pNdb, 128) != 0) goto err;

    hugoOps.closeTransaction(pNdb);

  } while (++loop < 5);

  return NDBT_OK;

err:
  hugoOps.closeTransaction(pNdb);
  return NDBT_FAILED;
}

int runBug18612(NDBT_Context *ctx, NDBT_Step *step) {
  NdbRestarter restarter;
  if (restarter.getMaxConcurrentNodeFailures() < 1) {
    g_err << "[SKIPPED] Configuration cannot handle 1 node failure." << endl;
    return NDBT_SKIPPED;
  }

  Uint32 cnt = restarter.getNumDbNodes();

  for (int loop = 0; loop < ctx->getNumLoops(); loop++) {
    int partition0[256];
    int partition1[256];
    std::memset(partition0, 0, sizeof(partition0));
    std::memset(partition1, 0, sizeof(partition1));
    Bitmask<4> nodesmask;

    Uint32 node1 = restarter.getDbNodeId(rand() % cnt);
    for (Uint32 i = 0; i < cnt / 2; i++) {
      do {
        node1 = restarter.getRandomNodePreferOtherNodeGroup(node1, rand());
      } while (nodesmask.get(node1));

      partition0[i] = node1;
      partition1[i] = restarter.getRandomNodeSameNodeGroup(node1, rand());

      ndbout_c("nodes %d %d", node1, partition1[i]);

      require(!nodesmask.get(node1));
      require(!nodesmask.get(partition1[i]));
      nodesmask.set(node1);
      nodesmask.set(partition1[i]);
    }

    ndbout_c("done");

    int dump[255];
    dump[0] = DumpStateOrd::NdbcntrStopNodes;
    memcpy(dump + 1, partition0, sizeof(int) * cnt / 2);

    Uint32 master = restarter.getMasterNodeId();

    if (restarter.dumpStateOneNode(master, dump, 1 + cnt / 2))
      return NDBT_FAILED;

    if (restarter.waitNodesNoStart(partition0, cnt / 2)) return NDBT_FAILED;

    int val2[] = {DumpStateOrd::CmvmiSetRestartOnErrorInsert, 1};

    if (restarter.dumpStateAllNodes(val2, 2)) return NDBT_FAILED;

    if (restarter.insertErrorInAllNodes(932)) return NDBT_FAILED;

    dump[0] = 9000;
    memcpy(dump + 1, partition0, sizeof(int) * cnt / 2);
    for (Uint32 i = 0; i < cnt / 2; i++)
      if (restarter.dumpStateOneNode(partition1[i], dump, 1 + cnt / 2))
        return NDBT_FAILED;

    dump[0] = 9000;
    memcpy(dump + 1, partition1, sizeof(int) * cnt / 2);
    for (Uint32 i = 0; i < cnt / 2; i++)
      if (restarter.dumpStateOneNode(partition0[i], dump, 1 + cnt / 2))
        return NDBT_FAILED;

    if (restarter.startNodes(partition0, cnt / 2)) return NDBT_FAILED;

    if (restarter.waitNodesStartPhase(partition0, cnt / 2, 2))
      return NDBT_FAILED;

    dump[0] = 9001;
    for (Uint32 i = 0; i < cnt / 2; i++)
      if (restarter.dumpStateAllNodes(dump, 2)) return NDBT_FAILED;

    if (restarter.waitNodesNoStart(partition0, cnt / 2)) return NDBT_FAILED;

    for (Uint32 i = 0; i < cnt / 2; i++)
      if (restarter.restartOneDbNode(partition0[i], true, true, true))
        return NDBT_FAILED;

    if (restarter.waitNodesNoStart(partition0, cnt / 2)) return NDBT_FAILED;

    if (restarter.startAll()) return NDBT_FAILED;

    if (restarter.waitClusterStarted()) return NDBT_FAILED;
  }
  return NDBT_OK;
}

int runBug18612SR(NDBT_Context *ctx, NDBT_Step *step) {
  NdbRestarter restarter;

  return NDBT_SKIPPED; /* Until we fix handling of partitioned clusters */

  if (restarter.getNumReplicas() < 2) {
    g_err << "[SKIPPED] Test requires 2 or more replicas." << endl;
    return NDBT_SKIPPED;
  }
  if (restarter.getMaxConcurrentNodeFailures() < 2) {
    g_err << "[SKIPPED] Configuration cannot handle 2 node failures." << endl;
    return NDBT_SKIPPED;
  }
  Uint32 cnt = restarter.getNumDbNodes();

  for (int loop = 0; loop < ctx->getNumLoops(); loop++) {
    int partition0[256];
    int partition1[256];
    std::memset(partition0, 0, sizeof(partition0));
    std::memset(partition1, 0, sizeof(partition1));
    Bitmask<4> nodesmask;

    Uint32 node1 = restarter.getDbNodeId(rand() % cnt);
    for (Uint32 i = 0; i < cnt / 2; i++) {
      do {
        int tmp = restarter.getRandomNodeOtherNodeGroup(node1, rand());
        if (tmp == -1) break;
        node1 = tmp;
      } while (nodesmask.get(node1));

      partition0[i] = node1;
      partition1[i] = restarter.getRandomNodeSameNodeGroup(node1, rand());

      ndbout_c("nodes %d %d", node1, partition1[i]);

      require(!nodesmask.get(node1));
      require(!nodesmask.get(partition1[i]));
      nodesmask.set(node1);
      nodesmask.set(partition1[i]);
    }

    ndbout_c("done");

    g_err << "Restarting all" << endl;
    if (restarter.restartAll(false, true, false)) return NDBT_FAILED;

    int dump[255];
    dump[0] = 9000;
    memcpy(dump + 1, partition0, sizeof(int) * cnt / 2);
    for (Uint32 i = 0; i < cnt / 2; i++)
      if (restarter.dumpStateOneNode(partition1[i], dump, 1 + cnt / 2))
        return NDBT_FAILED;

    dump[0] = 9000;
    memcpy(dump + 1, partition1, sizeof(int) * cnt / 2);
    for (Uint32 i = 0; i < cnt / 2; i++)
      if (restarter.dumpStateOneNode(partition0[i], dump, 1 + cnt / 2))
        return NDBT_FAILED;

    int val2[] = {DumpStateOrd::CmvmiSetRestartOnErrorInsert, 1};

    g_err << "DumpState all nodes" << endl;
    if (restarter.dumpStateAllNodes(val2, 2)) return NDBT_FAILED;

    if (restarter.insertErrorInAllNodes(932)) return NDBT_FAILED;

    g_err << "Starting all" << endl;
    if (restarter.startAll()) return NDBT_FAILED;

    g_err << "Waiting for phase 2" << endl;
    if (restarter.waitClusterStartPhase(2, 300)) return NDBT_FAILED;

    g_err << "DumpState all nodes" << endl;
    dump[0] = 9001;
    for (Uint32 i = 0; i < cnt / 2; i++)
      if (restarter.dumpStateAllNodes(dump, 2)) return NDBT_FAILED;

    g_err << "Waiting cluster/nodes no-start" << endl;
    if (restarter.waitClusterNoStart(30) == 0) {
      g_err << "Starting all" << endl;
      if (restarter.startAll()) return NDBT_FAILED;
    } else if (restarter.waitNodesNoStart(partition0, cnt / 2, 10) == 0) {
      g_err << "Clear errors in surviving partition1" << endl;
      if (restarter.insertErrorInNodes(partition1, cnt / 2, 0))
        return NDBT_FAILED;

      g_err << "Starting partition0" << endl;
      if (restarter.startNodes(partition0, cnt / 2)) return NDBT_FAILED;
    } else if (restarter.waitNodesNoStart(partition1, cnt / 2, 10) == 0) {
      g_err << "Clear errors in surviving partition0" << endl;
      if (restarter.insertErrorInNodes(partition0, cnt / 2, 0))
        return NDBT_FAILED;

      g_err << "Starting partition1" << endl;
      if (restarter.startNodes(partition1, cnt / 2)) return NDBT_FAILED;
    } else {
      return NDBT_FAILED;
    }

    g_err << "Waiting for the cluster to start" << endl;
    if (restarter.waitClusterStarted()) return NDBT_FAILED;
  }
  return NDBT_OK;
}

int runBug20185(NDBT_Context *ctx, NDBT_Step *step) {
  NdbRestarter restarter;
  HugoOperations hugoOps(*ctx->getTab());
  Ndb *pNdb = GETNDB(step);

  const int masterNode = restarter.getMasterNodeId();

  int dump[] = {7090, 20};
  if (restarter.dumpStateAllNodes(dump, 2)) return NDBT_FAILED;

  NdbSleep_MilliSleep(3000);
  Vector<int> nodes;
  for (int i = 0; i < restarter.getNumDbNodes(); i++)
    nodes.push_back(restarter.getDbNodeId(i));

  if (hugoOps.startTransaction(pNdb, masterNode, 0) != 0) {
    g_err << "ERR: Failed to start transaction at master node " << masterNode
          << endl;
    return NDBT_FAILED;
  }

  if (hugoOps.pkUpdateRecord(pNdb, 1, 1) != 0) return NDBT_FAILED;

  if (hugoOps.execute_NoCommit(pNdb) != 0) return NDBT_FAILED;

  const int node = hugoOps.getTransaction()->getConnectedNodeId();
  if (node != masterNode) {
    g_err << "ERR: Transaction did not end up at master node " << masterNode
          << " but at node " << node << endl;
    return NDBT_FAILED;
  }

  const int nodeId = restarter.getRandomNotMasterNodeId(rand());
  if (nodeId == -1) {
    g_err << "ERR: Could not find any node but master node " << masterNode
          << endl;
    return NDBT_FAILED;
  }

  ndbout_c("7031 to %d", nodeId);
  if (restarter.insertErrorInNode(nodeId, 7031)) return NDBT_FAILED;

  for (Uint32 i = 0; i < nodes.size(); i++) {
    if (nodes[i] != nodeId)
      if (restarter.insertErrorInNode(nodes[i], 7030)) return NDBT_FAILED;
  }

  NdbSleep_MilliSleep(500);

  if (hugoOps.execute_Commit(pNdb) == 0) return NDBT_FAILED;

  NdbSleep_MilliSleep(3000);

  restarter.waitClusterStarted();

  if (restarter.dumpStateAllNodes(dump, 1)) return NDBT_FAILED;

  return NDBT_OK;
}

int runBug24717(NDBT_Context *ctx, NDBT_Step *step) {
  int loops = ctx->getNumLoops();
  NdbRestarter restarter;
  Ndb *pNdb = GETNDB(step);

  HugoTransactions hugoTrans(*ctx->getTab());

  int dump[] = {9002, 0};
  Uint32 ownNode = refToNode(pNdb->getReference());
  dump[1] = ownNode;

  for (; loops; loops--) {
    int nodeId = restarter.getRandomNotMasterNodeId(rand());
    restarter.restartOneDbNode(nodeId, false, true, true);
    restarter.waitNodesNoStart(&nodeId, 1);

    if (restarter.dumpStateOneNode(nodeId, dump, 2)) return NDBT_FAILED;

    restarter.startNodes(&nodeId, 1);

    do {
      CHK_NDB_READY(pNdb);
      for (Uint32 i = 0; i < 100; i++) {
        hugoTrans.pkReadRecords(pNdb, 100, 1, NdbOperation::LM_CommittedRead);
      }
    } while (restarter.waitClusterStarted(5) != 0);
  }

  return NDBT_OK;
}

int runBug29364(NDBT_Context *ctx, NDBT_Step *step) {
  int loops = ctx->getNumLoops();
  NdbRestarter restarter;
  Ndb *pNdb = GETNDB(step);

  HugoTransactions hugoTrans(*ctx->getTab());

  if (restarter.getMaxConcurrentNodeFailures() < 2) {
    g_err << "[SKIPPED] Configuration cannot handle 2 node failures." << endl;
    return NDBT_SKIPPED;
  }

  int dump0[] = {9000, 0};
  int dump1[] = {9001, 0};
  Uint32 ownNode = refToNode(pNdb->getReference());
  dump0[1] = ownNode;

  for (; loops; loops--) {
    int node0 = restarter.getDbNodeId(rand() % restarter.getNumDbNodes());
    int node1 = restarter.getRandomNodePreferOtherNodeGroup(node0, rand());

    restarter.restartOneDbNode(node0, false, true, true);
    restarter.waitNodesNoStart(&node0, 1);
    restarter.startNodes(&node0, 1);
    restarter.waitClusterStarted();

    restarter.restartOneDbNode(node1, false, true, true);
    restarter.waitNodesNoStart(&node1, 1);
    if (restarter.dumpStateOneNode(node1, dump0, 2)) return NDBT_FAILED;

    restarter.startNodes(&node1, 1);

    do {
      CHK_NDB_READY(pNdb);
      for (Uint32 i = 0; i < 100; i++) {
        hugoTrans.pkReadRecords(pNdb, 100, 1, NdbOperation::LM_CommittedRead);
      }
    } while (restarter.waitClusterStarted(5) != 0);

    if (restarter.dumpStateOneNode(node1, dump1, 1)) return NDBT_FAILED;
  }

  return NDBT_OK;
}

int runBug25364(NDBT_Context *ctx, NDBT_Step *step) {
  NdbRestarter restarter;
  int loops = ctx->getNumLoops();

  if (restarter.getMaxConcurrentNodeFailures() < 2) {
    g_err << "[SKIPPED] Configuration cannot handle 2 node failures." << endl;
    return NDBT_SKIPPED;
  }

  int val2[] = {DumpStateOrd::CmvmiSetRestartOnErrorInsert, 1};

  for (; loops; loops--) {
    int master = restarter.getMasterNodeId();
    int victim = restarter.getRandomNodePreferOtherNodeGroup(master, rand());
    int second = restarter.getRandomNodeSameNodeGroup(victim, rand());

    int dump[] = {935, victim};
    if (restarter.dumpStateOneNode(master, dump, 2)) return NDBT_FAILED;

    if (restarter.dumpStateOneNode(master, val2, 2)) return NDBT_FAILED;

    if (restarter.restartOneDbNode(second, false, true, true))
      return NDBT_FAILED;

    int nodes[2] = {master, second};
    if (restarter.waitNodesNoStart(nodes, 2)) return NDBT_FAILED;

    restarter.startNodes(nodes, 2);

    if (restarter.waitNodesStarted(nodes, 2)) return NDBT_FAILED;
  }

  return NDBT_OK;
}

int runBug21271(NDBT_Context *ctx, NDBT_Step *step) {
  NdbRestarter restarter;
  HugoOperations hugoOps(*ctx->getTab());

  const int masterNode = restarter.getMasterNodeId();
  const int nodeId = restarter.getRandomNodeSameNodeGroup(masterNode, rand());

  int val2[] = {DumpStateOrd::CmvmiSetRestartOnErrorInsert, 1};
  if (restarter.dumpStateOneNode(nodeId, val2, 2)) return NDBT_FAILED;

  Uint32 tableId = ctx->getTab()->getTableId();
  int dump[] = {DumpStateOrd::LqhErrorInsert5042, 0, 5044};
  dump[1] = tableId;

  if (restarter.dumpStateOneNode(nodeId, dump, 3)) return NDBT_FAILED;

  restarter.waitNodesNoStart(&nodeId, 1);
  ctx->stopTest();

  restarter.startNodes(&nodeId, 1);

  if (restarter.waitClusterStarted() != 0) return NDBT_FAILED;

  return NDBT_OK;
}

int runBug24543(NDBT_Context *ctx, NDBT_Step *step) {
  NdbRestarter restarter;

  int val2[] = {DumpStateOrd::CmvmiSetRestartOnErrorInsert, 1};
  if (restarter.dumpStateAllNodes(val2, 2)) return NDBT_FAILED;

  int nodes[2];
  nodes[0] = restarter.getMasterNodeId();
  restarter.insertErrorInNode(nodes[0], 934);

  nodes[1] = restarter.getRandomNodeOtherNodeGroup(nodes[0], rand());
  if (nodes[1] == -1) {
    nodes[1] = restarter.getRandomNodeSameNodeGroup(nodes[0], rand());
  }

  restarter.restartOneDbNode(nodes[1], false, true, true);
  if (restarter.waitNodesNoStart(nodes, 2)) return NDBT_FAILED;

  restarter.startNodes(nodes, 2);
  if (restarter.waitNodesStarted(nodes, 2)) {
    return NDBT_FAILED;
  }
  return NDBT_OK;
}

int runBug25468(NDBT_Context *ctx, NDBT_Step *step) {
  int loops = ctx->getNumLoops();
  NdbRestarter restarter;

  for (int i = 0; i < loops; i++) {
    int master = restarter.getMasterNodeId();
    int node1 = 0;
    int node2 = 0;
    switch (i % 5) {
      case 0:
        node1 = master;
        node2 = restarter.getRandomNodeSameNodeGroup(master, rand());
        break;
      case 1:
        node1 = restarter.getRandomNodeSameNodeGroup(master, rand());
        node2 = master;
        break;
      case 2:
      case 3:
      case 4:
        node1 = restarter.getRandomNodeOtherNodeGroup(master, rand());
        if (node1 == -1) {
          // only one node group in cluster
          node1 = master;
        }
        node2 = restarter.getRandomNodeSameNodeGroup(node1, rand());
        break;
    }

    ndbout_c("node1: %d node2: %d master: %d", node1, node2, master);

    int val2[] = {DumpStateOrd::CmvmiSetRestartOnErrorInsert, 1};

    if (restarter.dumpStateOneNode(node2, val2, 2)) return NDBT_FAILED;

    if (restarter.insertError2InNode(node1, 7178, node2)) return NDBT_FAILED;

    int val1 = 7099;
    if (restarter.dumpStateOneNode(master, &val1, 1)) return NDBT_FAILED;

    if (restarter.waitNodesNoStart(&node2, 1)) return NDBT_FAILED;

    if (restarter.startAll()) return NDBT_FAILED;

    if (restarter.waitClusterStarted()) return NDBT_FAILED;
  }

  return NDBT_OK;
}

int runBug25554(NDBT_Context *ctx, NDBT_Step *step) {
  int loops = ctx->getNumLoops();
  NdbRestarter restarter;

  if (restarter.getMaxConcurrentNodeFailures() < 2) {
    g_err << "[SKIPPED] Configuration cannot handle 2 node failures." << endl;
    return NDBT_SKIPPED;
  }

  for (int i = 0; i < loops; i++) {
    int master = restarter.getMasterNodeId();
    int node1 = restarter.getRandomNodePreferOtherNodeGroup(master, rand());
    restarter.restartOneDbNode(node1, false, true, true);

    int val2[] = {DumpStateOrd::CmvmiSetRestartOnErrorInsert, 1};

    if (restarter.dumpStateOneNode(master, val2, 2)) return NDBT_FAILED;

    if (restarter.insertErrorInNode(master, 7141)) return NDBT_FAILED;

    if (restarter.waitNodesNoStart(&node1, 1)) return NDBT_FAILED;

    if (restarter.dumpStateOneNode(node1, val2, 2)) return NDBT_FAILED;

    if (restarter.insertErrorInNode(node1, 932)) return NDBT_FAILED;

    if (restarter.startNodes(&node1, 1)) return NDBT_FAILED;

    int nodes[] = {master, node1};
    if (restarter.waitNodesNoStart(nodes, 2)) return NDBT_FAILED;

    if (restarter.startNodes(nodes, 2)) return NDBT_FAILED;

    if (restarter.waitClusterStarted()) return NDBT_FAILED;
  }

  return NDBT_OK;
}

int runBug25984(NDBT_Context *ctx, NDBT_Step *step) {
  NdbRestarter restarter;
  Ndb *pNdb = GETNDB(step);

  NdbDictionary::Table tab = *ctx->getTab();
  NdbDictionary::Dictionary *pDict = GETNDB(step)->getDictionary();

  if (restarter.getNumDbNodes() < 4) {
    g_err << "[SKIPPED] Test skipped. Requires at least 4 nodes" << endl;
    return NDBT_SKIPPED;
  }

  pDict->dropTable(tab.getName());

  if (restarter.restartAll(true, true, true)) return NDBT_FAILED;

  if (restarter.waitClusterNoStart()) return NDBT_FAILED;

  if (restarter.startAll()) return NDBT_FAILED;

  if (restarter.waitClusterStarted()) return NDBT_FAILED;

  CHK_NDB_READY(pNdb);

  int res = pDict->createTable(tab);
  if (res) {
    return NDBT_FAILED;
  }
  HugoTransactions trans(*pDict->getTable(tab.getName()));
  trans.loadTable(pNdb, ctx->getNumRecords());

  int val2[] = {DumpStateOrd::CmvmiSetRestartOnErrorInsert, 1};
  int master = restarter.getMasterNodeId();
  int victim = restarter.getRandomNodeOtherNodeGroup(master, rand());
  if (victim == -1)
    victim = restarter.getRandomNodeSameNodeGroup(master, rand());

  restarter.restartOneDbNode(victim, false, true, true);

  for (Uint32 i = 0; i < 10; i++) {
    ndbout_c("Loop: %d", i);
    if (restarter.waitNodesNoStart(&victim, 1)) return NDBT_FAILED;

    if (restarter.dumpStateOneNode(victim, val2, 2)) return NDBT_FAILED;

    if (restarter.insertErrorInNode(victim, 7191)) return NDBT_FAILED;

    trans.scanUpdateRecords(pNdb, ctx->getNumRecords());

    if (restarter.startNodes(&victim, 1)) return NDBT_FAILED;

    NdbSleep_SecSleep(3);
  }

  if (restarter.waitNodesNoStart(&victim, 1)) return NDBT_FAILED;

  if (restarter.restartAll(false, false, true)) return NDBT_FAILED;

  if (restarter.waitClusterStarted()) return NDBT_FAILED;

  CHK_NDB_READY(pNdb);

  trans.scanUpdateRecords(pNdb, ctx->getNumRecords());

  restarter.restartOneDbNode(victim, false, true, true);
  for (Uint32 i = 0; i < 1; i++) {
    ndbout_c("Loop: %d", i);
    if (restarter.waitNodesNoStart(&victim, 1)) return NDBT_FAILED;

    if (restarter.dumpStateOneNode(victim, val2, 2)) return NDBT_FAILED;

    if (restarter.insertErrorInNode(victim, 7016)) return NDBT_FAILED;

    trans.scanUpdateRecords(pNdb, ctx->getNumRecords());

    if (restarter.startNodes(&victim, 1)) return NDBT_FAILED;

    NdbSleep_SecSleep(3);
  }

  if (restarter.waitNodesNoStart(&victim, 1)) return NDBT_FAILED;

  if (restarter.startNodes(&victim, 1)) return NDBT_FAILED;

  if (restarter.waitClusterStarted()) return NDBT_FAILED;

  return NDBT_OK;
}

int runBug26457(NDBT_Context *ctx, NDBT_Step *step) {
  NdbRestarter res;

  if (res.getNumNodeGroups() < 2) {
    g_err << "[SKIPPED] Test requires at least 2 node groups." << endl;
    return NDBT_SKIPPED;
  }
  if (res.getMaxConcurrentNodeFailures() < 2) {
    g_err << "[SKIPPED] Configuration cannot handle 2 node failures." << endl;
    return NDBT_SKIPPED;
  }

  int loops = ctx->getNumLoops();
  while (loops--) {
  retry:
    int master = res.getMasterNodeId();
    int next = res.getNextMasterNodeId(master);

    ndbout_c("master: %d next: %d", master, next);

    if (res.getNodeGroup(master) == res.getNodeGroup(next)) {
      res.restartOneDbNode(next, false, false, true);
      if (res.waitClusterStarted()) return NDBT_FAILED;
      goto retry;
    }

    int val2[] = {DumpStateOrd::CmvmiSetRestartOnErrorInsert, 2};

    if (res.dumpStateOneNode(next, val2, 2)) return NDBT_FAILED;

    if (res.insertErrorInNode(next, 7180)) return NDBT_FAILED;

    res.restartOneDbNode(master, false, false, true);
    if (res.waitClusterStarted()) return NDBT_FAILED;
  }

  return NDBT_OK;
}

int runInitialNodeRestartTest(NDBT_Context *ctx, NDBT_Step *step) {
  NdbRestarter res;

  if (runLoadTable(ctx, step) != NDBT_OK) return NDBT_FAILED;

  {
    int lcpdump = DumpStateOrd::DihMinTimeBetweenLCP;
    res.dumpStateAllNodes(&lcpdump, 1);
  }
  NdbSleep_SecSleep(10);
  int node = res.getRandomNotMasterNodeId(rand());
  ndbout_c("node: %d", node);

  if (res.restartOneDbNode(node, true, true, true)) return NDBT_FAILED;

  if (res.waitNodesNoStart(&node, 1)) return NDBT_FAILED;

  if (res.insertErrorInNode(node, 5091)) return NDBT_FAILED;

  res.startNodes(&node, 1);

  res.waitNodesStartPhase(&node, 1, 3);

  if (res.waitClusterStarted()) return NDBT_FAILED;
  return NDBT_OK;
}

int runBug26481(NDBT_Context *ctx, NDBT_Step *step) {
  NdbRestarter res;

  int node = res.getRandomNotMasterNodeId(rand());
  ndbout_c("node: %d", node);
  if (res.restartOneDbNode(node, true, true, true)) return NDBT_FAILED;

  if (res.waitNodesNoStart(&node, 1)) return NDBT_FAILED;

  int val2[] = {DumpStateOrd::CmvmiSetRestartOnErrorInsert, 1};
  if (res.dumpStateOneNode(node, val2, 2)) return NDBT_FAILED;

  if (res.insertErrorInNode(node, 7018)) return NDBT_FAILED;

  if (res.startNodes(&node, 1)) return NDBT_FAILED;

  res.waitNodesStartPhase(&node, 1, 3);

  if (res.waitNodesNoStart(&node, 1)) return NDBT_FAILED;

  res.startNodes(&node, 1);

  if (res.waitClusterStarted()) return NDBT_FAILED;

  return NDBT_OK;
}

int runBug26450(NDBT_Context *ctx, NDBT_Step *step) {
  NdbRestarter res;
  Ndb *pNdb = GETNDB(step);

  int node = res.getRandomNotMasterNodeId(rand());
  Vector<int> nodes;
  for (int i = 0; i < res.getNumDbNodes(); i++) {
    if (res.getDbNodeId(i) != node) nodes.push_back(res.getDbNodeId(i));
  }

  if (res.restartAll()) return NDBT_FAILED;

  if (res.waitClusterStarted()) return NDBT_FAILED;

  CHK_NDB_READY(GETNDB(step));

  ndbout_c("node: %d", node);
  if (res.restartOneDbNode(node, false, true, true)) return NDBT_FAILED;

  if (res.waitNodesNoStart(&node, 1)) return NDBT_FAILED;

  if (runClearTable(ctx, step)) return NDBT_FAILED;

  for (int i = 0; i < 2; i++) {
    if (res.restartAll(false, true, i > 0)) return NDBT_FAILED;

    if (res.waitClusterNoStart()) return NDBT_FAILED;

    if (res.startNodes(nodes.getBase(), nodes.size())) return NDBT_FAILED;

    if (res.waitNodesStarted(nodes.getBase(), nodes.size())) return NDBT_FAILED;
  }

  if (res.startNodes(&node, 1)) return NDBT_FAILED;

  if (res.waitNodesStarted(&node, 1)) return NDBT_FAILED;

  HugoTransactions trans(*ctx->getTab());
  if (trans.selectCount(pNdb) != 0) return NDBT_FAILED;

  return NDBT_OK;
}

int run_test_multi_socket(NDBT_Context *ctx, NDBT_Step *step) {
  static const int errnos[] = {951, 952, 953, 954, 955, 956,
                               957, 958, 959, 960, 0};
  static const int delay_nos[] = {970, 971, 972, 973, 974, 975, 976, 977, 978,
                                  979, 980, 981, 982, 983, 984, 985, 0};
  int nodegroup_nodes[ABS_MAX_NDB_NODES];
  NdbRestarter res;
  getNodeGroups(res);
  int node_id = getFirstNodeInNodeGroup(res, NO_NODE_GROUP);
  int first_node_group = res.getNodeGroup(node_id);
  Uint32 index = 0;
  nodegroup_nodes[index++] = node_id;
  ndbout_c("Node group %u used", first_node_group);
  ndbout_c("Node[%u] = %u", index - 1, node_id);
  while ((node_id = getNextNodeInNodeGroup(res, node_id, first_node_group)) !=
         0) {
    nodegroup_nodes[index++] = node_id;
    ndbout_c("Node[%u] = %u", index - 1, node_id);
  }
  if (index < 2) {
    /* Test requires at least 2 replicas */
    return NDBT_SKIPPED;
  }
  int pos = 0;
  int start_index = 1;
  while (errnos[pos] != 0)
  {
    int err = errnos[pos];
    for (Uint32 i = start_index; i < index; i++)
    {
      int restart_node = nodegroup_nodes[i];
      ndbout_c("Restart node %u", restart_node);
      if (res.restartOneDbNode(restart_node, true, true, true))
        return NDBT_FAILED;
      ndbout_c("Wait node %u no start", restart_node);
      if (res.waitNodesNoStart(&restart_node, 1))
        return NDBT_FAILED;
      ndbout_c("Insert error %u into node %u", err, restart_node);
      if (res.insertErrorInNode(restart_node, err))
        return NDBT_FAILED;
      if (res.insertErrorInNode(restart_node, 1006))
        return NDBT_FAILED;
    }
    g_err << "Start nodes, expect crash" << endl;

    res.startNodes(&nodegroup_nodes[start_index], index - 1);
    if (res.waitClusterStarted()) return NDBT_FAILED;
    if (res.insertErrorInAllNodes(0)) return NDBT_FAILED;
    pos++;
  }
  pos = 0;
  while (delay_nos[pos] != 0)
  {
    int err = delay_nos[pos];
    for (Uint32 i = start_index; i < index; i++)
    {
      int restart_node = nodegroup_nodes[i];
      ndbout_c("Restart node %u", restart_node);
      if (res.restartOneDbNode(restart_node, true, true, true))
        return NDBT_FAILED;
      ndbout_c("Wait node %u no start", restart_node);
      if (res.waitNodesNoStart(&restart_node, 1))
        return NDBT_FAILED;
      ndbout_c("Insert error %u into node %u", err, restart_node);
      if (res.insertErrorInNode(restart_node, err))
        return NDBT_FAILED;
    }
    g_err << "Start nodes" << endl;

    res.startNodes(&nodegroup_nodes[start_index],
                   index - 1);  // Expect crash
    if (res.waitClusterStarted()) return NDBT_FAILED;
    if (res.insertErrorInAllNodes(0)) return NDBT_FAILED;
    pos++;
  }
  return NDBT_OK;
}

int runBug27003(NDBT_Context *ctx, NDBT_Step *step) {
  int loops = ctx->getNumLoops();
  NdbRestarter res;

  static const int errnos[] = {4025, 4026, 4027, 4028, 0};

  int node = res.getRandomNotMasterNodeId(rand());
  ndbout_c("node: %d", node);
  if (res.restartOneDbNode(node, true, true, true)) return NDBT_FAILED;

  Uint32 pos = 0;
  for (int i = 0; i < loops; i++) {
    while (errnos[pos] != 0) {
      ndbout_c("Testing err: %d", errnos[pos]);

      if (res.waitNodesNoStart(&node, 1)) return NDBT_FAILED;

      if (res.insertErrorInNode(node, 1000)) return NDBT_FAILED;

      if (res.insertErrorInNode(node, errnos[pos])) return NDBT_FAILED;

      int val2[] = {DumpStateOrd::CmvmiSetRestartOnErrorInsert, 3};
      if (res.dumpStateOneNode(node, val2, 2)) return NDBT_FAILED;

      res.startNodes(&node, 1);
      NdbSleep_SecSleep(3);
      pos++;
    }
    pos = 0;
  }

  if (res.waitNodesNoStart(&node, 1)) return NDBT_FAILED;

  res.startNodes(&node, 1);
  if (res.waitClusterStarted()) return NDBT_FAILED;

  return NDBT_OK;
}

int runBug27283(NDBT_Context *ctx, NDBT_Step *step) {
  int loops = ctx->getNumLoops();
  NdbRestarter res;

  if (res.getNumDbNodes() < 2) {
    g_err << "[SKIPPED] Test skipped. Requires at least 2 nodes" << endl;
    return NDBT_SKIPPED;
  }

  static const int errnos[] = {7181, 7182, 0};

  Uint32 pos = 0;
  for (Uint32 i = 0; i < (Uint32)loops; i++) {
    while (errnos[pos] != 0) {
      int master = res.getMasterNodeId();
      int next = res.getNextMasterNodeId(master);
      // int next2 = res.getNextMasterNodeId(next);

      // int node = (i & 1) ? next : next2;
      ndbout_c("Testing err: %d", errnos[pos]);
      if (res.insertErrorInNode(next, errnos[pos])) return NDBT_FAILED;

      NdbSleep_SecSleep(3);

      if (res.waitClusterStarted()) return NDBT_FAILED;

      pos++;
    }
    pos = 0;
  }

  return NDBT_OK;
}

int runBug27466(NDBT_Context *ctx, NDBT_Step *step) {
  int loops = ctx->getNumLoops();
  NdbRestarter res;

  if (res.getNumDbNodes() < 2) {
    g_err << "[SKIPPED] Test skipped. Requires at least 2 nodes" << endl;
    return NDBT_SKIPPED;
  }

  for (Uint32 i = 0; i < (Uint32)loops; i++) {
    int node1 = res.getDbNodeId(rand() % res.getNumDbNodes());
    int node2 = node1;
    while (node1 == node2) {
      node2 = res.getDbNodeId(rand() % res.getNumDbNodes());
    }

    ndbout_c("nodes %u %u", node1, node2);

    if (res.restartOneDbNode(node1, false, true, true)) return NDBT_FAILED;

    if (res.waitNodesNoStart(&node1, 1)) return NDBT_FAILED;

    int val2[] = {DumpStateOrd::CmvmiSetRestartOnErrorInsert, 1};
    if (res.dumpStateOneNode(node1, val2, 2)) return NDBT_FAILED;

    if (res.insertErrorInNode(node2, 8039)) return NDBT_FAILED;

    res.startNodes(&node1, 1);
    NdbSleep_SecSleep(3);
    if (res.waitNodesNoStart(&node1, 1)) return NDBT_FAILED;
    NdbSleep_SecSleep(5);  // Wait for delayed INCL_NODECONF to arrive

    res.startNodes(&node1, 1);
    if (res.waitClusterStarted()) return NDBT_FAILED;
    // Error is consumed only in one DBTC block.
    // Force error to be cleared in all DBTC instances.
    CHECK(res.insertErrorInNode(node2, 0) == 0, "Failed to clear insertError");
  }

  return NDBT_OK;
}

int runBug28023(NDBT_Context *ctx, NDBT_Step *step) {
  int loops = ctx->getNumLoops();
  int records = ctx->getNumRecords();
  Ndb *pNdb = GETNDB(step);
  NdbRestarter res;

  if (res.getNumDbNodes() < 2) {
    g_err << "[SKIPPED] Test skipped. Requires at least 2 nodes" << endl;
    return NDBT_SKIPPED;
  }

  HugoTransactions hugoTrans(*ctx->getTab());
  if (hugoTrans.loadTable(pNdb, records) != 0) {
    return NDBT_FAILED;
  }

  if (hugoTrans.clearTable(pNdb, records) != 0) {
    return NDBT_FAILED;
  }

  for (Uint32 i = 0; i < (Uint32)loops; i++) {
    int node1 = res.getDbNodeId(rand() % res.getNumDbNodes());

    if (res.restartOneDbNode2(
            node1, NdbRestarter::NRRF_ABORT | NdbRestarter::NRRF_NOSTART))
      return NDBT_FAILED;

    if (res.waitNodesNoStart(&node1, 1)) return NDBT_FAILED;

    if (hugoTrans.loadTable(pNdb, records) != 0) {
      return NDBT_FAILED;
    }

    if (hugoTrans.clearTable(pNdb, records) != 0) {
      return NDBT_FAILED;
    }

    res.startNodes(&node1, 1);
    if (res.waitClusterStarted()) return NDBT_FAILED;

    CHK_NDB_READY(pNdb);

    if (hugoTrans.loadTable(pNdb, records) != 0) {
      return NDBT_FAILED;
    }

    if (hugoTrans.scanUpdateRecords(pNdb, records) != 0) return NDBT_FAILED;

    if (hugoTrans.clearTable(pNdb, records) != 0) {
      return NDBT_FAILED;
    }
  }

  return NDBT_OK;
}

int runBug28717(NDBT_Context *ctx, NDBT_Step *step) {
  NdbRestarter res;

  if (res.getNumDbNodes() < 4) {
    g_err << "[SKIPPED] Test skipped. Requires at least 4 nodes" << endl;
    return NDBT_SKIPPED;
  }

  int master = res.getMasterNodeId();
  int node0 = res.getRandomNodePreferOtherNodeGroup(master, rand());
  int node1 = res.getRandomNodeSameNodeGroup(node0, rand());

  ndbout_c("master: %d node0: %d node1: %d", master, node0, node1);

  if (res.restartOneDbNode(node0, false, true, true)) {
    return NDBT_FAILED;
  }

  {
    int filter[] = {15, NDB_MGM_EVENT_CATEGORY_CHECKPOINT, 0};
    NdbLogEventHandle handle =
        ndb_mgm_create_logevent_handle(res.handle, filter);

    int dump[] = {DumpStateOrd::DihStartLcpImmediately};
    struct ndb_logevent event;

    for (Uint32 i = 0; i < 3; i++) {
      res.dumpStateOneNode(master, dump, 1);
      while (ndb_logevent_get_next(handle, &event, 0) >= 0 &&
             event.type != NDB_LE_LocalCheckpointStarted)
        ;
      while (ndb_logevent_get_next(handle, &event, 0) >= 0 &&
             event.type != NDB_LE_LocalCheckpointCompleted)
        ;
    }
  }

  if (res.waitNodesNoStart(&node0, 1)) return NDBT_FAILED;

  int val2[] = {DumpStateOrd::CmvmiSetRestartOnErrorInsert, 1};

  if (res.dumpStateOneNode(node0, val2, 2)) return NDBT_FAILED;

  if (res.insertErrorInNode(node0, 5010)) return NDBT_FAILED;

  if (res.insertErrorInNode(node1, 1001)) return NDBT_FAILED;

  if (res.startNodes(&node0, 1)) return NDBT_FAILED;

  NdbSleep_SecSleep(3);

  if (res.insertErrorInNode(node1, 0)) return NDBT_FAILED;

  if (res.waitNodesNoStart(&node0, 1)) return NDBT_FAILED;

  if (res.startNodes(&node0, 1)) return NDBT_FAILED;

  if (res.waitClusterStarted()) return NDBT_FAILED;

  return NDBT_OK;
}

static int f_master_failure[] = {7000, 7001, 7002, 7003, 7004, 7186,
                                 7187, 7188, 7189, 7190, 0};

static int f_participant_failure[] = {7005, 7006, 7007, 7008, 5000, 7228, 0};

int runerrors(NdbRestarter &res, NdbRestarter::NodeSelector sel,
              const int *errors) {
  for (Uint32 i = 0; errors[i]; i++) {
    int node = res.getNode(sel);

    int val2[] = {DumpStateOrd::CmvmiSetRestartOnErrorInsert, 1};
    if (res.dumpStateOneNode(node, val2, 2)) return NDBT_FAILED;

    ndbout << "node " << node << " err: " << errors[i] << endl;
    if (res.insertErrorInNode(node, errors[i])) return NDBT_FAILED;

    if (res.waitNodesNoStart(&node, 1) != 0) return NDBT_FAILED;

    res.startNodes(&node, 1);

    if (res.waitClusterStarted() != 0) return NDBT_FAILED;
  }
  return NDBT_OK;
}

int runGCP(NDBT_Context *ctx, NDBT_Step *step) {
  NdbRestarter res;
  int loops = ctx->getNumLoops();

  if (res.getNumDbNodes() < 2) {
    g_err << "[SKIPPED] Test skipped. Requires at least 2 nodes" << endl;
    return NDBT_SKIPPED;
  }

  if (res.getNumDbNodes() < 4) {
    /**
     * 7186++ is only usable for 4 nodes and above
     */
    Uint32 i;
    for (i = 0; f_master_failure[i] && f_master_failure[i] != 7186; i++)
      ;
    f_master_failure[i] = 0;
  }

  while (loops >= 0 && !ctx->isTestStopped()) {
    loops--;

#if 0
    if (runerrors(res, NdbRestarter::NS_NON_MASTER, f_participant_failure))
    {
      return NDBT_FAILED;
    }

    if (runerrors(res, NdbRestarter::NS_MASTER, f_participant_failure))
    {
      return NDBT_FAILED;
    }
#endif

    if (runerrors(res, NdbRestarter::NS_RANDOM, f_participant_failure)) {
      return NDBT_FAILED;
    }

    if (runerrors(res, NdbRestarter::NS_MASTER, f_master_failure)) {
      return NDBT_FAILED;
    }
  }
  ctx->stopTest();
  return NDBT_OK;
}

int runCommitAck(NDBT_Context *ctx, NDBT_Step *step) {
  int loops = ctx->getNumLoops();
  int records = ctx->getNumRecords();
  NdbRestarter restarter;
  Ndb *pNdb = GETNDB(step);

  if (records < 2) return NDBT_SKIPPED;
  if (restarter.getNumDbNodes() < 2) {
    g_err << "[SKIPPED] Test skipped. Requires at least 2 nodes" << endl;
    return NDBT_SKIPPED;
  }

  int trans_type = -1;
  NdbConnection *pCon;
  int node;
  while (loops--) {
    trans_type++;
    if (trans_type > 2) trans_type = 0;
    HugoTransactions hugoTrans(*ctx->getTab());
    switch (trans_type) {
      case 0:
        /*
          - load records less 1
        */
        g_info << "case 0\n";
        if (hugoTrans.loadTable(GETNDB(step), records - 1)) {
          return NDBT_FAILED;
        }
        break;
      case 1:
        /*
          - load 1 record
        */
        g_info << "case 1\n";
        if (hugoTrans.loadTable(GETNDB(step), 1)) {
          return NDBT_FAILED;
        }
        break;
      case 2:
        /*
          - load 1 record in the end
        */
        g_info << "case 2\n";
        {
          HugoOperations hugoOps(*ctx->getTab());
          if (hugoOps.startTransaction(pNdb)) abort();
          if (hugoOps.pkInsertRecord(pNdb, records - 1)) abort();
          if (hugoOps.execute_Commit(pNdb)) abort();
          if (hugoOps.closeTransaction(pNdb)) abort();
        }
        break;
      default:
        abort();
    }

    /* run transaction that should be tested */
    HugoOperations hugoOps(*ctx->getTab());
    if (hugoOps.startTransaction(pNdb)) return NDBT_FAILED;
    pCon = hugoOps.getTransaction();
    node = pCon->getConnectedNodeId();
    switch (trans_type) {
      case 0:
      case 1:
        /*
          insert records with ignore error
          - insert rows, some exist already
        */
        for (int i = 0; i < records; i++) {
          if (hugoOps.pkInsertRecord(pNdb, i)) goto err;
        }
        break;
      case 2:
        /*
          insert records with ignore error
          - insert rows, some exist already
        */
        for (int i = 0; i < records; i++) {
          if (hugoOps.pkInsertRecord(pNdb, i)) goto err;
        }
        break;
      default:
        abort();
    }

    /*
      insert error in ndb kernel (TC) that throws away acknowledge of commit
      and then die 5 seconds later
    */
    {
      if (restarter.insertErrorInNode(node, 8054)) goto err;
    }
    {
      int val2[] = {DumpStateOrd::CmvmiSetRestartOnErrorInsert, 1};
      if (restarter.dumpStateOneNode(node, val2, 2)) goto err;
    }

    /* execute transaction and verify return code */
    g_info << "  execute... hangs for 5 seconds\n";
    {
      const NdbOperation *first = pCon->getFirstDefinedOperation();
      int check = pCon->execute(Commit, AO_IgnoreError);
      const NdbError err = pCon->getNdbError();

      while (first) {
        const NdbError &err = first->getNdbError();
        g_info << "         error " << err.code << endl;
        first = pCon->getNextCompletedOperation(first);
      }

      int expected_commit_res[3] = {630, 630, 630};
      if (check == -1 || err.code != expected_commit_res[trans_type]) {
        g_err << "check == " << check << endl;
        g_err << "got error: " << err.code
              << " expected: " << expected_commit_res[trans_type] << endl;
        goto err;
      }
    }

    g_info << "  wait node nostart\n";
    if (restarter.waitNodesNoStart(&node, 1)) {
      g_err << "  wait node nostart failed\n";
      goto err;
    }

    /* close transaction */
    if (hugoOps.closeTransaction(pNdb)) return NDBT_FAILED;

    /* commit ack marker pools should be empty */
    g_info << "  dump pool status\n";
    {
      int dump[255];
      dump[0] = 2552;
      if (restarter.dumpStateAllNodes(dump, 1)) return NDBT_FAILED;
    }

    /* wait for cluster to come up again */
    g_info << "  wait cluster started\n";
    if (restarter.startNodes(&node, 1) ||
        restarter.waitNodesStarted(&node, 1)) {
      g_err << "Cluster failed to start\n";
      return NDBT_FAILED;
    }

    /* verify data */
    g_info << "  verifying\n";
    switch (trans_type) {
      case 0:
      case 1:
      case 2:
        /*
          insert records with ignore error
          - should have all records
        */
        if (hugoTrans.scanReadRecords(GETNDB(step), records, 0, 64) != 0) {
          return NDBT_FAILED;
        }
        break;
      default:
        abort();
    }

    /* cleanup for next round in loop */
    g_info << "  cleaning\n";
    if (hugoTrans.clearTable(GETNDB(step), records)) {
      return NDBT_FAILED;
    }
    continue;
  err:
    hugoOps.closeTransaction(pNdb);
    return NDBT_FAILED;
  }
  return NDBT_OK;
}

int max_cnt(int arr[], int cnt) {
  int res = 0;

  for (int i = 0; i < cnt; i++) {
    if (arr[i] > res) {
      res = arr[i];
    }
  }
  return res;
}

int runPnr(NDBT_Context *ctx, NDBT_Step *step) {
  int loops = ctx->getNumLoops();
  NdbRestarter res(0, &ctx->m_cluster_connection);
  bool lcp = ctx->getProperty("LCP", (unsigned)0);

  int nodegroups[ABS_MAX_NDB_NODES];
  std::memset(nodegroups, 0, sizeof(nodegroups));

  for (int i = 0; i < res.getNumDbNodes(); i++) {
    int node = res.getDbNodeId(i);
    int ng = res.getNodeGroup(node);
    if (ng != NDBT_NO_NODE_GROUP_ID) {
      nodegroups[ng]++;
    }
  }

  for (int i = 0; i < ABS_MAX_NDB_NODES; i++) {
    if (nodegroups[i] && nodegroups[i] == 1) {
      /**
       * nodegroup with only 1 member, can't run test
       */
      ctx->stopTest();
      return NDBT_SKIPPED;
    }
  }

  for (int i = 0; i < loops && ctx->isTestStopped() == false; i++) {
    if (lcp) {
      int lcpdump = DumpStateOrd::DihMinTimeBetweenLCP;
      res.dumpStateAllNodes(&lcpdump, 1);
    }

    int ng_copy[ABS_MAX_NDB_NODES];
    memcpy(ng_copy, nodegroups, sizeof(ng_copy));

    Vector<int> nodes;
    printf("restarting ");
    while (max_cnt(ng_copy, ABS_MAX_NDB_NODES) > 1) {
      int node = res.getNode(NdbRestarter::NS_RANDOM);
      if (res.getNodeGroup(node) == NDBT_NO_NODE_GROUP_ID) continue;
      bool found = false;
      for (Uint32 i = 0; i < nodes.size(); i++) {
        if (nodes[i] == node) {
          found = true;
          break;
        }
      }
      if (found) continue;
      int ng = res.getNodeGroup(node);
      if (ng_copy[ng] > 1) {
        printf("%u ", node);
        nodes.push_back(node);
        ng_copy[ng]--;
      }
    }
    printf("\n");

    int val2[] = {DumpStateOrd::CmvmiSetRestartOnErrorInsert, 1};
    for (Uint32 j = 0; j < nodes.size(); j++) {
      res.dumpStateOneNode(nodes[j], val2, 2);
    }

    int kill[] = {9999, 0};
    for (Uint32 j = 0; j < nodes.size(); j++) {
      res.dumpStateOneNode(nodes[j], kill, 2);
      if (res.waitNodesNoStart(nodes.getBase(), j + 1)) {
        printf("Failed wait nodes no start\n");
        return NDBT_FAILED;
      }
    }

    if (res.startNodes(nodes.getBase(), nodes.size())) {
      printf("Failed start nodes\n");
      return NDBT_FAILED;
    }

    if (res.waitClusterStarted()) {
      printf("Failed start cluster\n");
      return NDBT_FAILED;
    }
    printf("Success one loop\n");
  }

  ctx->stopTest();
  return NDBT_OK;
}

int runCreateBigTable(NDBT_Context *ctx, NDBT_Step *step) {
  const char *prefix = ctx->getProperty("PREFIX", "");
  NdbDictionary::Table tab = *ctx->getTab();
  BaseString tmp;
  tmp.assfmt("%s_%s", prefix, tab.getName());
  tab.setName(tmp.c_str());

  NdbDictionary::Dictionary *pDict = GETNDB(step)->getDictionary();
  int res = pDict->createTable(tab);
  if (res) {
    return NDBT_FAILED;
  }

  const NdbDictionary::Table *pTab = pDict->getTable(tmp.c_str());
  if (pTab == 0) {
    return NDBT_FAILED;
  }

  int bytes = tab.getRowSizeInBytes();
  int size = 50 * 1024 * 1024;  // 50Mb
  int rows = size / bytes;

  if (rows > 1000000) rows = 1000000;

  ndbout_c("Loading %u rows into %s", rows, tmp.c_str());
  Uint64 now = NdbTick_CurrentMillisecond();
  HugoTransactions hugoTrans(*pTab);
  int cnt = 0;
  do {
    hugoTrans.loadTableStartFrom(GETNDB(step), cnt, 10000);
    cnt += 10000;
  } while (cnt < rows &&
           (NdbTick_CurrentMillisecond() - now) < 180000);  // 180s
  ndbout_c("Loaded %u rows in %llums", cnt, NdbTick_CurrentMillisecond() - now);

  return NDBT_OK;
}

int runDropBigTable(NDBT_Context *ctx, NDBT_Step *step) {
  const char *prefix = ctx->getProperty("PREFIX", "");
  NdbDictionary::Table tab = *ctx->getTab();
  BaseString tmp;
  tmp.assfmt("%s_%s", prefix, tab.getName());
  GETNDB(step)->getDictionary()->dropTable(tmp.c_str());
  return NDBT_OK;
}

int runBug31525(NDBT_Context *ctx, NDBT_Step *step) {
  // int result = NDBT_OK;
  // int loops = ctx->getNumLoops();
  // int records = ctx->getNumRecords();
  // Ndb* pNdb = GETNDB(step);
  NdbRestarter res;

  if (res.getNumDbNodes() < 2) {
    g_err << "[SKIPPED] Test skipped. Requires at least 2 nodes" << endl;
    return NDBT_SKIPPED;
  }

  int nodes[2];
  nodes[0] = res.getMasterNodeId();
  nodes[1] = res.getNextMasterNodeId(nodes[0]);

  while (res.getNodeGroup(nodes[0]) != res.getNodeGroup(nodes[1])) {
    ndbout_c("Restarting %u as it not in same node group as %u", nodes[1],
             nodes[0]);
    if (res.restartOneDbNode(nodes[1], false, true, true)) return NDBT_FAILED;

    if (res.waitNodesNoStart(nodes + 1, 1)) return NDBT_FAILED;

    if (res.startNodes(nodes + 1, 1)) return NDBT_FAILED;

    if (res.waitClusterStarted()) return NDBT_FAILED;

    nodes[1] = res.getNextMasterNodeId(nodes[0]);
  }

  ndbout_c("nodes[0]: %u nodes[1]: %u", nodes[0], nodes[1]);

  int val = DumpStateOrd::DihMinTimeBetweenLCP;
  if (res.dumpStateAllNodes(&val, 1)) return NDBT_FAILED;

  int val2[] = {DumpStateOrd::CmvmiSetRestartOnErrorInsert, 1};
  if (res.dumpStateAllNodes(val2, 2)) return NDBT_FAILED;

  if (res.insertErrorInAllNodes(932)) return NDBT_FAILED;

  if (res.insertErrorInNode(nodes[1], 7192)) return NDBT_FAILED;

  if (res.insertErrorInNode(nodes[0], 7191)) return NDBT_FAILED;

  if (res.waitClusterNoStart()) return NDBT_FAILED;

  if (res.startAll()) return NDBT_FAILED;

  if (res.waitClusterStarted()) return NDBT_FAILED;

  if (res.restartOneDbNode(nodes[1], false, false, true)) return NDBT_FAILED;

  if (res.waitClusterStarted()) return NDBT_FAILED;

  return NDBT_OK;
}

int runBug31980(NDBT_Context *ctx, NDBT_Step *step) {
  // int result = NDBT_OK;
  // int loops = ctx->getNumLoops();
  // int records = ctx->getNumRecords();
  Ndb *pNdb = GETNDB(step);
  NdbRestarter res;

  if (res.getNumDbNodes() < 2) {
    g_err << "[SKIPPED] Test skipped. Requires at least 2 nodes" << endl;
    return NDBT_SKIPPED;
  }

  HugoOperations hugoOps(*ctx->getTab());
  if (hugoOps.startTransaction(pNdb) != 0) return NDBT_FAILED;

  if (hugoOps.pkInsertRecord(pNdb, 1) != 0) return NDBT_FAILED;

  if (hugoOps.execute_NoCommit(pNdb) != 0) return NDBT_FAILED;

  int transNode = hugoOps.getTransaction()->getConnectedNodeId();
  int val2[] = {DumpStateOrd::CmvmiSetRestartOnErrorInsert, 1};

  if (res.dumpStateOneNode(transNode, val2, 2)) {
    return NDBT_FAILED;
  }

  if (res.insertErrorInNode(transNode, 8055)) {
    return NDBT_FAILED;
  }

  hugoOps.execute_Commit(pNdb);  // This should hang/fail

  if (res.waitNodesNoStart(&transNode, 1)) return NDBT_FAILED;

  if (res.startNodes(&transNode, 1)) return NDBT_FAILED;

  if (res.waitClusterStarted()) return NDBT_FAILED;

  return NDBT_OK;
}

int runBug32160(NDBT_Context *ctx, NDBT_Step *step) {
  // int result = NDBT_OK;
  // int loops = ctx->getNumLoops();
  // int records = ctx->getNumRecords();
  // Ndb* pNdb = GETNDB(step);
  NdbRestarter res;

  if (res.getNumDbNodes() < 2) {
    g_err << "[SKIPPED] Test skipped. Requires at least 2 nodes" << endl;
    return NDBT_SKIPPED;
  }

  int master = res.getMasterNodeId();
  int next = res.getNextMasterNodeId(master);

  if (res.insertErrorInNode(next, 7194)) {
    return NDBT_FAILED;
  }

  int val2[] = {DumpStateOrd::CmvmiSetRestartOnErrorInsert, 1};
  if (res.dumpStateOneNode(master, val2, 2)) return NDBT_FAILED;

  if (res.insertErrorInNode(master, 7193)) return NDBT_FAILED;

  int val3[] = {7099};
  if (res.dumpStateOneNode(master, val3, 1)) return NDBT_FAILED;

  if (res.waitNodesNoStart(&master, 1)) return NDBT_FAILED;

  if (res.startNodes(&master, 1)) return NDBT_FAILED;

  if (res.waitClusterStarted()) return NDBT_FAILED;

  return NDBT_OK;
}

int runBug32922(NDBT_Context *ctx, NDBT_Step *step) {
  // int result = NDBT_OK;
  int loops = ctx->getNumLoops();
  // int records = ctx->getNumRecords();
  // Ndb* pNdb = GETNDB(step);
  NdbRestarter res;

  if (res.getNumDbNodes() < 2) {
    g_err << "[SKIPPED] Test skipped. Requires at least 2 nodes" << endl;
    return NDBT_SKIPPED;
  }

  while (loops--) {
    int master = res.getMasterNodeId();

    int victim = 32768;
    for (Uint32 i = 0; i < (Uint32)res.getNumDbNodes(); i++) {
      int node = res.getDbNodeId(i);
      if (node != master && node < victim) victim = node;
    }

    int val2[] = {DumpStateOrd::CmvmiSetRestartOnErrorInsert, 1};
    if (res.dumpStateOneNode(victim, val2, 2)) return NDBT_FAILED;

    if (res.insertErrorInNode(master, 7200)) return NDBT_FAILED;

    if (res.waitNodesNoStart(&victim, 1)) return NDBT_FAILED;

    if (res.startNodes(&victim, 1)) return NDBT_FAILED;

    if (res.waitClusterStarted()) return NDBT_FAILED;
  }

  return NDBT_OK;
}

int runBug34216(NDBT_Context *ctx, NDBT_Step *step) {
  int result = NDBT_OK;
  int loops = ctx->getNumLoops();
  NdbRestarter restarter;
  int i = 0;
  int lastId = 0;
  HugoOperations hugoOps(*ctx->getTab());
  int records = ctx->getNumRecords();
  Ndb *pNdb = GETNDB(step);

  if (restarter.getNumDbNodes() < 2) {
    g_err << "[SKIPPED] Test skipped. Requires at least 2 nodes" << endl;
    ctx->stopTest();
    return NDBT_SKIPPED;
  }

  if (restarter.waitClusterStarted() != 0) {
    g_err << "Cluster failed to start" << endl;
    return NDBT_FAILED;
  }

#ifdef NDB_USE_GET_ENV
  char buf[100];
  const char *off = NdbEnv_GetEnv("NDB_ERR_OFFSET", buf, sizeof(buf));
#else
  const char *off = NULL;
#endif
  int offset = off ? atoi(off) : 0;
  int place = 0;
  int ret_code = 0;

  while (i < loops && result != NDBT_FAILED && !ctx->isTestStopped()) {
    if (i > 0 && ctx->closeToTimeout(100 / loops)) break;

    CHK_NDB_READY(pNdb);

    int id = lastId % restarter.getNumDbNodes();
    int nodeId = restarter.getDbNodeId(id);
    int err = 5048 + ((i + offset) % 2);

    int val2[] = {DumpStateOrd::CmvmiSetRestartOnErrorInsert, 1};

    if ((ret_code = hugoOps.startTransaction(pNdb)) != 0) {
      place = 1;
      goto err;
    }

    nodeId = hugoOps.getTransaction()->getConnectedNodeId();
    ndbout << "Restart node " << nodeId << " " << err << endl;

    if (restarter.dumpStateOneNode(nodeId, val2, 2)) {
      g_err << "Failed to dumpStateOneNode" << endl;
      return NDBT_FAILED;
    }

    const Uint32 tableId = ctx->getTab()->getTableId();
    if (restarter.insertError2InNode(nodeId, err, tableId) != 0) {
      g_err << "Failed to restartNextDbNode" << endl;
      result = NDBT_FAILED;
      break;
    }

    if (restarter.insertErrorInNode(nodeId, 8057) != 0) {
      g_err << "Failed to insert error 8057" << endl;
      result = NDBT_FAILED;
      break;
    }

    int rows = 25;
    if (rows > records) rows = records;

    int batch = 1;
    int row = (records - rows) ? rand() % (records - rows) : 0;
    if (row + rows > records) row = records - row;

    /**
     * We should really somehow check that one of the 25 rows
     *   resides in the node we're targeting
     */
    for (int r = row; r < row + rows; r++) {
      if ((ret_code = hugoOps.pkUpdateRecord(pNdb, r, batch, rand())) != 0) {
        place = 2;
        goto err;
      }

      for (int l = 1; l < 5; l++) {
        if ((ret_code = hugoOps.execute_NoCommit(pNdb)) != 0) {
          place = 3;
          goto err;
        }

        if ((ret_code = hugoOps.pkUpdateRecord(pNdb, r, batch, rand())) != 0) {
          place = 4;
          goto err;
        }
      }
    }

    hugoOps.execute_Commit(pNdb);
    hugoOps.closeTransaction(pNdb);

    if (restarter.waitNodesNoStart(&nodeId, 1)) {
      g_err << "Failed to waitNodesNoStart" << endl;
      result = NDBT_FAILED;
      break;
    }

    if (restarter.startNodes(&nodeId, 1)) {
      g_err << "Failed to startNodes" << endl;
      result = NDBT_FAILED;
      break;
    }

    if (restarter.waitClusterStarted() != 0) {
      g_err << "Cluster failed to start" << endl;
      result = NDBT_FAILED;
      break;
    }

    lastId++;
    i++;
  }

  ctx->stopTest();

  return result;
err:
  g_err << "Failed with error = " << ret_code << " in place " << place << endl;
  return NDBT_FAILED;
}

int runNF_commit(NDBT_Context *ctx, NDBT_Step *step) {
  int result = NDBT_OK;
  int loops = ctx->getNumLoops();
  NdbRestarter restarter(0, &ctx->m_cluster_connection);
  if (restarter.getNumDbNodes() < 2) {
    g_err << "[SKIPPED] Test skipped. Requires at least 2 nodes" << endl;
    ctx->stopTest();
    return NDBT_SKIPPED;
  }

  if (restarter.waitClusterStarted() != 0) {
    g_err << "Cluster failed to start" << endl;
    return NDBT_FAILED;
  }

  int i = 0;
  while (i < loops && result != NDBT_FAILED && !ctx->isTestStopped()) {
    int nodeId = restarter.getDbNodeId(rand() % restarter.getNumDbNodes());
    int err = 5048;

    ndbout << "Restart node " << nodeId << " " << err << endl;

    int val2[] = {DumpStateOrd::CmvmiSetRestartOnErrorInsert, 1};
    if (restarter.dumpStateOneNode(nodeId, val2, 2)) return NDBT_FAILED;

    if (restarter.insertErrorInNode(nodeId, err) != 0) {
      g_err << "Failed to restartNextDbNode" << endl;
      result = NDBT_FAILED;
      break;
    }

    if (restarter.waitNodesNoStart(&nodeId, 1)) {
      g_err << "Failed to waitNodesNoStart" << endl;
      result = NDBT_FAILED;
      break;
    }

    if (restarter.startNodes(&nodeId, 1)) {
      g_err << "Failed to startNodes" << endl;
      result = NDBT_FAILED;
      break;
    }

    if (restarter.waitClusterStarted() != 0) {
      g_err << "Cluster failed to start" << endl;
      result = NDBT_FAILED;
      break;
    }

    i++;
  }

  ctx->stopTest();

  return result;
}

int runBug34702(NDBT_Context *ctx, NDBT_Step *step) {
  // int result = NDBT_OK;
  int loops = ctx->getNumLoops();
  // int records = ctx->getNumRecords();
  // Ndb* pNdb = GETNDB(step);
  NdbRestarter res;

  if (res.getNumDbNodes() < 2) {
    g_err << "[SKIPPED] Test skipped. Requires at least 2 nodes" << endl;
    return NDBT_SKIPPED;
  }

  /* Account for 3 tests per loop */
  loops = (loops + 2) / 3;

  while (loops > 0) {
    loops--;
    for (Uint32 i = 0; i <= 2; i++) {
      int victim = res.getDbNodeId(rand() % res.getNumDbNodes());
      res.restartOneDbNode(victim,
                           /** initial */ true,
                           /** nostart */ true,
                           /** abort   */ true);

      if (res.waitNodesNoStart(&victim, 1)) return NDBT_FAILED;

      if (i == 0) {
        res.insertErrorInAllNodes(7204);
      } else if (i == 1) {
        res.insertErrorInAllNodes(7245);
      } else if (i == 2) {
        res.insertErrorInAllNodes(7246);
      }

      res.insertErrorInNode(victim, 7203);

      res.startNodes(&victim, 1);

      if (res.waitClusterStarted()) return NDBT_FAILED;
    }
  }
  return NDBT_OK;
}

int runMNF(NDBT_Context *ctx, NDBT_Step *step) {
  // int result = NDBT_OK;
  NdbRestarter res;
  int numDbNodes = res.getNumDbNodes();
  getNodeGroups(res);
  int num_replicas = (numDbNodes - numNoNodeGroups) / numNodeGroups;

  if (res.getNumDbNodes() < 2 || num_replicas < 2) {
    g_err << "[SKIPPED] Test skipped. Requires at least 2 nodes & replicas"
          << endl;
    return NDBT_SKIPPED;
  }

  Vector<int> part0;  // One node per ng
  Vector<int> part1;  // One node per ng
  Vector<int> part2;  // One node per ng
  Vector<int> part3;  // One node per ng
  Bitmask<255> part0mask;
  Bitmask<255> part1mask;
  Bitmask<255> part2mask;
  Bitmask<255> part3mask;
  Uint32 ng_count[MAX_NDB_NODE_GROUPS];
  std::memset(ng_count, 0, sizeof(ng_count));

  for (int i = 0; i < res.getNumDbNodes(); i++) {
    int nodeId = res.getDbNodeId(i);
    int ng = res.getNodeGroup(nodeId);
    if (ng == NDBT_NO_NODE_GROUP_ID) continue;
    if (ng_count[ng] == 0) {
      part0.push_back(nodeId);
      part0mask.set(nodeId);
    } else if (ng_count[ng] == 1) {
      part1.push_back(nodeId);
      part1mask.set(nodeId);
    } else if (ng_count[ng] == 2) {
      part2.push_back(nodeId);
      part2mask.set(nodeId);
    } else if (ng_count[ng] == 3) {
      part3.push_back(nodeId);
      part3mask.set(nodeId);
    } else {
      ndbout_c("Too many replicas");
      return NDBT_FAILED;
    }
    ng_count[ng]++;
  }

  printf("part0: ");
  for (unsigned i = 0; i < part0.size(); i++) printf("%u ", part0[i]);
  printf("\n");

  printf("part1: ");
  for (unsigned i = 0; i < part1.size(); i++) printf("%u ", part1[i]);
  printf("\n");

  printf("part2: ");
  for (unsigned i = 0; i < part2.size(); i++) printf("%u ", part2[i]);
  printf("\n");

  printf("part3: ");
  for (unsigned i = 0; i < part3.size(); i++) printf("%u ", part3[i]);
  printf("\n");

  int loops = ctx->getNumLoops();
  while (loops-- && !ctx->isTestStopped()) {
    int cnt, *nodes;
    int master = res.getMasterNodeId();
    int nextMaster = res.getNextMasterNodeId(master);
    bool obsolete_error = false;

    bool cmf = false;  // true if both master and nextMaster will crash
    if (part0mask.get(master) && part0mask.get(nextMaster)) {
      cmf = true;
      cnt = part0.size();
      nodes = part0.getBase();
      printf("restarting part0");
    } else if (part1mask.get(master) && part1mask.get(nextMaster)) {
      cmf = true;
      cnt = part1.size();
      nodes = part1.getBase();
      printf("restarting part1");
    } else if (part2mask.get(master) && part2mask.get(nextMaster)) {
      cmf = true;
      cnt = part2.size();
      nodes = part2.getBase();
      printf("restarting part2");
    } else if (part3mask.get(master) && part3mask.get(nextMaster)) {
      cmf = true;
      cnt = part3.size();
      nodes = part3.getBase();
      printf("restarting part3");
    } else {
      cmf = false;
      if (loops & 1) {
        cnt = part0.size();
        nodes = part0.getBase();
        printf("restarting part0");
      } else {
        cnt = part1.size();
        nodes = part1.getBase();
        printf("restarting part1");
      }
    }

    int val2[] = {DumpStateOrd::CmvmiSetRestartOnErrorInsert, 1};
    for (int i = 0; i < cnt; i++)
      if (res.dumpStateOneNode(nodes[i], val2, 2)) return NDBT_FAILED;

    int type = loops;
#ifdef NDB_USE_GET_ENV
    char buf[100];
    if (NdbEnv_GetEnv("MNF", buf, sizeof(buf))) {
      type = atoi(buf);
    }
#endif
    if (cmf) {
      type = type % 7;
    } else {
      type = type % 4;
    }
    ndbout_c(" type: %u (cmf: %u)", type, cmf);
    switch (type) {
      case 0:
        for (int i = 0; i < cnt; i++) {
          if (res.restartOneDbNode(nodes[i],
                                   /** initial */ false,
                                   /** nostart */ true,
                                   /** abort   */ true))
            return NDBT_FAILED;

          NdbSleep_MilliSleep(10);
        }
        break;
      case 1:
        for (int i = 0; i < cnt; i++) {
          if (res.restartOneDbNode(nodes[i],
                                   /** initial */ false,
                                   /** nostart */ true,
                                   /** abort   */ true))
            return NDBT_FAILED;
        }
        break;
      case 2:
        for (int i = 0; i < cnt; i++) {
          res.insertErrorInNode(nodes[i], 8058);
        }
        res.restartOneDbNode(nodes[0],
                             /** initial */ false,
                             /** nostart */ true,
                             /** abort   */ true);
        break;
      case 3:
        for (int i = 0; i < cnt; i++) {
          res.insertErrorInNode(nodes[i], 8059);
        }
        res.restartOneDbNode(nodes[0],
                             /** initial */ false,
                             /** nostart */ true,
                             /** abort   */ true);
        break;
      case 4: {
        for (int i = 0; i < cnt; i++) {
          if (res.getNextMasterNodeId(master) == nodes[i])
            res.insertErrorInNode(nodes[i], 7180);
          else
            res.insertErrorInNode(nodes[i], 7205);
        }

        int lcp = 7099;
        res.insertErrorInNode(master, 7193);
        res.dumpStateOneNode(master, &lcp, 1);
        break;
      }
      case 5: {
        for (int i = 0; i < cnt; i++) {
          res.insertErrorInNode(nodes[i], 7206);
        }

        int lcp = 7099;
        res.insertErrorInNode(master, 7193);
        res.dumpStateOneNode(master, &lcp, 1);

        obsolete_error = true;
        break;
      }
      case 6: {
        for (int i = 0; i < cnt; i++) {
          res.insertErrorInNode(nodes[i], 5008);
        }

        int lcp = 7099;
        res.insertErrorInNode(master, 7193);
        res.dumpStateOneNode(master, &lcp, 1);

        obsolete_error = true;
        break;
      }
    }

    /**
     * Note: After version >= 7.4.3, the EMPTY_LCP protocol
     * tested by case 5 & 6 above has become obsolete.
     * Thus, the error insert 7206 / 5008 in all nodes
     * has no effect in case 5 & 6
     * (EMPTY_LCP code still kept for backward compat.)
     * -> Only master node is now killed by error 7193 insert,
     *    and test below now verify that EMPTY_LCP not
     *    being used.
     *
     * Test will fail if mixing versions with and
     * without EMPTY_LCP in use.
     */
    if (obsolete_error)  // Error no longer in use, only master will crash
    {
      if (res.waitNodesNoStart(&master, 1)) return NDBT_FAILED;

      if (res.startNodes(&master, 1)) return NDBT_FAILED;

    } else {
      if (res.waitNodesNoStart(nodes, cnt)) return NDBT_FAILED;

      if (res.startNodes(nodes, cnt)) return NDBT_FAILED;
    }

    if (res.waitClusterStarted()) return NDBT_FAILED;

    if (obsolete_error)  // Error never cleared nor node restarted
    {
      /*
       * For obsolete error inserts, error is never cleared nor node
       * restarted.  Clearing those here after test case succeeded.
       */
      for (int i = 0; i < cnt; i++) {
        if (nodes[i] == master) continue;
        res.insertErrorInNode(nodes[i], 0);
      }
    }
  }

  ctx->stopTest();
  return NDBT_OK;
}

int runBug36199(NDBT_Context *ctx, NDBT_Step *step) {
  NdbRestarter res;

  if (res.getNumNodeGroups() < 2) {
    g_err << "[SKIPPED] Test requires at least 2 node groups." << endl;
    return NDBT_SKIPPED;
  }
  if (res.getMaxConcurrentNodeFailures() < 2) {
    g_err << "[SKIPPED] Configuration cannot handle 2 node failures." << endl;
    return NDBT_SKIPPED;
  }

  int master = res.getMasterNodeId();
  int nextMaster = res.getNextMasterNodeId(master);
  int victim = res.getRandomNodeSameNodeGroup(nextMaster, rand());
  if (victim == master) {
    victim = res.getRandomNodeOtherNodeGroup(nextMaster, rand());
  }
  require(victim != -1);

  ndbout_c("master: %u next master: %u victim: %u", master, nextMaster, victim);

  int val2[] = {DumpStateOrd::CmvmiSetRestartOnErrorInsert, 1};
  res.dumpStateOneNode(master, val2, 2);
  res.dumpStateOneNode(victim, val2, 2);

  res.insertErrorInNode(victim, 7205);
  res.insertErrorInNode(master, 7014);
  int lcp = 7099;
  res.dumpStateOneNode(master, &lcp, 1);

  int nodes[2];
  nodes[0] = master;
  nodes[1] = victim;
  if (res.waitNodesNoStart(nodes, 2)) {
    return NDBT_FAILED;
  }

  if (res.startNodes(nodes, 2)) {
    return NDBT_FAILED;
  }

  if (res.waitClusterStarted()) return NDBT_FAILED;

  return NDBT_OK;
}

int runBug36246(NDBT_Context *ctx, NDBT_Step *step) {
  NdbRestarter res;
  Ndb *pNdb = GETNDB(step);

  if (res.getNumNodeGroups() < 2) {
    g_err << "[SKIPPED] Test requires at least 2 node groups." << endl;
    return NDBT_SKIPPED;
  }
  if (res.getMaxConcurrentNodeFailures() < 2) {
    g_err << "[SKIPPED] Configuration cannot handle 2 node failures." << endl;
    return NDBT_SKIPPED;
  }

  HugoOperations hugoOps(*ctx->getTab());
restartloop:
  CHK_NDB_READY(pNdb);
  int tryloop = 0;
  int master = res.getMasterNodeId();
  int nextMaster = res.getNextMasterNodeId(master);

loop:
  if (hugoOps.startTransaction(pNdb) != 0) return NDBT_FAILED;

  if (hugoOps.pkUpdateRecord(pNdb, 1, 1) != 0) return NDBT_FAILED;

  if (hugoOps.execute_NoCommit(pNdb) != 0) return NDBT_FAILED;

  int victim = hugoOps.getTransaction()->getConnectedNodeId();
  printf("master: %u nextMaster: %u victim: %u", master, nextMaster, victim);
  if (victim == master || victim == nextMaster ||
      res.getNodeGroup(victim) == res.getNodeGroup(master) ||
      res.getNodeGroup(victim) == res.getNodeGroup(nextMaster)) {
    hugoOps.execute_Rollback(pNdb);
    hugoOps.closeTransaction(pNdb);
    tryloop++;
    if (tryloop == 10) {
      ndbout_c(" -> restarting next master: %u", nextMaster);
      res.restartOneDbNode(nextMaster,
                           /** initial */ false,
                           /** nostart */ true,
                           /** abort   */ true);

      res.waitNodesNoStart(&nextMaster, 1);
      res.startNodes(&nextMaster, 1);
      if (res.waitClusterStarted()) return NDBT_FAILED;
      goto restartloop;
    } else {
      ndbout_c(" -> loop");
      goto loop;
    }
  }
  ndbout_c(" -> go go gadget skates");

  int val2[] = {DumpStateOrd::CmvmiSetRestartOnErrorInsert, 1};
  res.dumpStateOneNode(master, val2, 2);
  res.dumpStateOneNode(victim, val2, 2);

  res.insertErrorInNode(master, 8060);
  res.insertErrorInNode(victim, 9999);

  int nodes[2];
  nodes[0] = master;
  nodes[1] = victim;
  if (res.waitNodesNoStart(nodes, 2)) {
    return NDBT_FAILED;
  }

  if (res.startNodes(nodes, 2)) {
    return NDBT_FAILED;
  }

  if (res.waitClusterStarted()) return NDBT_FAILED;

  CHK_NDB_READY(pNdb);

  hugoOps.execute_Rollback(pNdb);
  hugoOps.closeTransaction(pNdb);

  return NDBT_OK;
}

int runBug36247(NDBT_Context *ctx, NDBT_Step *step) {
  NdbRestarter res;

  if (res.getNumNodeGroups() < 2) {
    g_err << "[SKIPPED] Test requires at least 2 node groups." << endl;
    return NDBT_SKIPPED;
  }
  if (res.getMaxConcurrentNodeFailures() < 2) {
    g_err << "[SKIPPED] Configuration cannot handle 2 node failures." << endl;
    return NDBT_SKIPPED;
  }

  Ndb *pNdb = GETNDB(step);
  HugoOperations hugoOps(*ctx->getTab());

restartloop:
  CHK_NDB_READY(pNdb);
  int tryloop = 0;
  int master = res.getMasterNodeId();
  int nextMaster = res.getNextMasterNodeId(master);

loop:
  if (hugoOps.startTransaction(pNdb) != 0) return NDBT_FAILED;

  if (hugoOps.pkUpdateRecord(pNdb, 1, 100) != 0) return NDBT_FAILED;

  if (hugoOps.execute_NoCommit(pNdb) != 0) return NDBT_FAILED;

  int victim = hugoOps.getTransaction()->getConnectedNodeId();
  printf("master: %u nextMaster: %u victim: %u", master, nextMaster, victim);
  if (victim == master || victim == nextMaster ||
      res.getNodeGroup(victim) == res.getNodeGroup(master) ||
      res.getNodeGroup(victim) == res.getNodeGroup(nextMaster)) {
    hugoOps.execute_Rollback(pNdb);
    hugoOps.closeTransaction(pNdb);
    tryloop++;
    if (tryloop == 10) {
      ndbout_c(" -> restarting next master: %u", nextMaster);
      res.restartOneDbNode(nextMaster,
                           /** initial */ false,
                           /** nostart */ true,
                           /** abort   */ true);

      res.waitNodesNoStart(&nextMaster, 1);
      res.startNodes(&nextMaster, 1);
      if (res.waitClusterStarted()) return NDBT_FAILED;
      goto restartloop;
    } else {
      ndbout_c(" -> loop");
      goto loop;
    }
  }
  ndbout_c(" -> go go gadget skates");

  int val2[] = {DumpStateOrd::CmvmiSetRestartOnErrorInsert, 1};
  res.dumpStateOneNode(master, val2, 2);
  res.dumpStateOneNode(victim, val2, 2);

  int err5050[] = {5050};
  res.dumpStateAllNodes(err5050, 1);

  res.insertErrorInNode(victim, 9999);

  int nodes[2];
  nodes[0] = master;
  nodes[1] = victim;
  if (res.waitNodesNoStart(nodes, 2)) {
    return NDBT_FAILED;
  }

  if (res.startNodes(nodes, 2)) {
    return NDBT_FAILED;
  }

  if (res.waitClusterStarted()) return NDBT_FAILED;
  CHK_NDB_READY(pNdb);
  hugoOps.execute_Rollback(pNdb);
  hugoOps.closeTransaction(pNdb);

  return NDBT_OK;
}

int runBug36276(NDBT_Context *ctx, NDBT_Step *step) {
  /**
   * This test case was introduced to test the EMPTY_LCP protocol.
   * This protocol was removed in 7.4, so now this function simply
   * tests shooting down the master node at the end phases of an LCP.
   */
  // int result = NDBT_OK;
  // int loops = ctx->getNumLoops();
  NdbRestarter res;
  // Ndb* pNdb = GETNDB(step);

  if (res.getNumDbNodes() < 4) {
    g_err << "[SKIPPED] Test skipped. Requires at least 4 nodes" << endl;
    return NDBT_SKIPPED;
  }
  if (res.getNumNodeGroups() < 2) {
    g_err << "[SKIPPED] Test requires at least 2 node groups." << endl;
    return NDBT_SKIPPED;
  }

  int master = res.getMasterNodeId();
  int nextMaster = res.getNextMasterNodeId(master);
  int victim = res.getRandomNodeSameNodeGroup(nextMaster, rand());
  if (victim == master) {
    victim = res.getRandomNodeOtherNodeGroup(nextMaster, rand());
  }
  require(victim != -1);  // having tried both same group and other group

  ndbout_c("master: %u nextMaster: %u victim: %u", master, nextMaster, victim);

  int val2[] = {DumpStateOrd::CmvmiSetRestartOnErrorInsert, 1};
  res.dumpStateOneNode(master, val2, 2);
  res.insertErrorInNode(victim, 7209);

  int lcp = 7099;
  res.dumpStateOneNode(master, &lcp, 1);

  if (res.waitNodesNoStart(&master, 1)) {
    return NDBT_FAILED;
  }

  if (res.startNodes(&master, 1)) {
    return NDBT_FAILED;
  }

  if (res.waitClusterStarted()) return NDBT_FAILED;

  return NDBT_OK;
}

int runBug36245(NDBT_Context *ctx, NDBT_Step *step) {
  NdbRestarter res;
  Ndb *pNdb = GETNDB(step);

  if (res.getNumNodeGroups() < 2) {
    g_err << "[SKIPPED] Test requires at least 2 node groups." << endl;
    return NDBT_SKIPPED;
  }
  if (res.getMaxConcurrentNodeFailures() < 2) {
    g_err << "[SKIPPED] Configuration cannot handle 2 node failures." << endl;
    return NDBT_SKIPPED;
  }

  /**
   * Make sure master and nextMaster is in different node groups
   */
loop1:
  CHK_NDB_READY(pNdb);
  int master = res.getMasterNodeId();
  int nextMaster = res.getNextMasterNodeId(master);

  printf("master: %u nextMaster: %u", master, nextMaster);
  if (res.getNodeGroup(master) == res.getNodeGroup(nextMaster)) {
    ndbout_c(" -> restarting next master: %u", nextMaster);
    res.restartOneDbNode(nextMaster,
                         /** initial */ false,
                         /** nostart */ true,
                         /** abort   */ true);

    res.waitNodesNoStart(&nextMaster, 1);
    res.startNodes(&nextMaster, 1);
    if (res.waitClusterStarted()) {
      ndbout_c("cluster didnt restart!!");
      return NDBT_FAILED;
    }
    goto loop1;
  }
  ndbout_c(" -> go go gadget skates");

  int val2[] = {DumpStateOrd::CmvmiSetRestartOnErrorInsert, 1};
  res.dumpStateOneNode(master, val2, 2);
  res.dumpStateOneNode(nextMaster, val2, 2);

  res.insertErrorInNode(master, 8063);
  res.insertErrorInNode(nextMaster, 936);

  int err = 0;
  HugoOperations hugoOps(*ctx->getTab());

  if ((err = hugoOps.startTransaction(pNdb, master, 0)) != 0) {
    ndbout_c("failed to start transaction: %u", err);
    return NDBT_FAILED;
  }

  int victim = hugoOps.getTransaction()->getConnectedNodeId();
  if (victim != master) {
    ndbout_c("ERR: transnode: %u != master: %u -> loop", victim, master);
    hugoOps.closeTransaction(pNdb);
    return NDBT_FAILED;
  }

  if ((err = hugoOps.pkUpdateRecord(pNdb, 1)) != 0) {
    ndbout_c("failed to update: %u", err);
    return NDBT_FAILED;
  }

  if ((err = hugoOps.execute_Commit(pNdb)) != 4010) {
    ndbout_c("incorrect error code: %u", err);
    return NDBT_FAILED;
  }
  hugoOps.closeTransaction(pNdb);

  int nodes[2];
  nodes[0] = master;
  nodes[1] = nextMaster;
  if (res.waitNodesNoStart(nodes, 2)) {
    return NDBT_FAILED;
  }

  if (res.startNodes(nodes, 2)) {
    return NDBT_FAILED;
  }

  if (res.waitClusterStarted()) return NDBT_FAILED;

  return NDBT_OK;
}

int runHammer(NDBT_Context *ctx, NDBT_Step *step) {
  int records = ctx->getNumRecords();
  Ndb *pNdb = GETNDB(step);
  HugoOperations hugoOps(*ctx->getTab());
  while (!ctx->isTestStopped()) {
    int r = rand() % records;
    if (hugoOps.startTransaction(pNdb) != 0) continue;

    if ((rand() % 100) < 50) {
      if (hugoOps.pkUpdateRecord(pNdb, r, 1, rand()) != 0) goto err;
    } else {
      if (hugoOps.pkWriteRecord(pNdb, r, 1, rand()) != 0) goto err;
    }

    if (hugoOps.execute_NoCommit(pNdb) != 0) goto err;

    if (hugoOps.pkDeleteRecord(pNdb, r, 1) != 0) goto err;

    if (hugoOps.execute_NoCommit(pNdb) != 0) goto err;

    if ((rand() % 100) < 50) {
      if (hugoOps.pkInsertRecord(pNdb, r, 1, rand()) != 0) goto err;
    } else {
      if (hugoOps.pkWriteRecord(pNdb, r, 1, rand()) != 0) goto err;
    }

    if ((rand() % 100) < 90) {
      hugoOps.execute_Commit(pNdb);
    } else {
    err:
      hugoOps.execute_Rollback(pNdb);
    }

    hugoOps.closeTransaction(pNdb);
  }
  return NDBT_OK;
}

int runMixedLoad(NDBT_Context *ctx, NDBT_Step *step) {
  int res = 0;
  int records = ctx->getNumRecords();
  Ndb *pNdb = GETNDB(step);
  HugoOperations hugoOps(*ctx->getTab());
  unsigned id = (unsigned)rand();
  while (!ctx->isTestStopped()) {
    if (ctx->getProperty("Pause", (Uint32)0)) {
      ndbout_c("thread %u stopped", id);
      ctx->sync_down("WaitThreads");
      while (ctx->getProperty("Pause", (Uint32)0) && !ctx->isTestStopped())
        NdbSleep_MilliSleep(15);

      if (ctx->isTestStopped()) break;
      ndbout_c("thread %u continue", id);
    }

    if ((res = hugoOps.startTransaction(pNdb)) != 0) {
      if (res == 4009) return NDBT_FAILED;
      continue;
    }
    // Check actual node id of transaction
    NdbConnection *pCon = hugoOps.getTransaction();
    NodeId nodeid = pCon->getConnectedNodeId();
    ndbout_c("thread %u started transaction on node %u", id, nodeid);

    for (int i = 0; i < 10; i++) {
      int r = rand() % records;
      if ((rand() % 100) < 50) {
        if (hugoOps.pkUpdateRecord(pNdb, r, 1, rand()) != 0) goto err;
      } else {
        if (hugoOps.pkWriteRecord(pNdb, r, 1, rand()) != 0) goto err;
      }
    }

    if ((rand() % 100) < 90) {
      ndbout_c("thread %u commit transaction on node %u", id, nodeid);
      res = hugoOps.execute_Commit(pNdb);
    } else {
    err:
      ndbout_c("thread %u rollback transaction on node %u", id, nodeid);
      res = hugoOps.execute_Rollback(pNdb);
    }

    hugoOps.closeTransaction(pNdb);

    if (res == 4009) {
      return NDBT_FAILED;
    }
  }
  return NDBT_OK;
}

int runBug41295(NDBT_Context *ctx, NDBT_Step *step) {
  NdbRestarter res;

  if (res.getNumDbNodes() < 2) {
    g_err << "[SKIPPED] Test skipped. Requires at least 2 nodes" << endl;
    ctx->stopTest();
    return NDBT_SKIPPED;
  }

  int leak = 4002;
  const int cases = 1;
  int loops = ctx->getNumLoops();
  if (loops <= cases) loops = cases + 1;

  int hit_error_injection = 0;
  for (int i = 0; i < loops; i++) {
    int master = res.getMasterNodeId();
    int next = res.getNextMasterNodeId(master);

    int val2[] = {DumpStateOrd::CmvmiSetRestartOnErrorInsert, 1};
    if (res.dumpStateOneNode(next, val2, 2)) return NDBT_FAILED;

    ndbout_c("stopping %u, err 8073", next);
    res.insertErrorInNode(next, 8073);
    ndbout_c("waiting for %u", next);
    if (res.waitNodesNoStart(&next, 1, 30 /* seconds */)) {
      ndbout_c("Failed to waitNodesNoStart node %u", next);
    }

    ndbout_c("pausing all threads");
    ctx->setProperty("Pause", 1);
    ctx->sync_up_and_wait("WaitThreads", ctx->getProperty("Threads", 1));
    ndbout_c("all threads paused");
    NdbSleep_MilliSleep(7000);
    res.dumpStateAllNodes(&leak, 1);
    NdbSleep_MilliSleep(1000);
    if (res.waitNodesNoStart(&next, 1)) {
      /*
       * With more hosts it is more likely that no thread committed a
       * transaction on the next node.
       *
       * It could also be that optmized-node-selection is ON, and all
       * transactions go to data node on same node as test program, and that
       * happens to not be the 'next' node.
       */
      ndbout_c(
          "Failed to waitNodesNoStart node %u - assume no transaction "
          "committed on node, clearing error",
          next);
      res.insertErrorInNode(next, 0);
    } else {
      hit_error_injection++;
    }
    if (res.checkClusterAlive(&next, 1)) {
      ndbout_c("Failed to checkClusterAlive node %u", next);
      return NDBT_FAILED;
    }
    ndbout_c("restarting threads");
    ctx->setProperty("Pause", (Uint32)0);

    ndbout_c("starting %u", next);
    res.startNodes(&next, 1);
    ndbout_c("waiting for cluster started");
    if (res.waitClusterStarted()) {
      ndbout_c("Failed to waitClusterStarted");
      return NDBT_FAILED;
    }

    ndbout_c("pausing all threads");
    ctx->setProperty("Pause", 1);
    ctx->sync_up_and_wait("WaitThreads", ctx->getProperty("Threads", 1));
    ndbout_c("all threads paused");
    NdbSleep_MilliSleep(5000);
    res.dumpStateAllNodes(&leak, 1);
    NdbSleep_MilliSleep(1000);
    ndbout_c("restarting threads");
    ctx->setProperty("Pause", (Uint32)0);
  }
  if (hit_error_injection == 0) {
    ndbout_c(
        "Test completed without once hit the error injection. If "
        "optmized-node-selection is on turn it off.");
    return NDBT_FAILED;
  }

  ctx->stopTest();
  return NDBT_OK;
}

int runBug41469(NDBT_Context *ctx, NDBT_Step *step) {
  NdbRestarter res;

  if (res.getNumDbNodes() < 4) {
    g_err << "[SKIPPED] Test skipped. Requires at least 4 nodes" << endl;
    ctx->stopTest();
    return NDBT_SKIPPED;
  }

  int loops = ctx->getNumLoops();

  int val0[] = {7216, 0};
  int val2[] = {DumpStateOrd::CmvmiSetRestartOnErrorInsert, 1};
  for (int i = 0; i < loops; i++) {
    int master = res.getMasterNodeId();
    int next = res.getNextMasterNodeId(master);

    if (res.dumpStateOneNode(master, val2, 2)) return NDBT_FAILED;

    ndbout_c("stopping %u, err 7216 (next: %u)", master, next);
    val0[1] = next;
    if (res.dumpStateOneNode(master, val0, 2)) return NDBT_FAILED;

    res.waitNodesNoStart(&master, 1);
    res.startNodes(&master, 1);
    ndbout_c("waiting for cluster started");
    if (res.waitClusterStarted()) {
      return NDBT_FAILED;
    }
  }
  ctx->stopTest();
  return NDBT_OK;
}

int runBug42422(NDBT_Context *ctx, NDBT_Step *step) {
  NdbRestarter res;

  if (res.getNumNodeGroups() < 2) {
    g_err << "[SKIPPED] Need at least 2 node groups to run the test" << endl;
    return NDBT_SKIPPED;
  }

  if (res.getMaxConcurrentNodeFailures() < 2) {
    g_err << "[SKIPPED] Configuration cannot handle 2 node failures." << endl;
    return NDBT_SKIPPED;
  }

  int loops = ctx->getNumLoops();
  while (--loops >= 0) {
    int master = res.getMasterNodeId();
    ndbout_c("master: %u", master);
    int nodeId = res.getRandomNodeSameNodeGroup(master, rand());
    ndbout_c("target: %u", nodeId);
    int node2 = res.getRandomNodeOtherNodeGroup(nodeId, rand());
    ndbout_c("node 2: %u", node2);

    if (node2 == -1) {
      g_err << "Could not get node from other node group" << endl;
      return NDBT_FAILED;
    }

    res.restartOneDbNode(nodeId,
                         /** initial */ false,
                         /** nostart */ true,
                         /** abort   */ true);

    res.waitNodesNoStart(&nodeId, 1);

    int dump[] = {9000, 0};
    dump[1] = node2;

    if (res.dumpStateOneNode(nodeId, dump, 2)) return NDBT_FAILED;

    int val2[] = {DumpStateOrd::CmvmiSetRestartOnErrorInsert, 1};
    if (res.dumpStateOneNode(nodeId, val2, 2)) return NDBT_FAILED;

    res.insertErrorInNode(nodeId, 937);
    ndbout_c("%u : starting %u", __LINE__, nodeId);
    res.startNodes(&nodeId, 1);
    NdbSleep_SecSleep(3);
    ndbout_c("%u : waiting for %u to not get not-started", __LINE__, nodeId);
    res.waitNodesNoStart(&nodeId, 1);

    ndbout_c("%u : starting %u", __LINE__, nodeId);
    res.startNodes(&nodeId, 1);

    ndbout_c("%u : waiting for cluster started", __LINE__);
    if (res.waitClusterStarted()) {
      return NDBT_FAILED;
    }
  }

  ctx->stopTest();
  return NDBT_OK;
}

int runBug43224(NDBT_Context *ctx, NDBT_Step *step) {
  NdbRestarter res;

  if (res.getNumDbNodes() < 2) {
    g_err << "[SKIPPED] Test skipped. Requires at least 2 nodes" << endl;
    ctx->stopTest();
    return NDBT_SKIPPED;
  }

  int loops = ctx->getNumLoops();
  while (--loops >= 0) {
    int nodeId = res.getNode(NdbRestarter::NS_RANDOM);
    res.restartOneDbNode(nodeId,
                         /** initial */ false,
                         /** nostart */ true,
                         /** abort   */ true);

    res.waitNodesNoStart(&nodeId, 1);

    NdbSleep_SecSleep(10);

    int val2[] = {DumpStateOrd::CmvmiSetRestartOnErrorInsert, 1};
    if (res.dumpStateOneNode(nodeId, val2, 2)) return NDBT_FAILED;

    res.insertErrorInNode(nodeId, 9994);
    res.startNodes(&nodeId, 1);
    NdbSleep_SecSleep(3);
    ndbout_c("%u : waiting for %u to not get not-started", __LINE__, nodeId);
    res.waitNodesNoStart(&nodeId, 1);

    if (res.dumpStateOneNode(nodeId, val2, 2)) return NDBT_FAILED;

    res.insertErrorInNode(nodeId, 9994);
    res.startNodes(&nodeId, 1);
    NdbSleep_SecSleep(3);
    ndbout_c("%u : waiting for %u to not get not-started", __LINE__, nodeId);
    res.waitNodesNoStart(&nodeId, 1);

    NdbSleep_SecSleep(20);  // Hardcoded in ndb_mgmd (alloc timeout)

    ndbout_c("%u : starting %u", __LINE__, nodeId);
    res.startNodes(&nodeId, 1);

    ndbout_c("%u : waiting for cluster started", __LINE__);
    if (res.waitClusterStarted()) {
      return NDBT_FAILED;
    }
  }

  ctx->stopTest();
  return NDBT_OK;
}

int runBug43888(NDBT_Context *ctx, NDBT_Step *step) {
  NdbRestarter res;

  if (res.getNumDbNodes() < 2) {
    g_err << "[SKIPPED] Test skipped. Requires at least 2 nodes" << endl;
    ctx->stopTest();
    return NDBT_SKIPPED;
  }

  int loops = ctx->getNumLoops();
  while (--loops >= 0) {
    int master = res.getMasterNodeId();
    ndbout_c("master: %u", master);
    int nodeId = master;
    do {
      nodeId = res.getNode(NdbRestarter::NS_RANDOM);
    } while (nodeId == master);

    ndbout_c("target: %u", nodeId);

    res.restartOneDbNode(nodeId,
                         /** initial */ false,
                         /** nostart */ true,
                         /** abort   */ true);

    res.waitNodesNoStart(&nodeId, 1);

    int val2[] = {DumpStateOrd::CmvmiSetRestartOnErrorInsert, 1};
    if (res.dumpStateOneNode(nodeId, val2, 2)) return NDBT_FAILED;

    res.insertErrorInNode(master, 7217);
    res.startNodes(&nodeId, 1);
    NdbSleep_SecSleep(3);
    ndbout_c("%u : waiting for %u to not get not-started", __LINE__, nodeId);
    res.waitNodesNoStart(&nodeId, 1);

    ndbout_c("%u : starting %u", __LINE__, nodeId);
    res.startNodes(&nodeId, 1);

    ndbout_c("%u : waiting for cluster started", __LINE__);
    if (res.waitClusterStarted()) {
      return NDBT_FAILED;
    }
  }

  ctx->stopTest();
  return NDBT_OK;
}

int runBug44952(NDBT_Context *ctx, NDBT_Step *step) {
  NdbRestarter res;
  NdbDictionary::Dictionary *pDict = GETNDB(step)->getDictionary();

  const int codes[] = {5051, 5052, 5053, 0};
  (void)codes;

  // int randomId = myRandom48(res.getNumDbNodes());
  // int nodeId = res.getDbNodeId(randomId);

  int loops = ctx->getNumLoops();
  const int val[] = {DumpStateOrd::CmvmiSetRestartOnErrorInsert, 1};
  for (int l = 0; l < loops; l++) {
    int randomId = myRandom48(res.getNumDbNodes());
    int nodeId = res.getDbNodeId(randomId);

    ndbout_c("killing node %u error 5051 loop %u/%u", nodeId, l + 1, loops);
    CHECK(res.dumpStateOneNode(nodeId, val, 2) == 0,
          "failed to set RestartOnErrorInsert");

    CHECK(res.insertErrorInNode(nodeId, 5051) == 0,
          "failed to insert error 5051");

    while (res.waitNodesNoStart(&nodeId, 1, 1 /* seconds */) != 0) {
      pDict->forceGCPWait();
    }

    ndbout_c("killing node %u during restart error 5052", nodeId);
    for (int j = 0; j < 3; j++) {
      ndbout_c("loop: %d - killing node %u during restart error 5052", j,
               nodeId);
      int val[] = {DumpStateOrd::CmvmiSetRestartOnErrorInsert, 1};
      CHECK(res.dumpStateOneNode(nodeId, val, 2) == 0,
            "failed to set RestartOnErrorInsert");

      CHECK(res.insertErrorInNode(nodeId, 5052) == 0,
            "failed to set error insert");

      NdbSleep_SecSleep(3);  // ...

      CHECK(res.startNodes(&nodeId, 1) == 0, "failed to start node");

      NdbSleep_SecSleep(3);

      CHECK(res.waitNodesNoStart(&nodeId, 1) == 0, "waitNodesNoStart failed");
    }

    CHECK(res.startNodes(&nodeId, 1) == 0, "failed to start node");

    CHECK(res.waitNodesStarted(&nodeId, 1) == 0, "waitNodesStarted failed");
  }

  ctx->stopTest();
  return NDBT_OK;
}

static BaseString tab_48474;

int initBug48474(NDBT_Context *ctx, NDBT_Step *step) {
  NdbDictionary::Table tab = *ctx->getTab();
  NdbDictionary::Dictionary *pDict = GETNDB(step)->getDictionary();

  const NdbDictionary::Table *pTab = pDict->getTable(tab.getName());
  if (pTab == 0) return NDBT_FAILED;

  /**
   * Create a table with tableid > ctx->getTab()
   */
  Uint32 cnt = 0;
  Vector<BaseString> tables;
  do {
    BaseString tmp;
    tmp.assfmt("%s_%u", tab.getName(), cnt);
    tab.setName(tmp.c_str());

    pDict->dropTable(tab.getName());
    if (pDict->createTable(tab) != 0) return NDBT_FAILED;

    const NdbDictionary::Table *pTab2 = pDict->getTable(tab.getName());
    if (pTab2->getObjectId() < pTab->getObjectId()) {
      tables.push_back(tmp);
    } else {
      tab_48474 = tmp;
      HugoTransactions hugoTrans(*pTab2);
      if (hugoTrans.loadTable(GETNDB(step), 1000) != 0) {
        return NDBT_FAILED;
      }
      break;
    }
    cnt++;
  } while (true);

  // Now delete the extra one...
  for (Uint32 i = 0; i < tables.size(); i++) {
    pDict->dropTable(tables[i].c_str());
  }

  tables.clear();

  return NDBT_OK;
}

int runBug48474(NDBT_Context *ctx, NDBT_Step *step) {
  NdbRestarter res;
  NdbDictionary::Dictionary *pDict = GETNDB(step)->getDictionary();
  const NdbDictionary::Table *pTab = pDict->getTable(tab_48474.c_str());
  Ndb *pNdb = GETNDB(step);
  HugoOperations hugoOps(*pTab);

  int nodeId = res.getNode(NdbRestarter::NS_RANDOM);
  ndbout_c("restarting %d", nodeId);
  res.restartOneDbNode(nodeId, false, true, true);
  res.waitNodesNoStart(&nodeId, 1);

  int minlcp[] = {7017, 1};
  res.dumpStateAllNodes(minlcp, 1);  // Set min time between LCP

  ndbout_c("starting %d", nodeId);
  res.startNodes(&nodeId, 1);

  Uint32 minutes = 5;
  ndbout_c("starting uncommitted transaction %u minutes", minutes);
  for (Uint32 m = 0; m < minutes; m++) {
    int retry = 0;
    while (retry < 300) {
      if (hugoOps.startTransaction(pNdb) != 0) {
        ndbout_c("startTransaction failed");
        return NDBT_FAILED;
      }

      if (hugoOps.pkUpdateRecord(pNdb, 0, 50, rand()) != 0) {
        ndbout_c("pkUpdateRecord failed");
        return NDBT_FAILED;
      }
      int ret_code;
      if ((ret_code = hugoOps.execute_NoCommit(pNdb)) != 0) {
        if (ret_code == 410) {
          hugoOps.closeTransaction(pNdb);
          NdbSleep_MilliSleep(100);
          ndbout_c("410 on main node, wait a 100ms");
          retry++;
          continue;
        }
        ndbout_c("Prepare failed error: %u", ret_code);
        return NDBT_FAILED;
      }
      break;
    }
    if (retry >= 300) {
      ndbout_c("Test stopped due to problems with 410");
      break;
    }

    ndbout_c("sleeping 60s");
    for (Uint32 i = 0; i < 600 && !ctx->isTestStopped(); i++) {
      hugoOps.getTransaction()->refresh();
      NdbSleep_MilliSleep(100);
    }

    if (hugoOps.execute_Commit(pNdb) != 0) {
      ndbout_c("Transaction commit failed");
      return NDBT_FAILED;
    }

    hugoOps.closeTransaction(pNdb);

    if (ctx->isTestStopped()) break;
  }
  res.dumpStateAllNodes(minlcp, 2);  // reset min time between LCP
  if (res.waitClusterStarted() != 0) {
    ndbout_c("Failed to start cluster");
    return NDBT_FAILED;
  }

  ctx->stopTest();
  return NDBT_OK;
}

int cleanupBug48474(NDBT_Context *ctx, NDBT_Step *step) {
  NdbDictionary::Dictionary *pDict = GETNDB(step)->getDictionary();
  pDict->dropTable(tab_48474.c_str());
  return NDBT_OK;
}

int runBug56044(NDBT_Context *ctx, NDBT_Step *step) {
  int loops = ctx->getNumLoops();
  NdbRestarter res;

  if (res.getNumDbNodes() < 2) {
    g_err << "[SKIPPED] Test skipped. Requires at least 2 nodes" << endl;
    return NDBT_SKIPPED;
  }

  for (int i = 0; i < loops; i++) {
    int master = res.getMasterNodeId();
    int next = res.getNextMasterNodeId(master);
    ndbout_c("master: %u next: %u", master, next);

    int val2[] = {DumpStateOrd::CmvmiSetRestartOnErrorInsert, 1};

    if (res.dumpStateOneNode(master, val2, 2)) return NDBT_FAILED;

    if (res.insertErrorInNode(next, 7224)) return NDBT_FAILED;

    if (res.waitNodesNoStart(&master, 1)) return NDBT_FAILED;
    if (res.startNodes(&master, 1)) return NDBT_FAILED;
    if (res.waitClusterStarted() != 0) return NDBT_FAILED;
  }

  return NDBT_OK;
}

int runBug57767(NDBT_Context *ctx, NDBT_Step *step) {
  NdbRestarter res;

  if (res.getNumDbNodes() < 2) {
    g_err << "[SKIPPED] Test skipped. Requires at least 2 nodes" << endl;
    return NDBT_SKIPPED;
  }

  int node0 = res.getNode(NdbRestarter::NS_RANDOM);
  int node1 = res.getRandomNodeSameNodeGroup(node0, rand());
  ndbout_c("%u %u", node0, node1);

  res.restartOneDbNode(node0, false, true, true);
  res.waitNodesNoStart(&node0, 1);
  res.insertErrorInNode(node0, 1000);
  int val2[] = {DumpStateOrd::CmvmiSetRestartOnErrorInsert, 1};
  res.dumpStateOneNode(node0, val2, 2);

  HugoTransactions hugoTrans(*ctx->getTab());
  hugoTrans.scanUpdateRecords(GETNDB(step), 0);

  res.insertErrorInNode(node1, 5060);
  res.startNodes(&node0, 1);
  NdbSleep_SecSleep(3);
  res.waitNodesNoStart(&node0, 1);

  res.insertErrorInNode(node1, 0);
  res.startNodes(&node0, 1);
  res.waitClusterStarted();
  return NDBT_OK;
}

int runBug57522(NDBT_Context *ctx, NDBT_Step *step) {
  int loops = ctx->getNumLoops();
  NdbRestarter res;

  if (res.getNumDbNodes() < 4) {
    g_err << "[SKIPPED] Test skipped. Requires at least 4 nodes" << endl;
    return NDBT_SKIPPED;
  }

  for (int i = 0; i < loops; i++) {
    int master = res.getMasterNodeId();
    int next0 = res.getNextMasterNodeId(master);
    int next1 = res.getNextMasterNodeId(next0);
    ndbout_c("master: %d next0: %d next1: %d", master, next0, next1);

    int val2[] = {DumpStateOrd::CmvmiSetRestartOnErrorInsert, 1};

    if (res.dumpStateOneNode(master, val2, 2)) return NDBT_FAILED;

    int val3[] = {7999, 7226, next1};
    if (res.dumpStateOneNode(master, val3, 3)) return NDBT_FAILED;

    res.waitNodesNoStart(&master, 1);
    res.startNodes(&master, 1);
    if (res.waitClusterStarted() != 0) return NDBT_FAILED;
  }

  return NDBT_OK;
}

int runForceStopAndRestart(NDBT_Context *ctx, NDBT_Step *step) {
  NdbRestarter res;
  if (res.getNumDbNodes() != 2) {
    g_err << "[SKIPPED] Test skipped. Requires 2 nodes" << endl;
    return NDBT_SKIPPED;
  }

  Vector<int> group1;
  Vector<int> group2;
  Bitmask<256 / 32> nodeGroupMap;
  for (int j = 0; j < res.getNumDbNodes(); j++) {
    int node = res.getDbNodeId(j);
    int ng = res.getNodeGroup(node);
    if (ng == NDBT_NO_NODE_GROUP_ID) continue;
    if (nodeGroupMap.get(ng)) {
      group2.push_back(node);
    } else {
      group1.push_back(node);
      nodeGroupMap.set(ng);
    }
  }

  printf("group1: ");
  for (unsigned i = 0; i < group1.size(); i++) printf("%d ", group1[i]);
  printf("\n");

  printf("group2: ");
  for (unsigned i = 0; i < group2.size(); i++) printf("%d ", group2[i]);
  printf("\n");

  // Stop half of the cluster
  res.restartNodes(group1.getBase(), (int)group1.size(),
                   NdbRestarter::NRRF_NOSTART | NdbRestarter::NRRF_ABORT);
  res.waitNodesNoStart(group1.getBase(), (int)group1.size());

  ndbout_c("%u", __LINE__);
  // Try to stop first node in second half without force, should return error
  if (res.restartOneDbNode(group2[0], false, /* initial */
                           true,             /* nostart  */
                           false,            /* abort */
                           false /* force */) != -1) {
    ndbout_c("%u", __LINE__);
    g_err << "Restart suceeded without force" << endl;
    return NDBT_FAILED;
  }

  ndbout_c("%u", __LINE__);

  // Now stop with force
  if (res.restartOneDbNode(group2[0], false, /* initial */
                           true,             /* nostart  */
                           false,            /* abort */
                           true /* force */) != 0) {
    ndbout_c("%u", __LINE__);
    g_err << "Could not restart with force" << endl;
    return NDBT_FAILED;
  }

  ndbout_c("%u", __LINE__);

  // All nodes should now be in nostart, the above stop force
  // caused the remaining nodes to be stopped(and restarted nostart)
  res.waitClusterNoStart();

  ndbout_c("%u", __LINE__);

  // Start second half back up again
  res.startNodes(group2.getBase(), (int)group2.size());
  res.waitNodesStarted(group2.getBase(), (int)group2.size());

  ndbout_c("%u", __LINE__);

  // Try to stop remaining half without force, should return error
  if (res.restartNodes(group2.getBase(), (int)group2.size(),
                       NdbRestarter::NRRF_NOSTART) != -1) {
    g_err << "Restart suceeded without force" << endl;
    return NDBT_FAILED;
  }

  ndbout_c("%u", __LINE__);

  // Now stop with force
  if (res.restartNodes(group2.getBase(), (int)group2.size(),
                       NdbRestarter::NRRF_NOSTART | NdbRestarter::NRRF_FORCE) !=
      0) {
    g_err << "Could not restart with force" << endl;
    return NDBT_FAILED;
  }

  ndbout_c("%u", __LINE__);

  if (res.waitNodesNoStart(group2.getBase(), (int)group2.size())) {
    g_err << "Failed to waitNodesNoStart" << endl;
    return NDBT_FAILED;
  }

  // Start all nodes again
  res.startAll();
  res.waitClusterStarted();

  return NDBT_OK;
}

int runBug58453(NDBT_Context *ctx, NDBT_Step *step) {
  NdbRestarter res;
  if (res.getNumReplicas() < 2) {
    g_err << "[SKIPPED] Test skipped. Requires at least 2 Replicas" << endl;
    return NDBT_SKIPPED;
  }
  if (res.getNumNodeGroups() < 2) {
    g_err << "[SKIPPED] Test skipped. Requires at least 2 Node Groups" << endl;
    return NDBT_SKIPPED;
  }

  Ndb *pNdb = GETNDB(step);
  HugoOperations hugoOps(*ctx->getTab());

  int loops = ctx->getNumLoops();
  while (loops--) {
    if (hugoOps.startTransaction(pNdb) != 0) return NDBT_FAILED;

    if (hugoOps.pkInsertRecord(pNdb, 0, 128 /* records */) != 0)
      return NDBT_FAILED;

    int err = 5062;
    switch (loops & 1) {
      case 0:
        err = 5062;
        break;
      case 1:
        err = 5063;
        break;
    }
    int node = (int)hugoOps.getTransaction()->getConnectedNodeId();
    int node0 = res.getRandomNodeOtherNodeGroup(node, rand());

    int node1 = res.getRandomNodeSameNodeGroup(node0, rand());

    ndbout_c("node %u err: %u, node: %u err: %u", node0, 5061, node1, err);

    int val2[] = {DumpStateOrd::CmvmiSetRestartOnErrorInsert, 1};

    res.dumpStateOneNode(node, val2, 2);
    res.insertErrorInNode(node0, 5061);
    res.insertErrorInNode(node1, err);

    hugoOps.execute_Commit(pNdb);
    hugoOps.closeTransaction(pNdb);

    res.waitNodesNoStart(&node, 1);
    res.startNodes(&node, 1);
    res.waitClusterStarted();
    CHK_NDB_READY(pNdb);
    hugoOps.clearTable(pNdb);
  }
  return NDBT_OK;
}

int runRestartToDynamicOrder(NDBT_Context *ctx, NDBT_Step *step) {
  /* Here we perform node restarts to get the various node's
   * dynamic ids in a particular order
   * This affects which nodes heartbeat which (low -> high)
   * and which is the president (lowest).
   * Each restarting node gets a higher dynamic id, so the
   * first node restarted will eventually become president
   * Note that we're assuming NoOfReplicas == 2 here.
   */
  /* TODO :
   * Refactor into
   *   1) Get current cluster dynorder info
   *   2) Choose a dynorder info
   *   3) Restart to given dynorder if necessary
   */
  Uint32 dynOrder = ctx->getProperty("DynamicOrder", Uint32(0));
  NdbRestarter restarter;
  Uint32 numNodes = restarter.getNumDbNodes();
  getNodeGroups(restarter);
  int num_replicas = (numNodes - numNoNodeGroups) / numNodeGroups;
  if (num_replicas != 2) {
    g_err << "[SKIPPED] Test skipped. Requires 2 replicas" << endl;
    return NDBT_SKIPPED;
  }

  Vector<Uint32> currOrder;
  Vector<Uint32> newOrder;
  Vector<Uint32> odds;
  Vector<Uint32> evens;

  if (numNodes == 2) {
    ndbout_c("[SKIPPED] No Dynamic reordering possible with 2 nodes");
    return NDBT_SKIPPED;
  }
  if (numNodes & 1) {
    ndbout_c("Non multiple-of-2 number of nodes.  Not supported");
    return NDBT_FAILED;
  }

  Uint32 master = restarter.getMasterNodeId();

  for (Uint32 n = 0; n < numNodes; n++) {
    currOrder.push_back(master);
    master = restarter.getNextMasterNodeId(master);
  }

  for (Uint32 n = 0; n < numNodes; n++) {
    Uint32 nodeId = restarter.getDbNodeId(n);
    if (nodeId & 1) {
      odds.push_back(nodeId);
    } else {
      evens.push_back(nodeId);
    }
  }

  if (odds.size() != evens.size()) {
    ndbout_c("Failed - odds.size() (%u) != evens.size() (%u)", odds.size(),
             evens.size());
    return NDBT_FAILED;
  }

  ndbout_c("Current dynamic ordering : ");
  for (Uint32 n = 0; n < numNodes; n++) {
    ndbout_c("  %u %s", currOrder[n], ((n == 0) ? "*" : ""));
  }

  if (dynOrder == 0) {
    ndbout_c("No change in dynamic order");
    return NDBT_OK;
  }

  Uint32 control = dynOrder - 1;

  bool oddPresident = control & 1;
  bool interleave = control & 2;
  bool reverseSideA = control & 4;
  bool reverseSideB = control & 8;

  /*     Odds first    Interleave O/E  Reverse A  Reverse B
   * 1       N              N              N         N
   * 2       Y              N              N         N
   * 3       N              Y              N         N
   * 4       Y              Y              N         N
   * 5       N              N              Y         N
   * 6       Y              N              Y         N
   * 7       N              Y              Y         N
   * 8       Y              Y              Y         N
   * 9       N              N              N         Y
   * 10      Y              N              N         Y
   * 11      N              Y              N         Y
   * 12      Y              Y              N         Y
   * 13      N              N              Y         Y
   * 14      Y              N              Y         Y
   * 15      N              Y              Y         Y
   * 16      Y              Y              Y         Y
   *
   * Interesting values
   *   1) Even first, no interleave, no reverse
   *      e.g. 2->4->6->3->5->7
   *   2) Odd first, no interleave, no reverse
   *      e.g. 3->5->7->2->4->6
   *   3) Even first, interleave, no reverse
   *      e.g. 2->3->4->5->6->7
   *   9) Even first, no interleave, reverse B
   *      e.g. 2->4->6->7->5->3
   *
   *  'First' node becomes president.
   *  Which node(s) monitor president affects when
   *  arbitration may be required
   */

  ndbout_c("Generating ordering with %s president, sides %sinterleaved",
           (oddPresident ? "odd" : "even"), (interleave ? "" : "not "));
  if (reverseSideA)
    ndbout_c("  %s reversed", (oddPresident ? "odds" : "evens"));

  if (reverseSideB)
    ndbout_c("  %s reversed", (oddPresident ? "evens" : "odds"));

  Vector<Uint32> *sideA;
  Vector<Uint32> *sideB;

  if (oddPresident) {
    sideA = &odds;
    sideB = &evens;
  } else {
    sideA = &evens;
    sideB = &odds;
  }

  if (interleave) {
    for (Uint32 n = 0; n < sideA->size(); n++) {
      Uint32 indexA = reverseSideA ? (sideA->size() - (n + 1)) : n;
      newOrder.push_back((*sideA)[indexA]);
      Uint32 indexB = reverseSideB ? (sideB->size() - (n + 1)) : n;
      newOrder.push_back((*sideB)[indexB]);
    }
  } else {
    for (Uint32 n = 0; n < sideA->size(); n++) {
      Uint32 indexA = reverseSideA ? (sideA->size() - (n + 1)) : n;
      newOrder.push_back((*sideA)[indexA]);
    }
    for (Uint32 n = 0; n < sideB->size(); n++) {
      Uint32 indexB = reverseSideB ? (sideB->size() - (n + 1)) : n;
      newOrder.push_back((*sideB)[indexB]);
    }
  }

  bool diff = false;
  for (Uint32 n = 0; n < newOrder.size(); n++) {
    ndbout_c("  %u %s", newOrder[n], ((n == 0) ? "*" : " "));

    diff |= (newOrder[n] != currOrder[n]);
  }

  if (!diff) {
    ndbout_c("Cluster already in correct configuration");
    return NDBT_OK;
  }

  for (Uint32 n = 0; n < newOrder.size(); n++) {
    ndbout_c("Now restarting node %u", newOrder[n]);
    if (restarter.restartOneDbNode(newOrder[n],
                                   false,  // initial
                                   true,   // nostart
                                   true)   // abort
        != NDBT_OK) {
      ndbout_c("Failed to restart node");
      return NDBT_FAILED;
    }
    if (restarter.waitNodesNoStart((const int *)&newOrder[n], 1) != NDBT_OK) {
      ndbout_c("Failed waiting for node to enter NOSTART state");
      return NDBT_FAILED;
    }
    if (restarter.startNodes((const int *)&newOrder[n], 1) != NDBT_OK) {
      ndbout_c("Failed to start node");
      return NDBT_FAILED;
    }
    if (restarter.waitNodesStarted((const int *)&newOrder[n], 1) != NDBT_OK) {
      ndbout_c("Failed waiting for node to start");
      return NDBT_FAILED;
    }
    ndbout_c("  Done.");
  }

  ndbout_c("All restarts completed.  NdbRestarter says master is %u",
           restarter.getMasterNodeId());
  if (restarter.getMasterNodeId() != (int)newOrder[0]) {
    ndbout_c("  Should be %u, failing", newOrder[0]);
    return NDBT_FAILED;
  }

  return NDBT_OK;
}

struct NodeGroupMembers {
  Uint32 ngid;
  Uint32 membCount;
  Uint32 members[4];
};

template class Vector<NodeGroupMembers>;

int analyseDynamicOrder(NDBT_Context *ctx, NDBT_Step *step) {
  NdbRestarter restarter;
  Uint32 numNodes = restarter.getNumDbNodes();
  Uint32 master = restarter.getMasterNodeId();
  Vector<Uint32> dynamicOrder;
  Vector<Uint32> nodeGroup;
  Vector<Uint32> monitorsNode;
  Vector<Uint32> monitoredByNode;
  Vector<Uint32> monitorsRemote;
  Vector<Uint32> remoteMonitored;
  Vector<Uint32> sameNGMonitored;
  Vector<Uint32> distanceToRemote;
  Vector<Uint32> nodeIdToDynamicIndex;
  Uint32 maxDistanceToRemoteLink = 0;
  getNodeGroups(restarter);
  int num_replicas = (numNodes - numNoNodeGroups) / numNodeGroups;
  if (num_replicas != 2) {
    g_err << "[SKIPPED] Test skipped. Requires 2 replicas" << endl;
    return NDBT_SKIPPED;
  }

  /* TODO :
   * Refactor into :
   *   1) Determine dynorder from running cluster
   *   2) Analyse dynorder in general
   *   3) Analyse dynorder from point of view of latency split
   *
   *   4) Support splits other than odd/even total
   *      - Partial split
   *      - Some link failures
   */

  /* Determine dynamic order from running cluster */
  for (Uint32 n = 0; n < numNodes; n++) {
    dynamicOrder.push_back(master);
    nodeGroup.push_back(restarter.getNodeGroup(master));
    Uint32 zero = 0;
    nodeIdToDynamicIndex.set(n, master, zero);
    master = restarter.getNextMasterNodeId(master);
  }

  /* Look at implied HB links */
  for (Uint32 n = 0; n < numNodes; n++) {
    Uint32 nodeId = dynamicOrder[n];
    Uint32 monitoredByIndex = (n + 1) % numNodes;
    Uint32 monitorsIndex = (n + numNodes - 1) % numNodes;
    monitoredByNode.push_back(dynamicOrder[monitoredByIndex]);
    monitorsNode.push_back(dynamicOrder[monitorsIndex]);
    remoteMonitored.push_back((nodeId & 1) != (monitoredByNode[n] & 1));
    monitorsRemote.push_back((nodeId & 1) != (monitorsNode[n] & 1));
    sameNGMonitored.push_back(nodeGroup[n] == nodeGroup[monitoredByIndex]);
  }

  /* Look at split implications */
  for (Uint32 n = 0; n < numNodes; n++) {
    Uint32 distanceToRemoteHBLink = 0;
    for (Uint32 m = 0; m < numNodes; m++) {
      if (remoteMonitored[n + m]) break;
      distanceToRemoteHBLink++;
    }

    distanceToRemote.push_back(distanceToRemoteHBLink);
    maxDistanceToRemoteLink =
        MAX(maxDistanceToRemoteLink, distanceToRemoteHBLink);
  }

  ndbout_c("Dynamic order analysis");

  for (Uint32 n = 0; n < numNodes; n++) {
    ndbout_c(
        "  %u %s %u%s%u%s%u \t Monitored by %s nodegroup, Dist to remote link "
        ": %u",
        dynamicOrder[n], ((n == 0) ? "*" : " "), monitorsNode[n],
        ((monitorsRemote[n]) ? "  >" : "-->"), dynamicOrder[n],
        ((remoteMonitored[n]) ? "  >" : "-->"), monitoredByNode[n],
        ((sameNGMonitored[n]) ? "same" : "other"), distanceToRemote[n]);
  }

  ndbout_c("\n");

  Vector<NodeGroupMembers> nodeGroupMembers;

  for (Uint32 n = 0; n < numNodes; n++) {
    Uint32 ng = nodeGroup[n];

    bool ngfound = false;
    for (Uint32 m = 0; m < nodeGroupMembers.size(); m++) {
      if (nodeGroupMembers[m].ngid == ng) {
        NodeGroupMembers &ngInfo = nodeGroupMembers[m];
        ngInfo.members[ngInfo.membCount++] = dynamicOrder[n];
        ngfound = true;
        break;
      }
    }

    if (!ngfound) {
      NodeGroupMembers newGroupInfo;
      newGroupInfo.ngid = ng;
      newGroupInfo.membCount = 1;
      newGroupInfo.members[0] = dynamicOrder[n];
      nodeGroupMembers.push_back(newGroupInfo);
    }
  }

  ndbout_c("Nodegroups");

  for (Uint32 n = 0; n < nodeGroupMembers.size(); n++) {
    ndbout << "  " << nodeGroupMembers[n].ngid << " (";
    bool allRemoteMonitored = true;
    for (Uint32 m = 0; m < nodeGroupMembers[n].membCount; m++) {
      Uint32 nodeId = nodeGroupMembers[n].members[m];
      ndbout << nodeId;
      if ((m + 1) < nodeGroupMembers[n].membCount) ndbout << ",";
      Uint32 dynamicIndex = nodeIdToDynamicIndex[nodeId];
      allRemoteMonitored &= remoteMonitored[dynamicIndex];
    }
    ndbout << ") Entirely remote monitored NGs risk : "
           << (allRemoteMonitored ? "Y" : "N") << "\n";
  }
  ndbout_c("\n");

  ndbout_c("Cluster-split latency behaviour");

  Uint32 oddPresident = dynamicOrder[0];
  Uint32 evenPresident = dynamicOrder[0];

  for (Uint32 n = 0; n <= maxDistanceToRemoteLink; n++) {
    Vector<Uint32> failedNodeGroups;
    ndbout << "  " << n << " HB latency period(s), nodes (";
    bool useComma = false;
    bool presidentFailed = false;
    for (Uint32 m = 0; m < numNodes; m++) {
      if (distanceToRemote[m] == n) {
        Uint32 failingNodeId = dynamicOrder[m];
        if (useComma) ndbout << ",";

        useComma = true;
        ndbout << failingNodeId;

        if ((failingNodeId == evenPresident) ||
            (failingNodeId == oddPresident)) {
          ndbout << "*";
          presidentFailed = true;
        }

        {
          Uint32 ng = nodeGroup[m];
          for (Uint32 i = 0; i < nodeGroupMembers.size(); i++) {
            if (nodeGroupMembers[i].ngid == ng) {
              if ((--nodeGroupMembers[i].membCount) == 0) {
                failedNodeGroups.push_back(ng);
              }
            }
          }
        }
      }
    }
    ndbout << ") will be declared failed." << endl;
    if (failedNodeGroups.size() != 0) {
      ndbout << "    NG failure risk on reconnect for nodegroups : ";
      for (Uint32 i = 0; i < failedNodeGroups.size(); i++) {
        if (i > 0) ndbout << ",";
        ndbout << failedNodeGroups[i];
      }
      ndbout << endl;
    }
    if (presidentFailed) {
      /* A president (even/odd/both) has failed, we should
       * calculate the new president(s) from the p.o.v.
       * of both sides
       */
      Uint32 newOdd = 0;
      Uint32 newEven = 0;
      for (Uint32 i = 0; i < numNodes; i++) {
        /* Each side finds either the first node on their
         * side, or the first node on the other side which
         * is still 'alive' from their point of view
         */
        bool candidateIsOdd = dynamicOrder[i] & 1;

        if (!newOdd) {
          if (candidateIsOdd || (distanceToRemote[i] > n)) {
            newOdd = dynamicOrder[i];
          }
        }
        if (!newEven) {
          if ((!candidateIsOdd) || (distanceToRemote[i] > n)) {
            newEven = dynamicOrder[i];
          }
        }
      }

      bool oddPresidentFailed = (oddPresident != newOdd);
      bool evenPresidentFailed = (evenPresident != newEven);

      if (oddPresidentFailed) {
        ndbout_c("    Odd president (%u) failed, new odd president : %u",
                 oddPresident, newOdd);
        oddPresident = newOdd;
      }
      if (evenPresidentFailed) {
        ndbout_c("    Even president (%u) failed, new even president : %u",
                 evenPresident, newEven);
        evenPresident = newEven;
      }

      if (oddPresident != evenPresident) {
        ndbout_c("    President role duplicated, Odd (%u), Even (%u)",
                 oddPresident, evenPresident);
      }
    }
  }

  ndbout << endl << endl;

  return NDBT_OK;
}

int runSplitLatency25PctFail(NDBT_Context *ctx, NDBT_Step *step) {
  /* Use dump commands to inject artificial inter-node latency
   * Use an error insert to cause latency to disappear when
   * a node observes > 25% of nodes failed.
   * This should trigger a race of FAIL_REQs from both sides
   * of the cluster, and can result in cluster failure
   */
  NdbRestarter restarter;
  Uint32 numNodes = restarter.getNumDbNodes();
  getNodeGroups(restarter);
  int num_replicas = (numNodes - numNoNodeGroups) / numNodeGroups;
  if (num_replicas != 2) {
    g_err << "[SKIPPED] Test skipped. Requires 2 replicas" << endl;
    return NDBT_SKIPPED;
  }

  /*
   * First set the ConnectCheckIntervalDelay to 1500
   */
  {
    int dump[] = {9994, 1500};
    restarter.dumpStateAllNodes(dump, 2);
  }

  {
    int val2[] = {DumpStateOrd::CmvmiSetRestartOnErrorInsert, 1};
    restarter.dumpStateAllNodes(val2, 2);
  }

  /* First the error insert which will drop latency (QMGR) */
  restarter.insertErrorInAllNodes(938);

  /* Now the dump code which causes the system to experience
   * latency along odd/even lines (CMVMI)
   *
   */
  int dumpStateArgs[] = {9990, 1};
  restarter.dumpStateAllNodes(dumpStateArgs, 2);

  /**
   * Now wait for half of cluster to die...
   */
  const int node_count = restarter.getNumDbNodes();
  ndbout_c("Waiting for half of cluster (%u/%u) to die", node_count / 2,
           node_count);
  int not_started = 0;
  do {
    not_started = 0;
    for (int i = 0; i < node_count; i++) {
      int nodeId = restarter.getDbNodeId(i);
      int status = restarter.getNodeStatus(nodeId);
      ndbout_c("Node %u status %u", nodeId, status);
      if (status == NDB_MGM_NODE_STATUS_NOT_STARTED) not_started++;
    }
    NdbSleep_MilliSleep(2000);
    ndbout_c("%u / %u in state NDB_MGM_NODE_STATUS_NOT_STARTED(%u)",
             not_started, node_count, NDB_MGM_NODE_STATUS_NOT_STARTED);
  } while (2 * not_started != node_count);

  ndbout_c("Restarting cluster");
  if (restarter.restartAll(false, true, true)) return NDBT_FAILED;

  ndbout_c("Waiting cluster not started");
  if (restarter.waitClusterNoStart()) return NDBT_FAILED;

  ndbout_c("Starting");
  if (restarter.startAll()) return NDBT_FAILED;

  if (restarter.waitClusterStarted()) return NDBT_FAILED;

  return NDBT_OK;
}

/*
  The purpose of this test is to check that a node failure is not
  misdiagnosed as a GCP stop. In other words, the timeout set to detect
  GCP stop must not be set so low that they are triggered before a
  cascading node failure has been detected.
  The test isolates the master node. This causes the master node to
  wait for the heartbeat from each of the other nodes to time
  out. Note that this happens sequentially for each node. Finally, the
  master is forced to run an arbitration (by using an error
  insert). The total time needed to detect the node failures is thus:

  (no_of_nodes - 1) * heartbeat_failure_time + arbitration_time

  The test then verifies that the node failed due to detcting that is was
  isolated and not due to GCP stop.
*/
int runIsolateMaster(NDBT_Context *ctx, NDBT_Step *step) {
  NdbRestarter restarter;

  const unsigned nodeCount = restarter.getNumDbNodes();

  if (nodeCount < 4) {
    /*
      With just two nodes, the isolated master wins the arbitration and
      the test would behave very differently. This case is not covered.
     */
    g_err << "At least four data nodes required to run test." << endl;
    return NDBT_SKIPPED;
  }

  const int masterId = restarter.getMasterNodeId();

  g_err << "Inserting errors 943 and 7145 in node " << masterId << endl;
  /*
     There is a corresponding CRASH_INSERTION(943), so the node will
     be restarted if it crashes due to being isolated from other
     nodes. If it crashes due to GCP stop, however, it will remain
     down.  In addition, the 943 error insert forces the master to
     run an arbitration that times out, even if it is isolated.
  */
  restarter.insertErrorInNode(masterId, 943);

  /*
    This error inserts sets the GCP stop and micro GCP timeouts to
    their minimal value, i.e. only the maximal time needed to detect
    node failure. That way, the test verifies the latter value is not
    set to low.
   */
  restarter.insertErrorInNode(masterId, 7145);

  /*
    Block signals between the master node and all other nodes. The
    master will wait for heartbeats from other nodes to time out,
    sequentially for each node. Finally, the master should decide that
    it cannot form a viable cluster and stop itself.
   */
  for (unsigned i = 0; i < nodeCount; i++) {
    if (restarter.getDbNodeId(i) != masterId) {
      // Block signals from master node.
      g_err << "Blocking node " << restarter.getDbNodeId(i)
            << " for signals from node " << masterId << endl;
      const int dumpStateArgs[] = {9992, masterId};
      int res = restarter.dumpStateOneNode(restarter.getDbNodeId(i),
                                           dumpStateArgs, 2);
      (void)res;  // Prevent compiler warning.
      assert(res == 0);

      // Block signals to master node.
      g_err << "Blocking node " << masterId << " for signals from node "
            << restarter.getDbNodeId(i) << endl;
      const int dumpStateArgs2[] = {9992, restarter.getDbNodeId(i)};
      res = restarter.dumpStateOneNode(masterId, dumpStateArgs2, 2);
      (void)res;  // Prevent compiler warning.
      assert(res == 0);
    }
  }

  g_err << "Waiting for node " << masterId << " to restart " << endl;

  g_info << "Subscribing to MGMD events..." << endl;

  NdbMgmd mgmd;
  mgmd.use_tls(opt_tls_search_path, opt_mgm_tls);
  if (!mgmd.connect()) {
    g_err << "Failed to connect to MGMD" << endl;
    return NDBT_FAILED;
  }

  if (!mgmd.subscribe_to_events()) {
    g_err << "Failed to subscribe to events" << endl;
    return NDBT_FAILED;
  }

  char restartEventMsg[200];
  // This is the message we expect to see when the master restarts.
  sprintf(restartEventMsg, "Node %d: Node shutdown completed, restarting.",
          masterId);

  const NDB_TICKS start = NdbTick_getCurrentTicks();

  while (true) {
    char buff[1000];

    if (mgmd.get_next_event_line(buff, sizeof(buff), 5 * 1000) &&
        strstr(buff, restartEventMsg) != NULL) {
      g_err << "Node " << masterId << " restarting." << endl;
      break;
    }

    g_info << "Mgmd event: " << buff << endl;

    /**
     * Assume default heartbeatIntervalDbDb (= 5 seconds).
     * After missing four heartbeat intervals in a row, a node is declared dead.
     * Thus, the maximum time for discovering a failure through the heartbeat
     * mechanism is five times the heartbeat interval = 25 seconds.
     */
    if (NdbTick_Elapsed(start, NdbTick_getCurrentTicks()).seconds() >
        (25 * nodeCount)) {
      g_err << "Waited " << (25 * nodeCount)
            << " seconds for master to restart." << endl;
      return NDBT_FAILED;
    }
  }

  /*
    Now unblock outgoing signals from the master. Signals to the master will be
    unblocked automatically as it restarts.
  */

  for (unsigned i = 0; i < nodeCount; i++) {
    if (restarter.getDbNodeId(i) != masterId) {
      g_err << "Unblocking node " << restarter.getDbNodeId(i)
            << " for signals from node " << masterId << endl;
      const int dumpStateArgs[] = {9993, masterId};
      int res = restarter.dumpStateOneNode(restarter.getDbNodeId(i),
                                           dumpStateArgs, 2);
      (void)res;  // Prevent compiler warning.
      assert(res == 0);
    }
  }

  g_err << "Waiting for node " << masterId << " to come back up again." << endl;
  if (restarter.waitClusterStarted() == 0) {
    // All nodes are up.
    return NDBT_OK;
  } else {
    g_err << "Failed to restart master node!" << endl;
    return NDBT_FAILED;
  }
}

int runMasterFailSlowLCP(NDBT_Context *ctx, NDBT_Step *step) {
  /* Motivated by bug# 13323589 */
  NdbRestarter res;

  if (res.getNumDbNodes() < 4) {
    g_err << "[SKIPPED] Test skipped. Requires at least 4 nodes" << endl;
    return NDBT_SKIPPED;
  }

  int master = res.getMasterNodeId();
  int otherVictim = res.getRandomNodePreferOtherNodeGroup(master, rand());
  int nextMaster = res.getNextMasterNodeId(master);
  nextMaster = (nextMaster == otherVictim)
                   ? res.getNextMasterNodeId(otherVictim)
                   : nextMaster;
  require(nextMaster != master);
  require(nextMaster != otherVictim);

  /* Get a node which is not current or next master */
  int slowNode = nextMaster;
  while ((slowNode == nextMaster) || (slowNode == otherVictim) ||
         (slowNode == master)) {
    slowNode = res.getRandomNotMasterNodeId(rand());
  }

  ndbout_c("master: %d otherVictim : %d nextMaster: %d slowNode: %d", master,
           otherVictim, nextMaster, slowNode);

  /* Steps :
   * 1. Insert slow LCP frag error in slowNode
   * 2. Start LCP
   * 3. Wait for LCP to start
   * 4. Kill at least two nodes including Master
   * 5. Wait for killed nodes to attempt to rejoin
   * 6. Remove slow LCP error
   * 7. Allow system to stabilise + check no errors
   */
  // 5073 = Delay on handling BACKUP_FRAGMENT_CONF in LQH
  if (res.insertErrorInNode(slowNode, 5073)) {
    return NDBT_FAILED;
  }

  {
    int req[1] = {DumpStateOrd::DihStartLcpImmediately};
    if (res.dumpStateOneNode(master, req, 1)) {
      return NDBT_FAILED;
    }
  }

  ndbout_c("Giving LCP time to start...");

  NdbSleep_SecSleep(10);

  ndbout_c("Killing other victim node (%u)...", otherVictim);

  if (res.restartOneDbNode(otherVictim, false, false, true)) {
    return NDBT_FAILED;
  }

  ndbout_c("Killing Master node (%u)...", master);

  if (res.restartOneDbNode(master, false, false, true)) {
    return NDBT_FAILED;
  }

  /*
     ndbout_c("Waiting for old Master node to enter NoStart state...");
     if (res.waitNodesNoStart(&master, 1, 10))
     return NDBT_FAILED;

     ndbout_c("Starting old Master...");
     if (res.startNodes(&master, 1))
     return NDBT_FAILED;

  */
  ndbout_c("Waiting for some progress on old Master and other victim restart");
  NdbSleep_SecSleep(15);

  ndbout_c("Now removing error insert on slow node (%u)", slowNode);

  if (res.insertErrorInNode(slowNode, 0)) {
    return NDBT_FAILED;
  }

  ndbout_c("Now wait a while to check stability...");
  NdbSleep_SecSleep(30);

  if (res.getNodeStatus(master) == NDB_MGM_NODE_STATUS_NOT_STARTED) {
    ndbout_c("Old Master needs kick to restart");
    if (res.startNodes(&master, 1)) {
      return NDBT_FAILED;
    }
  }

  ndbout_c("Wait for cluster recovery...");
  if (res.waitClusterStarted()) {
    return NDBT_FAILED;
  }

  ndbout_c("Done");
  return NDBT_OK;
}

/*
 Check that create big table and delete rows followed by node
 restart does not leak memory.

 See bugs,
 Bug #18683398 MEMORY LEAK DURING ROLLING RESTART
 Bug #18731008 NDB : AVOID MAPPING EMPTY PAGES DUE TO DELETES DURING NR
 */
int runDeleteRestart(NDBT_Context *ctx, NDBT_Step *step) {
  NdbRestarter res;
  NdbDictionary::Dictionary *pDict = GETNDB(step)->getDictionary();

  if (runCreateBigTable(ctx, step) != NDBT_OK) {
    return NDBT_FAILED;
  }

  res.getNumDbNodes();  // will force it to connect...

  /**
   * Get memory usage
   */
  struct ndb_mgm_events *time0 =
      ndb_mgm_dump_events(res.handle, NDB_LE_MemoryUsage, 0, 0);
  if (!time0) {
    ndbout_c("ERROR: failed to fetch report!");
    return NDBT_FAILED;
    ;
  }

  printf("memory usage:\n");
  Uint32 t0_minpages = ~Uint32(0);
  Uint32 t0_maxpages = 0;
  for (int i = 0; i < time0->no_of_events; i++) {
    if (time0->events[i].MemoryUsage.block != DBTUP) continue;

    printf("node %u pages: %u\n", time0->events[i].source_nodeid,
           time0->events[i].MemoryUsage.pages_used);

    if (time0->events[i].MemoryUsage.pages_used < t0_minpages)
      t0_minpages = time0->events[i].MemoryUsage.pages_used;
    if (time0->events[i].MemoryUsage.pages_used > t0_maxpages)
      t0_maxpages = time0->events[i].MemoryUsage.pages_used;
  }

  /**
   * Stop one node
   */
  int node = res.getNode(NdbRestarter::NS_RANDOM);
  ndbout_c("node: %d", node);
  if (res.restartOneDbNode(node,
                           /** initial */ false,
                           /** nostart */ true,
                           /** abort   */ true))
    return NDBT_FAILED;

  if (res.waitNodesNoStart(&node, 1)) return NDBT_FAILED;

  /**
   * Then clear table it...
   */
  {
    BaseString name;
    name.assfmt("_%s", ctx->getTab()->getName());
    const NdbDictionary::Table *pTab = pDict->getTable(name.c_str());
    UtilTransactions trans(*pTab);
    trans.clearTable(GETNDB(step));
  }

  /**
   * Create a new big table...
   */
  ctx->setProperty("PREFIX", "2");
  if (runCreateBigTable(ctx, step) != NDBT_OK) return NDBT_FAILED;

  /**
   * Then start node
   */
  res.startNodes(&node, 1);
  res.waitClusterStarted();
  CHK_NDB_READY(GETNDB(step));

  /**
   * Get memory usage
   */
  struct ndb_mgm_events *time1 =
      ndb_mgm_dump_events(res.handle, NDB_LE_MemoryUsage, 0, 0);
  if (!time1) {
    ndbout_c("ERROR: failed to fetch report!");
    return NDBT_FAILED;
    ;
  }

  printf("memory usage:\n");
  Uint32 t1_minpages = ~Uint32(0);
  Uint32 t1_maxpages = 0;
  for (int i = 0; i < time1->no_of_events; i++) {
    if (time1->events[i].MemoryUsage.block != DBTUP) continue;

    printf("node %u pages: %u\n", time1->events[i].source_nodeid,
           time1->events[i].MemoryUsage.pages_used);

    if (time1->events[i].MemoryUsage.pages_used < t1_minpages)
      t1_minpages = time1->events[i].MemoryUsage.pages_used;
    if (time1->events[i].MemoryUsage.pages_used > t1_maxpages)
      t1_maxpages = time1->events[i].MemoryUsage.pages_used;
  }

  {  // Drop table 1
    BaseString name;
    name.assfmt("_%s", ctx->getTab()->getName());
    pDict->dropTable(name.c_str());
  }

  {  // Drop table 2
    BaseString name;
    name.assfmt("2_%s", ctx->getTab()->getName());
    pDict->dropTable(name.c_str());
  }

  /**
   * Verification...
   *   each node should have roughly the same now as before
   */
  bool ok = true;
  int maxpctdiff = 10;
  for (int i = 0; i < time0->no_of_events; i++) {
    if (time0->events[i].MemoryUsage.block != DBTUP) continue;

    unsigned node = time0->events[i].source_nodeid;
    for (int j = 0; j < time1->no_of_events; j++) {
      if (time1->events[j].MemoryUsage.block != DBTUP) continue;

      if (time1->events[j].source_nodeid != node) continue;

      int diff = time0->events[i].MemoryUsage.pages_used -
                 time1->events[j].MemoryUsage.pages_used;

      if (diff < 0) diff = -diff;

      int diffpct = 0;
      if (time0->events[i].MemoryUsage.pages_used > 0)
        diffpct = (100 * diff) / time0->events[i].MemoryUsage.pages_used;
      ndbout_c("node %u pages %u - %u => diff pct: %u%% (max: %u) => %s", node,
               time0->events[i].MemoryUsage.pages_used,
               time1->events[j].MemoryUsage.pages_used, diffpct, maxpctdiff,
               diffpct <= maxpctdiff ? "OK" : "FAIL");

      if (diffpct > maxpctdiff) ok = false;
      break;
    }
  }

  free(time0);
  free(time1);

  return ok ? NDBT_OK : NDBT_FAILED;
}

int master_err[] = {7025,  // LCP_FRG_REP in DIH
                    5056,  // LCP complete rep from LQH
                    7191,  // execLCP_COMPLETE_REP in DIH
                    7015,  // execSTART_LCP_CONF in DIH
                    0};

static struct {
  int errnum;
  bool obsolete;
} other_err[] = {
    {7205, false},  // execMASTER_LCPREQ
    {7206, true},   // execEMPTY_LCP_CONF (not in use since 7.4.3)
    {7230, false},  // sendMASTER_LCPCONF and die
    {7232, false},  // Die after sending MASTER_LCPCONF
    {0, false},
};

int runLCPTakeOver(NDBT_Context *ctx, NDBT_Step *step) {
  NdbRestarter res;
  if (res.getNumDbNodes() < 4) {
    g_err << "[SKIPPED] Test skipped. Requires at least 4 nodes" << endl;
    ctx->stopTest();
    return NDBT_SKIPPED;
  }

  for (int i = 0; master_err[i] != 0; i++) {
    int errno1 = master_err[i];
    for (int j = 0; other_err[j].errnum != 0; j++) {
      int errno2 = other_err[j].errnum;
      bool only_master_crash = other_err[j].obsolete;

      /**
       * we want to kill master,
       *   and kill another node during LCP take-ove (not new master)
       */
      NdbRestarter res;
      int master = res.getMasterNodeId();
      int next = res.getNextMasterNodeId(master);
    loop:
      int victim = res.getRandomNodePreferOtherNodeGroup(master, rand());
      while (next == victim) goto loop;

      ndbout_c("master: %u next: %u victim: %u master-err: %u victim-err: %u",
               master, next, victim, errno1, errno2);

      int val2[] = {DumpStateOrd::CmvmiSetRestartOnErrorInsert, 1};
      res.dumpStateOneNode(master, val2, 2);
      res.dumpStateOneNode(victim, val2, 2);
      res.insertErrorInNode(next, 7233);
      res.insertErrorInNode(victim, errno2);
      res.insertErrorInNode(master, errno1);

      int val1[] = {7099};
      res.dumpStateOneNode(master, val1, 1);
      int list[] = {master, victim};
      int cnt = NDB_ARRAY_SIZE(list);
      if (only_master_crash) {
        cnt = 1;
      }
      if (res.waitNodesNoStart(list, cnt)) {
        return NDBT_FAILED;
      }
      if (res.startNodes(list, cnt)) {
        return NDBT_FAILED;
      }
      if (res.waitClusterStarted()) {
        return NDBT_FAILED;
      }
      if (only_master_crash) {
        /*
         * Error set in victim should never be reached, so it will not
         * be cleared, nor node restarted.  Clearing error here after
         * test case succeeded.
         */
        res.insertErrorInNode(victim, 0);
      }
    }
  }

  ctx->stopTest();
  return NDBT_OK;
}

int runBug16007980(NDBT_Context *ctx, NDBT_Step *step) {
  NdbRestarter res;

  if (res.getNumNodeGroups() < 2) {
    g_err << "[SKIPPED] Test requires at least 2 node groups." << endl;
    return NDBT_SKIPPED;
  }
  if (res.getMaxConcurrentNodeFailures() < 2) {
    g_err << "[SKIPPED] Configuration cannot handle 2 node failures." << endl;
    return NDBT_SKIPPED;
  }

  int loops = ctx->getNumLoops();
  for (int i = 0; i < loops; i++) {
    int master = res.getMasterNodeId();
    int node1 = res.getRandomNodeSameNodeGroup(master, rand());
    int node2 = res.getRandomNodeOtherNodeGroup(master, rand());

    ndbout_c("master: %u node1: %u node2: %u", master, node1, node2);

    ndbout_c("restart node %u nostart", node2);
    res.restartNodes(&node2, 1,
                     NdbRestarter::NRRF_NOSTART | NdbRestarter::NRRF_ABORT);
    CHECK(res.waitNodesNoStart(&node2, 1) == 0, "");

    ndbout_c("prepare node %u to crash while node %u is starting", node1,
             node2);
    ndbout_c("dump/error insert 939 into node %u", node1);
    int dump[] = {939, node2};
    res.dumpStateOneNode(node1, dump, NDB_ARRAY_SIZE(dump));

    ndbout_c("error insert 940 into node %u", node1);
    res.insertErrorInNode(node1, 940);

    int val2[] = {DumpStateOrd::CmvmiSetRestartOnErrorInsert, 1};
    res.dumpStateOneNode(node1, val2, 2);

    res.insertErrorInNode(node2, 932);  // Expect node 2 to crash with error 932
    res.dumpStateOneNode(node2, val2, 2);

    ndbout_c("starting node %u", node2);
    res.startNodes(&node2, 1);

    /**
     * Now both should have failed!
     */
    int list[] = {node1, node2};
    ndbout_c("waiting for node %u and %u nostart", node1, node2);
    CHECK(res.waitNodesNoStart(list, NDB_ARRAY_SIZE(list)) == 0, "");

    ndbout_c("starting %u and %u", node1, node2);
    res.startNodes(list, NDB_ARRAY_SIZE(list));

    ndbout_c("wait cluster started");
    CHECK(res.waitClusterStarted() == 0, "");
  }

  return NDBT_OK;
}

int runTestScanFragWatchdog(NDBT_Context *ctx, NDBT_Step *step) {
  /* Setup an error insert, then start a checkpoint */
  NdbRestarter restarter;
  if (restarter.getNumDbNodes() < 2) {
    g_err << "[SKIPPED] Insufficient nodes for test." << endl;
    ctx->stopTest();
    return NDBT_SKIPPED;
  }

  do {
    g_err << "Injecting fault to suspend LCP frag scan..." << endl;
    Uint32 victim = restarter.getNode(NdbRestarter::NS_RANDOM);
    Uint32 otherNode = 0;
    do {
      otherNode = restarter.getNode(NdbRestarter::NS_RANDOM);
    } while (otherNode == victim);

    // Setting 'RestartOnErrorInsert = 2' will auto restart 'victim'
    int val2[] = {DumpStateOrd::CmvmiSetRestartOnErrorInsert, 2};
    if (restarter.dumpStateOneNode(victim, val2, 2) != 0) {
      g_err << "Failed setting dump state 'RestartOnErrorInsert'" << endl;
      break;
    }

    if (restarter.insertErrorInNode(victim, 10055) !=
        0) /* Cause LCP frag scan to halt */
    {
      g_err << "Error insert failed." << endl;
      break;
    }
    if (ctx->getProperty("WatchdogKillFail", Uint32(0))) {
      if (restarter.insertErrorInNode(victim, 5086) !=
          0) /* Disable watchdog kill */
      {
        g_err << "Error insert failed." << endl;
        break;
      }
      if (restarter.insertErrorInNode(victim, 942) !=
          0) /* Disable self-kill via Isolation */
      {
        g_err << "Error insert failed." << endl;
        break;
      }
      /* Can only be killed by others disconnecting me */
    } else {
      if (restarter.insertErrorInNode(victim, 5075) !=
          0) /* Treat watchdog fail as test success */
      {
        g_err << "Error insert failed." << endl;
        break;
      }
    }

    g_err << "Triggering LCP..." << endl;
    /* Now trigger LCP, in case the concurrent updates don't */
    {
      int startLcpDumpCode = 7099;
      if (restarter.dumpStateOneNode(victim, &startLcpDumpCode, 1)) {
        g_err << "Dump state failed." << endl;
        break;
      }
    }

    g_err << "Subscribing to MGMD events..." << endl;

    NdbMgmd mgmd;
    mgmd.use_tls(opt_tls_search_path, opt_mgm_tls);
    if (!mgmd.connect()) {
      g_err << "Failed to connect to MGMD" << endl;
      break;
    }

    if (!mgmd.subscribe_to_events()) {
      g_err << "Failed to subscribe to events" << endl;
      break;
    }

    g_err << "Waiting to hear of LCP completion..." << endl;
    Uint32 completedLcps = 0;
    Uint64 maxWaitSeconds = 240;
    Uint64 endTime = NdbTick_CurrentMillisecond() + (maxWaitSeconds * 1000);

    while (NdbTick_CurrentMillisecond() < endTime) {
      char buff[512];

      if (!mgmd.get_next_event_line(buff, sizeof(buff), 10 * 1000)) {
        g_err << "Failed to get event line " << endl;
        break;
      }

      // g_err << "Event : " << buff;

      if (strstr(buff, "Local checkpoint") && strstr(buff, "completed")) {
        completedLcps++;
        g_err << "LCP " << completedLcps << " completed." << endl;

        if (completedLcps == 2) break;

        /* Request + wait for another... */
        {
          int startLcpDumpCode = 7099;
          if (restarter.dumpStateOneNode(otherNode, &startLcpDumpCode, 1)) {
            g_err << "Dump state failed." << endl;
            break;
          }
        }
      }
    }

    if (completedLcps != 2) {
      g_err << "Some problem while waiting for LCP completion" << endl;
      break;
    }

    /* Now wait for the node to recover */
    if (restarter.waitNodesStarted((const int *)&victim, 1, 120) != 0) {
      g_err << "Failed waiting for node " << victim << "to start" << endl;
      break;
    }

    ctx->stopTest();
    return NDBT_OK;
  } while (0);

  ctx->stopTest();
  return NDBT_FAILED;
}

/**
 * The function remembers the old values such that they can be restored.
 * If the configuration doesn't contain any value then it will be restored
 * to 0 (which isn't generally correct, but correct for all current use
 * cases).
 */
static Uint32 setConfigValueAndRestartNode(NdbMgmd *mgmd, Uint32 *keys,
                                           Uint32 *values, Uint32 num_values,
                                           int nodeId, bool all_nodes,
                                           NdbRestarter *restarter,
                                           bool initial_nr) {
  g_err << "nodeId = " << nodeId << endl;
  // Get the binary config
  Config conf;
  if (!mgmd->get_config(conf)) {
    g_err << "Failed to get config from ndb_mgmd." << endl;
    return NDBT_FAILED;
  }
  // Set the key
  ConfigValues::Iterator iter(conf.m_configuration->m_config_values);
  Uint32 oldValue[4];
  for (Uint32 i = 0; i < 4; i++) {
    oldValue[i] = 0;
  }
  require(num_values <= 4);
  bool first = true;
  for (int i = 0; i < ABS_MAX_NODES; i++)
  {
    if (!iter.openSection(CFG_SECTION_NODE, i))
      continue;
    Uint32 nodeid = 0;
    Uint32 node_type = Uint32(~0);
    require(iter.get(CFG_TYPE_OF_SECTION, &node_type));
    if (node_type != NODE_TYPE_DB)
      continue;
    iter.get(CFG_NODE_ID, &nodeid);
    if (all_nodes) {
      for (Uint32 i = 0; i < num_values; i++) {
        Uint32 prev_old_value = oldValue[i];
        if (iter.get(keys[i], &oldValue[i])) {
          iter.set(keys[i], values[i]);
        }
        if (!first && prev_old_value != oldValue[i]) {
          iter.closeSection();
          g_err << "Failed since node configs not equal" << endl;
          return NDBT_FAILED;
        }
        if (!first) {
          values[i] = oldValue[i];
        }
      }
      first = false;
      iter.closeSection();
    } else if ((int)nodeid == nodeId) {
      for (Uint32 i = 0; i < num_values; i++) {
        if (!iter.get(keys[i], &oldValue[i])) {
          oldValue[i] = 0;
        }
        g_info << "Set key " << keys[i] << " to " << values[i] << endl;
        g_info << "Node is " << nodeid << endl;
        require(iter.set(keys[i], values[i]));
        values[i] = oldValue[i];
      }
    }
    iter.closeSection();
  }
  // Set the modified config
  if (!mgmd->set_config(conf)) {
    g_err << "Failed to set config in ndb_mgmd." << endl;
    return NDBT_FAILED;
  }
  NdbSleep_SecSleep(5);  // Give MGM server time to restart
  g_err << "Restarting node " << nodeId << " to apply config change.." << endl;
  if (restarter->restartOneDbNode(nodeId, initial_nr, false, true)) {
    g_err << "Failed to restart node." << endl;
    return NDBT_FAILED;
  }
  if (restarter->waitNodesStarted(&nodeId, 1) != 0) {
    g_err << "Failed waiting for node started." << endl;
    return NDBT_FAILED;
  }
  return NDBT_OK;
}

int runChangeNumLogPartsINR(NDBT_Context *ctx, NDBT_Step *step) {
  NdbRestarter restarter;
  if (restarter.getNumDbNodes() < 2) {
    g_err << "[SKIPPED] Insufficient nodes for test." << endl;
    ctx->stopTest();
    return NDBT_SKIPPED;
  }
  int node_1 = restarter.getDbNodeId(0);
  if (node_1 == -1) {
    g_err << "Failed to find node id of data node" << endl;
    return NDBT_FAILED;
  }
  NdbMgmd mgmd;
  Uint32 key;
  Uint32 value;
  key = CFG_DB_NO_REDOLOG_PARTS;

  mgmd.use_tls(opt_tls_search_path, opt_mgm_tls);
  if (!mgmd.connect()) {
    g_err << "Failed to connect to ndb_mgmd." << endl;
    ctx->stopTest();
    return NDBT_FAILED;
  }
  value = 8;
  if (setConfigValueAndRestartNode(&mgmd, &key, &value, 1, node_1, false,
                                   &restarter, true) == NDBT_FAILED) {
    g_err << "Failed to change first node to 8 log parts" << endl;
    ctx->stopTest();
    return NDBT_FAILED;
  }
  Uint32 save_value = value;

  value = 6;
  if (setConfigValueAndRestartNode(&mgmd, &key, &value, 1, node_1, false,
                                   &restarter, true) == NDBT_FAILED) {
    g_err << "Failed to change first node to 6 log parts" << endl;
    ctx->stopTest();
    return NDBT_FAILED;
  }
  if (setConfigValueAndRestartNode(&mgmd, &key, &save_value, 1, node_1, false,
                                   &restarter, true) == NDBT_FAILED) {
    g_err << "Failed to change first node to original log parts" << endl;
    ctx->stopTest();
    return NDBT_FAILED;
  }
  ctx->stopTest();
  return NDBT_OK;
}

static int get_num_exec_threads(Ndb_cluster_connection *connection,
                                Uint32 nodeId, bool *is_ndbmtd = nullptr) {
  NdbInfo ndbinfo(connection, "ndbinfo/");
  if (!ndbinfo.init()) {
    g_err << "ndbinfo.init failed" << endl;
    return -1;
  }

  const NdbInfo::Table *table;
  if (ndbinfo.openTable("ndbinfo/threads", &table) != 0) {
    g_err << "Failed to openTable(threads)" << endl;
    return -1;
  }

  NdbInfoScanOperation *scanOp = nullptr;
  if (ndbinfo.createScanOperation(table, &scanOp)) {
    g_err << "No NdbInfoScanOperation" << endl;
    ndbinfo.closeTable(table);
    return -1;
  }

  if (scanOp->readTuples() != 0) {
    g_err << "scanOp->readTuples failed" << endl;
    ndbinfo.releaseScanOperation(scanOp);
    ndbinfo.closeTable(table);
    return -1;
  }

  const NdbInfoRecAttr *node_id_col = scanOp->getValue("node_id");
  const NdbInfoRecAttr *thr_no_col = scanOp->getValue("thr_no");
  const NdbInfoRecAttr *thr_name_col = scanOp->getValue("thread_name");

  if (scanOp->execute() != 0) {
    g_err << "scanOp->execute failed" << endl;
    ndbinfo.releaseScanOperation(scanOp);
    ndbinfo.closeTable(table);
    return -1;
  }

  bool found_node_id = false;
  Uint32 thread_no = 0;
  // Iterate through the result list
  do {
    const int scan_next_result = scanOp->nextResult();
    if (scan_next_result == -1) {
      g_err << "Failure to process ndbinfo records" << endl;
      ndbinfo.releaseScanOperation(scanOp);
      ndbinfo.closeTable(table);
      return -1;
    }
    if (scan_next_result == 0) {
      // All ndbinfo records processed
      ndbinfo.releaseScanOperation(scanOp);
      ndbinfo.closeTable(table);
      if (!found_node_id) return 0;
      if (thread_no == 0 && is_ndbmtd != nullptr) {
        /*
         * Only one thread, thread name is:
         * ndbd: 'main'
         * ndbmtd: 'main_rep_recv'
         */
        *is_ndbmtd = !strcmp(thr_name_col->c_str(), "main_rep_recv");
      }
      return thread_no + 1;

    } else {
      // Check thread_no of records from given nodeId
      const Uint32 node_id_record = node_id_col->u_32_value();
      if (node_id_record != nodeId) continue;
      found_node_id = true;
      thread_no = thr_no_col->u_32_value();
    }
  } while (true);
}

int runChangeNumLDMsNR(NDBT_Context *ctx, NDBT_Step *step) {
  NdbRestarter restarter;
  if (restarter.getNumDbNodes() < 2) {
    g_err << "[SKIPPED] Insufficient nodes for test." << endl;
    ctx->stopTest();
    return NDBT_SKIPPED;
  }
  int node_1 = restarter.getDbNodeId(0);
  int node_2 = restarter.getDbNodeId(1);
  if (node_1 == -1 || node_2 == -1) {
    g_err << "Failed to find node ids of data nodes" << endl;
    return NDBT_FAILED;
  }

  bool is_ndbmtd1 = false;
  bool is_ndbmtd2 = false;
  int node1_no_threads =
      get_num_exec_threads(&ctx->m_cluster_connection, node_1, &is_ndbmtd1);

  int node2_no_threads =
      get_num_exec_threads(&ctx->m_cluster_connection, node_2, &is_ndbmtd2);
  g_err << "Node: " << node_1 << ", num exec threads: " << node1_no_threads
        << ", is ndbmtd: " << is_ndbmtd1 << endl;
  g_err << "Node: " << node_2 << ", num exec threads: " << node2_no_threads
        << ", is ndbmtd: " << is_ndbmtd2 << endl;

  if (!(is_ndbmtd1 && is_ndbmtd2)) {
    g_err << "[SKIPPED] Test is useful only for clusters running multi threaded"
             " data node (ndbmtd)"
          << endl;
    ctx->stopTest();
    return NDBT_SKIPPED;
  }
  NdbMgmd mgmd;
  Uint32 keys[2];
  Uint32 values[2];
  Uint32 save_values_first[2];
  Uint32 save_values_second[2];
  keys[0] = CFG_DB_AUTO_THREAD_CONFIG;
  keys[1] = CFG_DB_NUM_CPUS;

  mgmd.use_tls(opt_tls_search_path, opt_mgm_tls);
  if (!mgmd.connect()) {
    g_err << "Failed to connect to ndb_mgmd." << endl;
    ctx->stopTest();
    return NDBT_FAILED;
  }
  values[0] = 1;
  values[1] = 16;
  if (setConfigValueAndRestartNode(&mgmd, &keys[0], &values[0], 2, node_1,
                                   false, &restarter, false) == NDBT_FAILED) {
    g_err << "Failed to change first node" << endl;
    ctx->stopTest();
    return NDBT_FAILED;
  }
  save_values_first[0] = values[0];
  save_values_first[1] = values[1];
  values[0] = 1;
  values[1] = 16;
  if (setConfigValueAndRestartNode(&mgmd, &keys[0], &values[0], 2, node_2,
                                   false, &restarter, false) == NDBT_FAILED) {
    g_err << "Failed to change second node" << endl;
    ctx->stopTest();
    return NDBT_FAILED;
  }
  save_values_second[0] = values[0];
  save_values_second[1] = values[1];
  for (Uint32 test_index = 0; test_index < 8; test_index++) {
    switch (test_index) {
      case 0: {
        values[0] = 1;
        values[1] = 2;
        break;
      }
      case 1: {
        values[0] = 1;
        values[1] = 4;
        break;
      }
      case 2: {
        values[0] = 1;
        values[1] = 8;
        break;
      }
      case 3: {
        values[0] = 1;
        values[1] = 12;
        break;
      }
      case 4: {
        values[0] = 1;
        values[1] = 16;
        break;
      }
      case 5: {
        values[0] = 1;
        values[1] = 20;
        break;
      }
      case 6: {
        values[0] = 1;
        values[1] = 16;
        break;
      }
      case 7: {
        values[0] = 1;
        values[1] = 10;
        break;
      }
      default: {
        assert(false);
        break;
      }
    }
    if (setConfigValueAndRestartNode(&mgmd, &keys[0], &values[0], 2, node_2,
                                     false, &restarter, false) == NDBT_FAILED) {
      g_err << "Failed to change second node, step " << test_index << endl;
      ctx->stopTest();
      return NDBT_FAILED;
    }
  }
  int ret_code =
      setConfigValueAndRestartNode(&mgmd, &keys[0], &save_values_first[0], 2,
                                   node_1, false, &restarter, false);
  if (ret_code == NDBT_FAILED) {
    g_err << "Failed to change back first node" << endl;
    ctx->stopTest();
    return NDBT_FAILED;
  }
  ret_code =
      setConfigValueAndRestartNode(&mgmd, &keys[0], &save_values_second[0], 2,
                                   node_2, false, &restarter, false);
  if (ret_code == NDBT_FAILED) {
    g_err << "Failed to change back second node" << endl;
    ctx->stopTest();
    return NDBT_FAILED;
  }
  ctx->stopTest();
  return NDBT_OK;
}

int runTestScanFragWatchdogDisable(NDBT_Context *ctx, NDBT_Step *step) {
  NdbRestarter restarter;
  if (restarter.getNumDbNodes() < 2) {
    g_err << "[SKIPPED] Insufficient nodes for test." << endl;
    ctx->stopTest();
    return NDBT_SKIPPED;
  }
  Uint32 lcp_watchdog_limit = 0;
  int victim = restarter.getNode(NdbRestarter::NS_RANDOM);
  do {
    NdbMgmd mgmd;
    mgmd.use_tls(opt_tls_search_path, opt_mgm_tls);
    if (!mgmd.connect()) {
      g_err << "Failed to connect to ndb_mgmd." << endl;
      break;
    }
    g_err << "Disabling LCP frag scan watchdog..." << endl;

    // to disable the LCP frag scan watchdog, set
    // CFG_DB_LCP_SCAN_WATCHDOG_LIMIT = 0
    lcp_watchdog_limit = 0;
    Uint32 key = CFG_DB_LCP_SCAN_WATCHDOG_LIMIT;
    if (setConfigValueAndRestartNode(&mgmd, &key, &lcp_watchdog_limit, 1,
                                     victim, true, &restarter,
                                     false) == NDBT_FAILED)
      break;

    g_err << "Injecting fault in node " << victim;
    g_err << " to suspend LCP frag scan..." << endl;
    if (restarter.insertErrorInNode(victim, 10055) != 0) {
      g_err << "Error insert failed." << endl;
      break;
    }

    g_err << "Creating table for LCP frag scan..." << endl;
    runLoadTable(ctx, step);

    g_err << "Triggering LCP..." << endl;
    {
      int startLcpDumpCode = 7099;
      if (restarter.dumpStateAllNodes(&startLcpDumpCode, 1)) {
        g_err << "Dump state failed." << endl;
        break;
      }
    }

    if (!mgmd.subscribe_to_events()) {
      g_err << "Failed to subscribe to mgmd events." << endl;
      break;
    }

    g_err << "Waiting for activity from LCP Frag watchdog..." << endl;
    Uint64 maxWaitSeconds = 240;
    Uint64 endTime = NdbTick_CurrentMillisecond() + (maxWaitSeconds * 1000);
    int result = NDBT_OK;
    while (NdbTick_CurrentMillisecond() < endTime) {
      char buff[512];

      if (!mgmd.get_next_event_line(buff, sizeof(buff), 10 * 1000)) {
        g_err << "Failed to get event line." << endl;
        result = NDBT_FAILED;
        break;
      }
      if (strstr(buff, "Local checkpoint") && strstr(buff, "completed")) {
        g_err << "Failed to disable LCP Frag watchdog." << endl;
        result = NDBT_FAILED;
        break;
      }
    }
    if (result == NDBT_FAILED) break;

    g_err << "No LCP activity: LCP Frag watchdog successfully disabled..."
          << endl;
    g_err << "Restoring default LCP Frag watchdog config..." << endl;
    if (setConfigValueAndRestartNode(&mgmd, &key, &lcp_watchdog_limit, 1,
                                     victim, true, &restarter,
                                     false) == NDBT_FAILED)
      break;

    ctx->stopTest();
    return NDBT_OK;
  } while (0);

  // Insert error code to resume LCP in case node halted
  if (restarter.insertErrorInNode(victim, 0) != 0) {
    g_err << "Test cleanup failed: failed to resume LCP." << endl;
  }
  ctx->stopTest();
  return NDBT_FAILED;
}

int runBug16834416(NDBT_Context *ctx, NDBT_Step *step) {
  Ndb *pNdb = GETNDB(step);
  NdbRestarter restarter;

  if (restarter.getNumDbNodes() < 2) {
    g_err << "[SKIPPED] Insufficient nodes for test." << endl;
    ctx->stopTest();
    return NDBT_SKIPPED;
  }

  int loops = ctx->getNumLoops();
  for (int i = 0; i < loops; i++) {
    ndbout_c("running big trans");
    HugoOperations ops(*ctx->getTab());
    ops.startTransaction(pNdb);
    ops.pkInsertRecord(0, 1024);  // 1024 rows
    ops.execute_NoCommit(pNdb, AO_IgnoreError);

    // TC node id
    Uint32 nodeId = ops.getTransaction()->getConnectedNodeId();

    int errcode = 8054;
    ndbout_c("TC: %u => kill kill kill (error: %u)", nodeId, errcode);

    int val2[] = {DumpStateOrd::CmvmiSetRestartOnErrorInsert, 1};
    restarter.dumpStateOneNode(nodeId, val2, 2);
    restarter.insertErrorInNode(nodeId, errcode);

    ops.execute_Commit(pNdb, AO_IgnoreError);

    int victim = (int)nodeId;
    restarter.waitNodesNoStart(&victim, 1);
    restarter.startAll();
    restarter.waitClusterStarted();
    CHK_NDB_READY(pNdb);

    ops.closeTransaction(pNdb);
    ops.clearTable(pNdb);

    int val3[] = {4003};  // Check TC/LQH CommitAckMarker leak
    restarter.dumpStateAllNodes(val3, 1);
  }

  restarter.insertErrorInAllNodes(0);
  return NDBT_OK;
}

enum LCPFSStopCases {
  NdbFsError1,
  NdbFsError2,
  NdbFsErrScanActive,
  NdbFsErrAfterScan,
  NUM_CASES
};

static int runLoadTable500k(NDBT_Context *ctx, NDBT_Step *step) {
  /* The scan-active append-failure window only opens when the file
   * thread writes while the fragment scan is still running, which
   * needs several hundred KB of data per fragment — independent of
   * the -r option.
   */
  int records = ctx->getNumRecords();
  if (records < 500000) records = 500000;
  HugoTransactions hugoTrans(*ctx->getTab());
  if (hugoTrans.loadTable(GETNDB(step), records) != 0) {
    return NDBT_FAILED;
  }
  g_err << "Loaded " << records << " records" << endl;
  return NDBT_OK;
}

static int triggerLcpAllNodes(NdbRestarter &restarter) {
  /* DumpStateOrd 7099 starts an LCP only when the DIH master handles
   * it (a non-master merely bumps its local LCP counter); send it to
   * every data node (a dead victim is tolerated) instead of guessing
   * which node the master is. */
  int startLcpDumpCode = 7099;
  int triggered = 0;
  for (int n = 0; n < restarter.getNumDbNodes(); n++) {
    int nodeId = restarter.getDbNodeId(n);
    if (restarter.dumpStateOneNode(nodeId, &startLcpDumpCode, 1) == 0)
      triggered++;
  }
  return (triggered > 0) ? 0 : -1;
}

int runTestLcpFsErr(NDBT_Context *ctx, NDBT_Step *step) {
  /* Setup an error insert, then start a checkpoint */
  NdbRestarter restarter;
  if (restarter.getNumDbNodes() < 2) {
    g_err << "[SKIPPED] Insufficient nodes for test." << endl;
    ctx->stopTest();
    return NDBT_SKIPPED;
  }

  g_err << "Subscribing to MGMD events..." << endl;

  int filter[] = {15, NDB_MGM_EVENT_CATEGORY_CHECKPOINT,
                  15, NDB_MGM_EVENT_CATEGORY_STARTUP, 0};
  NdbLogEventHandle handle =
      ndb_mgm_create_logevent_handle(restarter.handle, filter);

  int scenario = (int)ctx->getProperty("LCPFSErrFirstCase", Uint32(NdbFsError1));
  const int lastScenario =
      (int)ctx->getProperty("LCPFSErrLastCase", Uint32(NdbFsError2));
  bool failed = false;

  do {
    g_err << "Injecting fault " << scenario << " to suspend LCP frag scan..."
          << endl;
    Uint32 victim = restarter.getNode(NdbRestarter::NS_RANDOM);
    g_err << "Victim node " << victim << endl;

    // Setting 'RestartOnErrorInsert = 2' will auto restart 'victim'
    int val2[] = {DumpStateOrd::CmvmiSetRestartOnErrorInsert, 2};
    if (restarter.dumpStateOneNode(victim, val2, 2) != 0) {
      g_err << "Failed setting dump state 'RestartOnErrorInsert'" << endl;
      failed = true;
      break;
    }

    Uint32 lcpsRequired = 2;
    switch (scenario) {
      case NdbFsError1: {
        if (restarter.insertErrorInNode(victim, 10044) != 0) {
          g_err << "Error insert 10044 failed." << endl;
          failed = true;
        }
        lcpsRequired = 6;
        break;
      }
      case NdbFsError2: {
        if (restarter.insertErrorInNode(victim, 10045) != 0) {
          g_err << "Error insert 10045 failed." << endl;
          failed = true;
        }
        lcpsRequired = 6;
        break;
      }
      case NdbFsErrScanActive: {
        /* Non-crashing append failure while the LCP scan still owns the
         * file. The victim must die reporting the injected file system
         * error, not an internal program error.
         */
        if (restarter.insertErrorInNode(victim, 10064) != 0) {
          g_err << "Error insert 10064 failed." << endl;
          failed = true;
          break;
        }
        /* Update a large row range AFTER arming the insert, so the
         * following LCPs write several hundred KB per fragment while
         * the scan is still active regardless of what earlier LCPs
         * already checkpointed. The victim is expected to die during
         * the churn or the following LCPs — errors are ignored.
         */
        {
          HugoTransactions hugoTrans(*ctx->getTab());
          (void)hugoTrans.pkUpdateRecords(GETNDB(step), 200000);
        }
        lcpsRequired = 6;
        break;
      }
      case NdbFsErrAfterScan: {
        /* Non-crashing append failure after the LCP fragment scan has
         * completed (post-scan buffer flush, small fragments flush only
         * then). The victim must die reporting the injected file system
         * error, not an internal program error.
         */
        if (restarter.insertErrorInNode(victim, 10065) != 0) {
          g_err << "Error insert 10065 failed." << endl;
          failed = true;
          break;
        }
        /* Touch the rows AFTER arming the insert so the next LCP has
         * real per-fragment work — an idle LCP round would never append
         * to the data file and the injection could not fire. Errors are
         * ignored: the victim may die during the following LCPs.
         */
        {
          HugoTransactions hugoTrans(*ctx->getTab());
          (void)hugoTrans.pkUpdateRecords(GETNDB(step), ctx->getNumRecords());
        }
        lcpsRequired = 6;
        break;
      }
    }
    if (failed) break;

    const bool nonCrashingEI = (scenario == NdbFsErrScanActive ||
                                scenario == NdbFsErrAfterScan);

    g_err << "Triggering LCP..." << endl;
    /* Now trigger LCP, in case the concurrent updates don't. 7099 has
     * effect only on the DIH master and the victim (which may even be
     * the master) can already have died, so sweep all nodes.
     */
    if (triggerLcpAllNodes(restarter) != 0) {
      g_err << "Dump state failed on all nodes." << endl;
      failed = true;
      break;
    }

    g_err << "Waiting to hear of LCP completion..." << endl;
    Uint32 completedLcps = 0;
    Uint32 stopForcedError = 0;
    Uint64 maxWaitSeconds = nonCrashingEI ? 300 : (120 * lcpsRequired);
    Uint64 endTime = NdbTick_CurrentMillisecond() + (maxWaitSeconds * 1000);
    struct ndb_logevent event;

    /* Single poll loop with a finite timeout: a 0 timeout makes
     * ndb_logevent_get_next() wait indefinitely, which would defeat
     * both endTime and the early exit on an observed crash.
     */
    while (NdbTick_CurrentMillisecond() < endTime) {
      int r = ndb_logevent_get_next(handle, &event, 500);
      if (r < 0) break;
      if (r > 0) {
        if (event.type == NDB_LE_NDBStopForced &&
            event.source_nodeid == victim && stopForcedError == 0) {
          stopForcedError = event.NDBStopForced.error;
        }
        if (event.type == NDB_LE_LocalCheckpointCompleted) {
          completedLcps++;
          g_err << "LCP " << completedLcps << " completed." << endl;
          if (completedLcps < lcpsRequired) {
            /* Request another... */
            if (triggerLcpAllNodes(restarter) != 0) {
              g_err << "Dump state failed on all nodes." << endl;
              failed = true;
              break;
            }
          }
        }
      }
      if (nonCrashingEI && stopForcedError != 0) {
        g_err << "Victim crash observed, stopping LCP wait." << endl;
        break;
      }
      if (completedLcps >= lcpsRequired) break;
    }
    if (failed) break;

    if (nonCrashingEI) {
      if (stopForcedError == 0) {
        g_err << "ERROR: injection did not fire (no victim crash observed"
              << " after " << completedLcps << " LCPs)" << endl;
        failed = true;
        break;
      }
    } else if (completedLcps != lcpsRequired) {
      g_err << "Some problem while waiting for LCP completion" << endl;
      failed = true;
      break;
    }

    /* Drain pending events (the victim's shutdown report may not have
     * been consumed by the LCP waits yet). */
    {
      Uint32 count = 0;
      g_err << "Consuming intervening mgmapi events..." << endl;
      while (ndb_logevent_get_next(handle, &event, 100) > 0) {
        if (event.type == NDB_LE_NDBStopForced &&
            event.source_nodeid == victim && stopForcedError == 0)
          stopForcedError = event.NDBStopForced.error;
        count++;
      }
      g_err << count << " events consumed." << endl;
    }

    if (nonCrashingEI) {
      /* Verdict before recovery: the victim dies with a REAL error (not
       * an error-insert exit), so with StopOnError=1 it stays down and
       * recovery must not gate the verdict.
       * Expected: 2812 = NDBD_EXIT_AFS_INVALID_PARAM (the injected code)
       * surfacing via DBLQH "Unable to store fragment during LCP".
       * 2341 (or a signal-escalated 0) means the disk error was masked
       * as an internal program error.
       */
      g_err << "Victim shutdown reported error " << stopForcedError << endl;
      if (stopForcedError != 2812) {
        g_err << "ERROR: expected error 2812 (NDBD_EXIT_AFS_INVALID_PARAM)"
              << ", got " << stopForcedError
              << (stopForcedError == 2341 ? " (disk error masked as internal"
                                            " program error)"
                                          : "")
              << endl;
        failed = true;
      }
      /* Recovery: via NoStart (RestartOnErrorInsert-style holds) or the
       * angel's auto-restart (StopOnError=0) the victim comes back and
       * failures to do so fail the test; with StopOnError=1 the process
       * is gone and only a NOTE is possible.
       */
      if (restarter.waitNodesNoStart((const int *)&victim, 1, 30) == 0) {
        if (restarter.startNodes((const int *)&victim, 1) != 0 ||
            restarter.waitNodesStarted((const int *)&victim, 1, 180) != 0) {
          g_err << "ERROR: failed to restart victim after verdict" << endl;
          failed = true;
        }
      } else if (restarter.waitNodesStarted((const int *)&victim, 1, 60) ==
                 0) {
        g_err << "Victim auto-restarted." << endl;
      } else {
        g_err << "NOTE: victim not restartable from here (StopOnError=1?), "
              << "manual restart may be required." << endl;
      }
      restarter.insertErrorInAllNodes(0);
      if (failed) break;
    } else {
      /* Now wait for the node to recover */
      g_err << "Waiting for all nodes to be started..." << endl;
      if (restarter.waitNodesStarted((const int *)&victim, 1, 120) != 0) {
        g_err << "Failed waiting for node " << victim << "to start" << endl;
        failed = true;
        break;
      }
      restarter.insertErrorInAllNodes(0);
    }
  } while (!failed && ++scenario <= lastScenario);

  /* Unconditional best-effort cleanup: the failure exits above skip the
   * in-loop insertErrorInAllNodes(0), and an error insert left armed on
   * a surviving node fires on the next LCP of a LATER run — observed as
   * both nodes dying 2812 simultaneously when a stale 10065 from an
   * aborted run met the next run's freshly armed victim.
   */
  (void)restarter.insertErrorInAllNodes(0);

  ctx->stopTest();

  if (failed)
    return NDBT_FAILED;
  else
    return NDBT_OK;
}

int runDelayedNodeFail(NDBT_Context *ctx, NDBT_Step *step) {
  NdbRestarter restarter;
  int i = 0;
  int victim = restarter.getNode(NdbRestarter::NS_RANDOM);
  while (i < 2 && !ctx->isTestStopped()) {
    /* Wait a moment or two */
    ndbout_c("Waiting 20 seconds...");
    NdbSleep_SecSleep(20);
    ndbout_c("Restart node: %d", victim);
    if (restarter.insertErrorInNode(victim, 7008) != 0) {
      g_err << "Error insert 7008 failed." << endl;
      ctx->stopTest();
      return NDBT_FAILED;
    }
    g_err << "Waiting for node " << victim << " to die" << endl;
    restarter.waitNodesNoStart(&victim, 1);
    ndbout_c("  start node");
    if (restarter.startNodes(&victim, 1) != 0) {
      g_err << "startNodes failed" << endl;
      ctx->stopTest();
      return NDBT_FAILED;
    }
    ndbout_c("Wait for cluster to start up again");
    if (restarter.waitClusterStarted() != 0) {
      g_err << "waitClusterStarted failed" << endl;
      ctx->stopTest();
      return NDBT_FAILED;
    }
    ndbout_c("Cluster up again");
    i++;
  }
  ndbout_c("Stop test");
  ctx->stopTest();
  return NDBT_OK;
}

int runNodeFailGCPOpen(NDBT_Context *ctx, NDBT_Step *step) {
  /* Use an error insert to cause node failures,
   * then bring the cluster back up
   */
  NdbRestarter restarter;
  int numDbNodes = restarter.getNumDbNodes();
  getNodeGroups(restarter);
  int num_replicas = (numDbNodes - numNoNodeGroups) / numNodeGroups;
  if (num_replicas != 2) {
    g_err << "[SKIPPED] Test skipped. Requires 2 replicas" << endl;
    ctx->stopTest();
    return NDBT_SKIPPED;
  }

  int i = 0;
  while (i < 10 && !ctx->isTestStopped()) {
    /* Wait a moment or two */
    ndbout_c("Waiting...");
    NdbSleep_SecSleep(10);
    /* Insert error in all nodes */
    ndbout_c("Inserting error...");
    restarter.insertErrorInAllNodes(8098);

    /* Wait for failure... */
    ndbout_c("Waiting to hear of node failure %u...", i);
    int timeout = 120;
    while ((restarter.waitClusterStarted(1) == 0) && timeout--)
      ;

    if (timeout == 0) {
      g_err << "Timed out waiting for node failure" << endl;
    }

    ndbout_c("Clearing error...");
    restarter.insertErrorInAllNodes(0);

    ndbout_c("Waiting for node recovery...");
    timeout = 120;
    while ((restarter.waitClusterStarted(1) != 0) &&
           (restarter.startAll() == 0) && timeout--)
      ;

    ndbout_c("Done.");

    if (timeout == 0) {
      g_err << "Timed out waiting for recovery" << endl;
      return NDBT_FAILED;
    }

    if (restarter.waitClusterStarted(1) != 0) {
      g_err << "Failed waiting for cluster to start." << endl;
      return NDBT_FAILED;
    }
    i++;
  }

  ctx->stopTest();

  return NDBT_OK;
}

static void callback(int retCode, NdbTransaction *trans, void *ptr) {}

int runBug16944817(NDBT_Context *ctx, NDBT_Step *step) {
  NdbRestarter restarter;

  if (restarter.getNumDbNodes() < 2) {
    g_err << "[SKIPPED] Insufficient nodes for test." << endl;
    ctx->stopTest();
    return NDBT_SKIPPED;
  }

#ifndef NDEBUG
  /**
   * This program doesn't work with debug compiled due
   * due various asserts...which are correct...
   */
  {
    ctx->stopTest();
    return NDBT_OK;
  }
#endif

  const int loops = ctx->getNumLoops();
  for (int i = 0; i < loops; i++) {
    ndbout_c("loop %u/%u", (i + 1), loops);
    Ndb *pNdb = new Ndb(&ctx->m_cluster_connection, "TEST_DB");
    if (pNdb->init() != 0 || pNdb->waitUntilReady(30)) {
      delete pNdb;
      return NDBT_FAILED;
    }

    ndbout_c("  start trans");
    HugoOperations hugoOps(*ctx->getTab());
    if (hugoOps.startTransaction(pNdb) != 0) return NDBT_FAILED;

    if (hugoOps.pkInsertRecord(pNdb, i, 1, rand()) != 0) return NDBT_FAILED;

    if (hugoOps.execute_NoCommit(pNdb) != 0) return NDBT_FAILED;

    NdbTransaction *pTrans = hugoOps.getTransaction();
    hugoOps.setTransaction(0, true);

    ndbout_c("  executeAsynchPrepare");
    pTrans->executeAsynchPrepare(Commit, callback, 0, AbortOnError);

    int nodeId = pTrans->getConnectedNodeId();
    ndbout_c("  insert error 8054 into %d", nodeId);
    restarter.insertErrorInNode(nodeId, 8054);
    int val2[] = {DumpStateOrd::CmvmiSetRestartOnErrorInsert, 1};
    if (restarter.dumpStateOneNode(nodeId, val2, 2)) return NDBT_FAILED;

    ndbout_c("  sendPreparedTransactions");
    const int forceSend = 1;
    pNdb->sendPreparedTransactions(forceSend);

    /**
     * Now delete ndb-object with having heard reply from commit
     */
    ndbout_c("  delete pNdb");
    delete pNdb;

    /**
     * nodeId will die due to errorInsert 8054 above
     */
    ndbout_c("  wait nodes no start");
    restarter.waitNodesNoStart(&nodeId, 1);
    ndbout_c("  start nodes");
    restarter.startNodes(&nodeId, 1);
    ndbout_c("  wait nodes started");
    restarter.waitNodesStarted(&nodeId, 1);

    /**
     * restart it again...will cause duplicate marker (before bug fix)
     */
    ndbout_c("  restart (again)");
    restarter.restartNodes(
        &nodeId, 1, NdbRestarter::NRRF_NOSTART | NdbRestarter::NRRF_ABORT);
    ndbout_c("  wait nodes no start");
    restarter.waitNodesNoStart(&nodeId, 1);
    ndbout_c("  start nodes");
    restarter.startNodes(&nodeId, 1);
    ndbout_c("  wait nodes started");
    restarter.waitClusterStarted();
  }

  bool checkMarkers = true;

  if (checkMarkers) {
    ndbout_c("and finally...check markers");
    int check = 2552;  // check that no markers are leaked
    restarter.dumpStateAllNodes(&check, 1);
  }

  return NDBT_OK;
}

#define CHK2(b, e)                                                        \
  if (!(b)) {                                                             \
    g_err << "ERR: " << #b << " failed at line " << __LINE__ << ": " << e \
          << endl;                                                        \
    result = NDBT_FAILED;                                                 \
    break;                                                                \
  }

int runBug16766493(NDBT_Context *ctx, NDBT_Step *step) {
  Ndb *pNdb = GETNDB(step);
  NdbDictionary::Dictionary *pDic = pNdb->getDictionary();
  const int loops = ctx->getNumLoops();
  const int records = ctx->getNumRecords();
  char *tabname = strdup(ctx->getTab()->getName());
  int result = NDBT_OK;
  ndb_srand(NdbHost_GetProcessId());
  NdbRestarter restarter;
  (void)pDic->dropTable(tabname);  // replace table

  do {
    NdbDictionary::Table tab;
    tab.setName(tabname);
    tab.setTablespaceName("DEFAULT-TS");
    {
      NdbDictionary::Column c;
      c.setName("A");
      c.setType(NdbDictionary::Column::Unsigned);
      c.setPrimaryKey(true);
      tab.addColumn(c);
    }
    /*
     * Want big DD column which does not fit evenly into 32k UNDO
     * buffer i.e. produces big NOOP entries.  The bug was reported
     * in 7.2 for longblob where part size is 13948.  This will do.
     */
    {
      NdbDictionary::Column c;
      c.setName("B");
      c.setType(NdbDictionary::Column::Char);
      c.setLength(13948);
      c.setNullable(false);
      c.setStorageType(NdbDictionary::Column::StorageTypeDisk);
      tab.addColumn(c);
    }
    {
      NdbDictionary::Column c;  // for hugo
      c.setName("C");
      c.setType(NdbDictionary::Column::Unsigned);
      c.setNullable(false);
      tab.addColumn(c);
    }

    CHK2(pDic->createTable(tab) == 0, pDic->getNdbError());
    const NdbDictionary::Table *pTab;
    CHK2((pTab = pDic->getTable(tabname)) != 0, pDic->getNdbError());
    HugoTransactions trans(*pTab);

    if (loops <= 1)
      g_err << "note: test is not useful for loops=" << loops << endl;
    for (int loop = 0; loop < loops; loop++) {
      g_info << "loop: " << loop << endl;
      CHK2(trans.loadTable(pNdb, records) == 0, trans.getNdbError());
      if (loop + 1 == loops) break;  // leave rows for verify
      while (1) {
        g_info << "clear table" << endl;
#if 0
        if (trans.clearTable(pNdb, records) == 0)
          break;
#else  // nicer for debugging
        if (trans.pkDelRecords(pNdb, records, records) == 0) break;
#endif
        const NdbError &err = trans.getNdbError();
        // hugo does not return error code on max tries
        CHK2(err.code == 0, err);
#if 0  // can cause ndbrequire in exec_lcp_frag_ord
        int lcp = 7099;
        CHK2(restarter.dumpStateAllNodes(&lcp, 1) == 0, "-");
#endif
        const int timeout = 5;
        CHK2(restarter.waitClusterStarted(timeout) == 0, "-");
        CHK_NDB_READY(pNdb);
        g_info << "assume UNDO overloaded..." << endl;
        NdbSleep_MilliSleep(1000);
      }
      CHK2(result == NDBT_OK, "-");
    }
    CHK2(result == NDBT_OK, "-");

    g_info << "verify records" << endl;
    CHK2(trans.scanReadRecords(pNdb, records) == 0, trans.getNdbError());

    // test that restart works
    g_info << "restart" << endl;
    const bool initial = false;
    const bool nostart = true;
    CHK2(restarter.restartAll(initial, nostart) == 0, "-");
    CHK2(restarter.waitClusterNoStart() == 0, "-");
    g_info << "nostart done" << endl;
    CHK2(restarter.startAll() == 0, "-");
    CHK2(restarter.waitClusterStarted() == 0, "-");
    CHK_NDB_READY(pNdb);
    g_info << "restart done" << endl;

    g_info << "verify records" << endl;
    CHK2(trans.scanReadRecords(pNdb, records) == 0, trans.getNdbError());
  } while (0);

  if (result != NDBT_OK) abort();
  free(tabname);
  return result;
}

/* Bug16895311 */

struct Bug16895311 {
  struct Row {
    int bytelen;
    int chrlen;
    uchar *data;
    bool exist;
    Row() {
      bytelen = -1;
      chrlen = -1;
      data = 0;
      exist = false;
    }
  };
  const char *tabname;
  int maxbytelen;
  CHARSET_INFO *cs;
  const NdbDictionary::Table *pTab;
  int records;
  Row *rows;
  Bug16895311() {
    tabname = "tBug16895311";
    maxbytelen = 0;
    cs = 0;
    pTab = 0;
    records = 0;
    rows = 0;
  }
};

static Bug16895311 bug16895311;

int runBug16895311_create(NDBT_Context *ctx, NDBT_Step *step) {
  Bug16895311 &bug = bug16895311;
  Ndb *pNdb = GETNDB(step);
  NdbDictionary::Dictionary *pDic = pNdb->getDictionary();
  int result = 0;
  ndb_srand(NdbHost_GetProcessId());
  do {
    (void)pDic->dropTable(bug.tabname);
    NdbDictionary::Table tab;
    tab.setName(bug.tabname);
    const char *csname = "utf8mb3_unicode_ci";
    bug.cs = get_charset_by_name(csname, MYF(0));
    require(bug.cs != 0);
    // can hit too small xfrm buffer in 2 ways
    // ndbrequire line numbers are from 7.1 revno: 4997
    if (ndb_rand() % 100 < 50)
      bug.maxbytelen = 255 * 3;  // line 732
    else
      bug.maxbytelen = MAX_KEY_SIZE_IN_WORDS * 4 - 2;  // line 1862
    g_err << "char key: maxbytelen=" << bug.maxbytelen << endl;
    {
      NdbDictionary::Column c;
      c.setName("a");
      c.setType(NdbDictionary::Column::Longvarchar);
      c.setCharset(bug.cs);
      c.setLength(bug.maxbytelen);
      c.setNullable(false);
      c.setPrimaryKey(true);
      tab.addColumn(c);
    }
    CHK2(pDic->createTable(tab) == 0, pDic->getNdbError());
    CHK2((bug.pTab = pDic->getTable(bug.tabname)) != 0, pDic->getNdbError());
    // allocate rows
    bug.records = ctx->getNumRecords();
    bug.rows = new Bug16895311::Row[bug.records];
  } while (0);
  return result;
}

void doBug16895311_data(int i) {
  Bug16895311 &bug = bug16895311;
  require(0 <= i && i < bug.records);
  Bug16895311::Row &row = bug.rows[i];
  const uchar chr[][3] = {
      {0xE2, 0x82, 0xAC},  // U+20AC
      {0xE2, 0x84, 0xB5},  // U+2135
      {0xE2, 0x88, 0xAB}   // U+222B
  };
  const int chrcnt = sizeof(chr) / sizeof(chr[0]);
  while (1) {
    if (row.data != 0) delete[] row.data;
    int len;
    if (ndb_rand() % 100 < 50)
      len = bug.maxbytelen;
    else
      len = ndb_rand() % (bug.maxbytelen + 1);
    row.chrlen = len / 3;
    row.bytelen = row.chrlen * 3;
    row.data = new uchar[2 + row.bytelen];
    row.data[0] = uint(row.bytelen) & 0xFF;
    row.data[1] = uint(row.bytelen) >> 8;
    for (int j = 0; j < row.chrlen; j++) {
      int k = ndb_rand() % chrcnt;
      memcpy(&row.data[2 + j * 3], chr[k], 3);
    }
    int not_used;
    int wflen = (int)(*bug.cs->cset->well_formed_len)(
        bug.cs, (const char *)&row.data[2],
        (const char *)&row.data[2] + row.bytelen, row.chrlen, &not_used);
    require(wflen == row.bytelen);
    bool dups = false;
    for (int i2 = 0; i2 < bug.records; i2++) {
      if (i2 != i) {
        Bug16895311::Row &row2 = bug.rows[i2];
        if (row2.exist && row2.bytelen == row.bytelen &&
            memcmp(row2.data, row.data, 2 + row.bytelen) == 0) {
          dups = true;
          break;
        }
      }
    }
    if (dups) continue;
    break;
  }
  require(row.data != 0);
}

int doBug16895311_op(Ndb *pNdb, const char *op, int i) {
  Bug16895311 &bug = bug16895311;
  int result = NDBT_OK;
  require(strcmp(op, "I") == 0 || strcmp(op, "D") == 0);
  Bug16895311::Row &row = bug.rows[i];
  int tries = 0;
  while (1) {
    tries++;
    Uint32 acol = 0;
    const char *aval = (const char *)row.data;
    require(aval != 0);
    NdbTransaction *pTx = 0;
    CHK2((pTx = pNdb->startTransaction()) != 0, pNdb->getNdbError());
    NdbOperation *pOp = 0;
    CHK2((pOp = pTx->getNdbOperation(bug.pTab)) != 0, pTx->getNdbError());
    if (*op == 'I') {
      CHK2(pOp->insertTuple() == 0, pOp->getNdbError());
    }
    if (*op == 'D') {
      CHK2(pOp->deleteTuple() == 0, pOp->getNdbError());
    }
    CHK2(pOp->equal(acol, aval) == 0, pOp->getNdbError());
    int ret = pTx->execute(NdbTransaction::Commit);
    if (ret != 0) {
      const NdbError &error = pTx->getNdbError();
      g_info << "i=" << i << " op=" << op << ": " << error << endl;
      CHK2(error.status == NdbError::TemporaryError, error);
      CHK2(tries < 100, error << ": tries=" << tries);
      NdbSleep_MilliSleep(100);
      pNdb->closeTransaction(pTx);
      continue;
    }
    pNdb->closeTransaction(pTx);
    if (*op == 'I') {
      require(!row.exist);
      row.exist = true;
    }
    if (*op == 'D') {
      require(row.exist);
      row.exist = false;
    }
    break;
  }
  return result;
}

int runBug16895311_load(NDBT_Context *ctx, NDBT_Step *step) {
  Bug16895311 &bug = bug16895311;
  Ndb *pNdb = GETNDB(step);
  int result = NDBT_OK;
  for (int i = 0; i < bug.records; i++) {
    doBug16895311_data(i);
    CHK2(doBug16895311_op(pNdb, "I", i) == 0, "-");
  }
  return result;
}

int runBug16895311_update(NDBT_Context *ctx, NDBT_Step *step) {
  Bug16895311 &bug = bug16895311;
  Ndb *pNdb = GETNDB(step);
  int result = NDBT_OK;
  int i = 0;
  while (!ctx->isTestStopped()) {
    // the delete/insert can turn into update on recovering node
    // TODO: investigate what goes on
    CHK2(doBug16895311_op(pNdb, "D", i) == 0, "-");
    CHK2(doBug16895311_op(pNdb, "I", i) == 0, "-");
    i++;
    if (i >= bug.records) i = 0;
  }
  return result;
}

int runBug16895311_drop(NDBT_Context *ctx, NDBT_Step *step) {
  Bug16895311 &bug = bug16895311;
  Ndb *pNdb = GETNDB(step);
  NdbDictionary::Dictionary *pDic = pNdb->getDictionary();
  int result = 0;
  do {
    CHK2(pDic->dropTable(bug.tabname) == 0, pDic->getNdbError());
    // free rows
    delete[] bug.rows;
    bug.rows = 0;
  } while (0);
  return result;
}

int runBug18044717(NDBT_Context *ctx, NDBT_Step *step) {
  int result = NDBT_OK;
  NdbRestarter restarter;
  int master = restarter.getMasterNodeId();

  do {
    ndbout_c("slow down LCP so that global c_lcpStatus = LCP_INIT_TABLES");
    ndbout_c("and all tables have tabLcpStatus = TLS_ACTIVE");
    if (restarter.insertErrorInAllNodes(7236)) {
      result = NDBT_FAILED;
      break;
    }

    ndbout_c("start LCP");
    int startLcpDumpCode = 7099;
    if (restarter.dumpStateAllNodes(&startLcpDumpCode, 1)) {
      result = NDBT_FAILED;
      break;
    }

    ndbout_c("restart master node so that NODE_FAILREP changes");
    ndbout_c("c_lcpState from LCP_INIT_TABLES to LCP_STATUS_IDLE");
    if (restarter.restartOneDbNode(master, false, false, true, true) != 0) {
      result = NDBT_FAILED;
      break;
    }
  } while (0);
  ndbout_c("restore original state of cluster and verify that there");
  ndbout_c("is no core due to inconsistent c_lcpStatus/tabLcpStatus");

  if (restarter.waitNodesStarted(&master, 1)) {
    ndbout_c("master node failed to start");
    return NDBT_FAILED;
  }

  if (restarter.insertErrorInAllNodes(0)) {
    result = NDBT_FAILED;
  }
  return result;
}

int runRestartAllNodes(NDBT_Context *ctx, NDBT_Step *step) {
  NdbRestarter restarter;
  CHECK(restarter.restartAll() == 0, "-");
  CHECK(restarter.waitClusterNoStart() == 0, "-");
  CHECK(restarter.startAll() == 0, "-");
  CHECK(restarter.waitClusterStarted() == 0, "-");
  CHK_NDB_READY(GETNDB(step));
  return NDBT_OK;
}

static int createEvent(Ndb *pNdb, const NdbDictionary::Table &tab,
                       bool merge_events, bool report) {
  char eventName[1024];
  sprintf(eventName, "%s_EVENT", tab.getName());

  NdbDictionary::Dictionary *myDict = pNdb->getDictionary();

  if (!myDict) {
    g_err << "Dictionary not found " << pNdb->getNdbError().code << " "
          << pNdb->getNdbError().message << endl;
    return NDBT_FAILED;
  }

  myDict->dropEvent(eventName);

  NdbDictionary::Event myEvent(eventName);
  myEvent.setTable(tab.getName());
  myEvent.addTableEvent(NdbDictionary::Event::TE_ALL);
  for (int a = 0; a < tab.getNoOfColumns(); a++) {
    myEvent.addEventColumn(a);
  }
  myEvent.mergeEvents(merge_events);

  if (report) myEvent.setReport(NdbDictionary::Event::ER_SUBSCRIBE);

  int res = myDict->createEvent(myEvent);  // Add event to database

  if (res == 0)
    myEvent.print();
  else if (myDict->getNdbError().classification ==
           NdbError::SchemaObjectExists) {
    g_info << "Event creation failed event exists\n";
    res = myDict->dropEvent(eventName);
    if (res) {
      g_err << "Failed to drop event: " << myDict->getNdbError().code << " : "
            << myDict->getNdbError().message << endl;
      return NDBT_FAILED;
    }
    // try again
    res = myDict->createEvent(myEvent);  // Add event to database
    if (res) {
      g_err << "Failed to create event (1): " << myDict->getNdbError().code
            << " : " << myDict->getNdbError().message << endl;
      return NDBT_FAILED;
    }
  } else {
    g_err << "Failed to create event (2): " << myDict->getNdbError().code
          << " : " << myDict->getNdbError().message << endl;
    return NDBT_FAILED;
  }

  return NDBT_OK;
}

static int createEvent(Ndb *pNdb, const NdbDictionary::Table &tab,
                       NDBT_Context *ctx) {
  bool merge_events = ctx->getProperty("MergeEvents");
  bool report = ctx->getProperty("ReportSubscribe");

  return createEvent(pNdb, tab, merge_events, report);
}

static int dropEvent(Ndb *pNdb, const NdbDictionary::Table &tab) {
  char eventName[1024];
  sprintf(eventName, "%s_EVENT", tab.getName());
  NdbDictionary::Dictionary *myDict = pNdb->getDictionary();
  if (!myDict) {
    g_err << "Dictionary not found " << pNdb->getNdbError().code << " "
          << pNdb->getNdbError().message << endl;
    return NDBT_FAILED;
  }
  if (myDict->dropEvent(eventName)) {
    g_err << "Failed to drop event: " << myDict->getNdbError().code << " : "
          << myDict->getNdbError().message << endl;
    return NDBT_FAILED;
  }
  return NDBT_OK;
}

static NdbEventOperation *createEventOperation(Ndb *ndb,
                                               const NdbDictionary::Table &tab,
                                               int do_report_error = 1) {
  char buf[1024];
  sprintf(buf, "%s_EVENT", tab.getName());
  NdbEventOperation *pOp = ndb->createEventOperation(buf);
  if (pOp == 0) {
    if (do_report_error)
      g_err << "createEventOperation: " << ndb->getNdbError().code << " "
            << ndb->getNdbError().message << endl;
    return 0;
  }
  int n_columns = tab.getNoOfColumns();
  for (int j = 0; j < n_columns; j++) {
    pOp->getValue(tab.getColumn(j)->getName());
    pOp->getPreValue(tab.getColumn(j)->getName());
  }
  if (pOp->execute()) {
    if (do_report_error)
      g_err << "pOp->execute(): " << pOp->getNdbError().code << " "
            << pOp->getNdbError().message << endl;
    ndb->dropEventOperation(pOp);
    return 0;
  }
  return pOp;
}

static int runCreateEvent(NDBT_Context *ctx, NDBT_Step *step) {
  if (createEvent(GETNDB(step), *ctx->getTab(), ctx) != 0) {
    return NDBT_FAILED;
  }
  return NDBT_OK;
}

int runDropEvent(NDBT_Context *ctx, NDBT_Step *step) {
  return dropEvent(GETNDB(step), *ctx->getTab());
}

struct GcpStopVariant {
  int errorCode;
  const char *description;
  bool masterOnly;
  bool gcpSaveOnly;
};

GcpStopVariant gcpStopVariants[] = {
    {7238, "GCP_PREPARE @ participant", false, false},
    {7239, "GCP_COMMIT @ participant", false, false},
    {7244, "SUB_GCP_COMPLETE_REP @ participant", false, false},
    {7237, "GCP_SAVEREQ @ participant", false, true},
    {7241, "COPY_GCIREQ @ participant", false, true},
    {7242, "GCP COMMIT IDLE @ master", true, false},
    {7243, "GCP SAVE IDLE @ master", true, true},
    {0, "", false, false}};

int setupTestVariant(NdbRestarter &res, const GcpStopVariant &variant,
                     Uint32 victimNode, bool requireIsolation) {
  /**
   * First use dump code to lower thresholds to something
   * reasonable
   * This is run on all nodes to include the master.
   */
  {
    /* GCP Commit watchdog threshold */
    int dumpCommand[3] = {DumpStateOrd::DihSetGcpStopVals, 0, 10000};
    if (res.dumpStateAllNodes(&dumpCommand[0], 3) != 0) {
      g_err << "Error setting dump state 'GcpStopVals'" << endl;
      return NDBT_FAILED;
    }
  }
  {
    /* GCP Save watchdog threshold */
    int dumpCommand[3] = {DumpStateOrd::DihSetGcpStopVals, 1, 15000};
    if (res.dumpStateAllNodes(&dumpCommand[0], 3) != 0) {
      g_err << "Error setting dump state 'GcpStopVals'" << endl;
      return NDBT_FAILED;
    }
  }

  // Setting 'RestartOnErrorInsert = 2' will auto restart 'victim'
  int val2[] = {DumpStateOrd::CmvmiSetRestartOnErrorInsert, 2};
  if (res.dumpStateAllNodes(val2, 2)) {
    g_err << "Error setting dump state 'RestartOnErrorInsert'" << endl;
    return NDBT_FAILED;
  }

  if (res.insertErrorInAllNodes(0) != 0) {
    g_err << "Failed clearing errors" << endl;
    return NDBT_FAILED;
  }

  /**
   * Cause GCP to stall in some way
   */
  if (requireIsolation) {
    /* Error insert flagging that we are testing the
     * 'isolation required' scenario
     */
    g_err << "Causing GCP stall using error code " << variant.errorCode << " 1"
          << endl;
    if (res.insertError2InNode(victimNode, variant.errorCode, 1) != 0) {
      g_err << "Error inserting error" << endl;
      return NDBT_FAILED;
    }
  } else {
    g_err << "Causing GCP stall using error code " << variant.errorCode << endl;
    if (res.insertErrorInNode(victimNode, variant.errorCode) != 0) {
      g_err << "Error inserting error" << endl;
      return NDBT_FAILED;
    }
  }

  if (requireIsolation) {
    /**
     * Now error inserts to stop the normal GCP stop
     * mechanisms working so that we rely on
     * isolation
     */
    g_err << "Causing GCP self-stop to fail on node " << victimNode << endl;
    /* NDBCNTR : Ignore GCP Stop in SYSTEM_ERROR */
    if (res.insertErrorInNode(victimNode, 1004) != 0) {
      g_err << "Error inserting error" << endl;
      return NDBT_FAILED;
    }

    /* LQH : Ignore GCP Stop Kill in DUMP */
    if (res.insertErrorInNode(victimNode, 5085) != 0) {
      g_err << "Error inserting error" << endl;
      return NDBT_FAILED;
    }

    /**
     * QMGR : Node will not disconnect itself,
     * due to ISOLATE_REQ, others must do it.
     * BUT DISCONNECT_REP is an ok way to die.
     */
    if (res.insertErrorInNode(victimNode, 942) != 0) {
      g_err << "Error inserting error" << endl;
      return NDBT_FAILED;
    }
  } else {
    /* Testing normal GCP stop kill method */

    /* LQH : GCP Stop Kill is ok way to die */
    if (res.insertErrorInNode(victimNode, 5087) != 0) {
      g_err << "Error inserting error" << endl;
      return NDBT_FAILED;
    }

    /**
     * NDBCNTR 'Normal' GCP stop kill in SYSTEM_ERROR
     * is ok way to die
     */
    if (res.insertErrorInNode(victimNode, 1005) != 0) {
      g_err << "Error inserting error" << endl;
      return NDBT_FAILED;
    }
  }

  return NDBT_OK;
}

int runGcpStop(NDBT_Context *ctx, NDBT_Step *step) {
  /* Intention here is to :
   *   a) Use DUMP code to lower GCP stop detection threshold
   *   b) Use ERROR INSERT to trigger GCP stop
   *   c) (Optional : Use ERROR INSERT to cause 'kill-self'
   *       handling of GCP Stop to fail, so that isolation
   *       is required)
   *   d) Check that GCP is resumed
   */
  /* TODO : Survivable multiple participant failure */
  int loops = ctx->getNumLoops();
  NdbRestarter res;

  Ndb *pNdb = GETNDB(step);

  /**
   * We use an event here just so that we get live 'cluster epoch'
   * info in the API.
   * There's no actual row events used or read.
   */
  NdbEventOperation *myEvent = createEventOperation(pNdb, *ctx->getTab());

  if (myEvent == NULL) {
    g_err << "Failed to create Event operation" << endl;
    return NDBT_FAILED;
  }

  /**
   * requireIsolation == the normal GCP stop 'kill self'
   * mechanism is disabled via ERROR_INSERT, so that
   * isolation of the node by other nodes is required
   * to get it 'cut off' from the cluster
   */
  bool requireIsolation =
      (ctx->getProperty("GcpStopIsolation", Uint32(0)) != 0);

  int result = NDBT_FAILED;
  while (loops--) {
    int variantIndex = 0;
    bool done = false;
    do {
      GcpStopVariant &variant = gcpStopVariants[variantIndex++];
      g_err << "Testcase " << variant.description << "  Save only? "
            << variant.gcpSaveOnly << "  Isolation : " << requireIsolation
            << endl;

      int victimNode = res.getNode(NdbRestarter::NS_RANDOM);

      if (variant.masterOnly) {
        victimNode = res.getNode(NdbRestarter::NS_MASTER);
      }

      bool isMaster = (victimNode == res.getNode(NdbRestarter::NS_MASTER));

      g_err << "Victim will be " << victimNode << " " << (isMaster ? "*" : "")
            << endl;

      if (setupTestVariant(res, variant, victimNode, requireIsolation) !=
          NDBT_OK) {
        break;
      }

      /**
       * Epoch / GCP should not be stopped
       * Let's wait for it to start again
       */

      /* GCP Commit stall visible within 2 s
       * GCP Save stall requires longer
       */
      Uint32 minStallSeconds = (variant.gcpSaveOnly ? 10 : 2);

      g_err << "Waiting for " << minStallSeconds << " seconds of epoch stall"
            << endl;

      pNdb->pollEvents(1, 0);
      Uint64 startEpoch = pNdb->getLatestGCI();

      Uint32 stallSeconds = 0;
      do {
        NdbSleep_MilliSleep(1000);
        pNdb->pollEvents(1, 0);

        Uint64 currEpoch = pNdb->getLatestGCI();
        bool same = false;
        if (variant.gcpSaveOnly) {
          same = ((currEpoch >> 32) == (startEpoch >> 32));
        } else {
          same = (currEpoch == startEpoch);
        }

        if (same) {
          g_err << "Epoch stalled @ " << (currEpoch >> 32) << "/"
                << (currEpoch & 0xffffffff) << endl;
          stallSeconds++;
        } else {
          g_err << "Epoch not stalled yet" << endl;
          /* Diff */
          startEpoch = currEpoch;
          stallSeconds = 0;
        }
      } while (stallSeconds < minStallSeconds);

      g_err << "Epoch definitely stalled" << endl;

      /* GCP Commit stall stops any increase
       * GCP Save stall stops only msw increase
       */
      Uint64 minNewEpoch = (variant.gcpSaveOnly ? ((startEpoch >> 32) + 1) << 32
                                                : (startEpoch + 1));

      Uint64 currEpoch = pNdb->getLatestGCI();
      while (currEpoch < minNewEpoch) {
        g_err << "Waiting for epoch to advance from " << (currEpoch >> 32)
              << "/" << (currEpoch & 0xffffffff) << " to at least "
              << (minNewEpoch >> 32) << "/" << (minNewEpoch & 0xffffffff)
              << endl;
        NdbSleep_MilliSleep(1000);
        currEpoch = pNdb->getLatestGCI();
      }

      g_err << "Epoch is now " << (currEpoch >> 32) << "/"
            << (currEpoch & 0xffffffff) << endl;
      g_err << "Cluster recovered from GCP stop" << endl;

      g_err << "Now waiting for victim node to recover" << endl;
      /**
       * Now wait until all nodes are available
       */
      if (res.waitClusterStarted() != 0) {
        g_err << "Timed out waiting for cluster to fully start" << endl;
        break;
      }
      CHK_NDB_READY(pNdb);

      g_err << "Cluster recovered..." << endl;

      done = (gcpStopVariants[variantIndex].errorCode == 0);
    } while (!done);

    if (!done) {
      /* Error exit from inner loop */
      break;
    }

    if (loops == 0) {
      /* All loops done */
      result = NDBT_OK;
    }
  }

  pNdb->dropEventOperation(myEvent);

  return result;
}

int cleanupGcpStopTest(NDBT_Context *ctx, NDBT_Step *step) {
  NdbRestarter restarter;
  restarter.insertErrorInAllNodes(0);

  /* Reset GCP stop timeouts */
  int code = DumpStateOrd::DihSetGcpStopVals;
  restarter.dumpStateAllNodes(&code, 1);

  /* Reset StopOnError behaviour */
  code = DumpStateOrd::CmvmiSetRestartOnErrorInsert;
  restarter.dumpStateAllNodes(&code, 1);

  return NDBT_OK;
}

int CMT_createTableHook(Ndb *ndb, NdbDictionary::Table &table, int when,
                        void *arg) {
  if (when == 0) {
    Uint32 num = ((Uint32 *)arg)[0];

    /* Substitute a unique name */
    char buf[100];
    BaseString::snprintf(buf, sizeof(buf), "%s_%u", table.getName(), num);
    table.setName(buf);

    ndbout << "Creating " << buf << endl;
  }
  return 0;
}

int createManyTables(NDBT_Context *ctx, NDBT_Step *step) {
  Ndb *pNdb = GETNDB(step);
  const Uint32 numTables = ctx->getProperty("NumTables", Uint32(20));

  for (Uint32 tn = 0; tn < numTables; tn++) {
    Uint32 args[1];
    args[0] = tn;

    if (NDBT_Tables::createTable(pNdb, ctx->getTab()->getName(), false, false,
                                 CMT_createTableHook, &args) != 0) {
      return NDBT_FAILED;
    }
  }

  return NDBT_OK;
}

int dropManyTables(NDBT_Context *ctx, NDBT_Step *step) {
  Ndb *pNdb = GETNDB(step);

  char buf[100];

  const Uint32 numTables = ctx->getProperty("NumTables", Uint32(20));

  for (Uint32 tn = 0; tn < numTables; tn++) {
    BaseString::snprintf(buf, sizeof(buf), "%s_%u", ctx->getTab()->getName(),
                         tn);
    ndbout << "Dropping " << buf << endl;
    pNdb->getDictionary()->dropTable(buf);
  }

  return NDBT_OK;
}

int runGetTabInfo(NDBT_Context *ctx, NDBT_Step *step) {
  Ndb *pNdb = GETNDB(step);
  NdbDictionary::Dictionary *dict = pNdb->getDictionary();

  Uint32 stepNum = step->getStepNo();

  char buf[100];
  BaseString::snprintf(buf, sizeof(buf), "%s_%u", ctx->getTab()->getName(),
                       stepNum - 1);

  ndbout << "runGetTabInfo() Step num " << stepNum << " accessing table " << buf
         << endl;

  Uint32 success = 0;
  Uint32 failure = 0;
  NDB_TICKS periodStart = NdbTick_getCurrentTicks();
  Uint32 periodSnap = 0;
  while (!ctx->isTestStopped()) {
    dict->invalidateTable(buf);
    const NdbDictionary::Table *pTab = dict->getTable(buf);

    if (pTab == NULL) {
      ndbout << "Step num " << stepNum << " got error "
             << dict->getNdbError().code << " " << dict->getNdbError().message
             << " when getting table " << buf << endl;
      failure++;
    } else {
      success++;
    }

    Uint64 millisPassed =
        NdbTick_Elapsed(periodStart, NdbTick_getCurrentTicks()).milliSec();

    if (millisPassed > 10000) {
      ndbout << "Step num " << stepNum << " completed "
             << (success - periodSnap) << " lookups "
             << " in " << millisPassed << " millis.  "
             << "Rate is " << (success - periodSnap) * 1000 / millisPassed
             << " lookups/s" << endl;
      periodSnap = success;
      periodStart = NdbTick_getCurrentTicks();
    }
  }

  ndbout << "Step num " << stepNum << " ok : " << success
         << " failed : " << failure << endl;

  return NDBT_OK;
}

int runLCPandRestart(NDBT_Context *ctx, NDBT_Step *step) {
  NdbRestarter restarter;

  NdbSleep_MilliSleep(6000);

  for (int i = 0; i < 4; i++) {
    ndbout << "Triggering LCP..." << endl;
    int lcpDumpCode = 7099;
    restarter.dumpStateAllNodes(&lcpDumpCode, 1);

    /* TODO : Proper 'wait for LCP completion' here */
    NdbSleep_MilliSleep(20000);
  }

  int node = restarter.getNode(NdbRestarter::NS_RANDOM);
  ndbout << "Triggering node restart " << node << endl;
  restarter.restartOneDbNode2(node, 0);

  ndbout << "Wait for node recovery..." << endl;
  if (restarter.waitNodesStarted(&node, 1) != 0) {
    ndbout << "Failed waiting for node to restart" << endl;
    return NDBT_FAILED;
  }

  ndbout << "Done." << endl;

  ctx->stopTest();

  return NDBT_OK;
}

int runLCP(NDBT_Context *ctx, NDBT_Step *step) {
  NdbRestarter restarter;

  NdbSleep_MilliSleep(6000);

  while (ctx->isTestStopped() == false) {
    ndbout << "Triggering LCP..." << endl;
    int lcpDumpCode = 7099;
    restarter.dumpStateAllNodes(&lcpDumpCode, 1);

    /* TODO : Proper 'wait for LCP completion' here */
    NdbSleep_MilliSleep(2000);
  }

  return NDBT_OK;
}

int snapshotLMBUsage(NDBT_Context *ctx, NDBT_Step *step) {
  NdbRestarter restarter;

  int code = DumpStateOrd::CmvmiLongSignalMemorySnapshotStart;
  restarter.dumpStateAllNodes(&code, 1);
  code = DumpStateOrd::CmvmiLongSignalMemorySnapshot;
  restarter.dumpStateAllNodes(&code, 1);

  return NDBT_OK;
}

int waitAndCheckLMBUsage(NDBT_Context *ctx, NDBT_Step *step) {
  ndbout_c("Waiting for some time (and LCPs) to pass...");
  NdbSleep_MilliSleep(120000);

  NdbRestarter restarter;

  ndbout_c("Checking growth not excessive...");
  int code = DumpStateOrd::CmvmiLongSignalMemorySnapshotCheck2;
  restarter.dumpStateAllNodes(&code, 1);
  NdbSleep_MilliSleep(5000);

  ctx->stopTest();
  return NDBT_OK;
}

int runArbitrationWithApiNodeFailure(NDBT_Context *ctx, NDBT_Step *step) {
  /**
   * Check that arbitration do not fail with non arbitrator api node
   * failure.
   */

  NdbRestarter restarter;

  /**
   * Bug#23006431 UNRELATED API FAILURE DURING ARBITRATION CAUSES
   *              ARBITRATION FAILURE
   *
   * If a data node that have won the arbitration get a api failure it
   * could trample the arbitration state and result in arbitration failure
   * before the win was effectuated.
   *
   * 1. connect api node
   * 2. error insert in next master to delay win after api node failure
   * 3. kill master
   * 4. disconnect api node
   * 5. next master should survive
   *
   */

  /**
   * This test case has been designed to work with only 1 nodegroup.
   * With multiple nodegroups, a single node failure is not enough to
   * force arbitration. Since the single node which failed does not
   * form a viable community by itself, arbitration (and thus the error
   * insert) is skipped. Thus, this test case should be skipped for
   * clusters with more than 1 nodegroup.
   */
  if (restarter.getNumDbNodes() != 2) {
    g_err << "[SKIPPED] Test skipped.  Needs 1 nodegroup" << endl;
    return NDBT_SKIPPED;
  }

  /**
   * 1. connect new api node
   */
  Ndb_cluster_connection *cluster_connection = new Ndb_cluster_connection();
  cluster_connection->configure_tls(opt_tls_search_path, opt_mgm_tls);
  if (cluster_connection->connect() != 0) {
    g_err << "ERROR: connect failure." << endl;
    return NDBT_FAILED;
  }
  Ndb *ndb = new Ndb(cluster_connection, "TEST_DB");
  if (ndb->init() != 0 || ndb->waitUntilReady(30) != 0) {
    g_err << "ERROR: Ndb::init failure." << endl;
    return NDBT_FAILED;
  }

  /**
   * 2. error insert in next master to delay arbitration win after api
   *    node failure
   */
  const int master = restarter.getMasterNodeId();
  const int nextMaster = restarter.getNextMasterNodeId(master);
  if (restarter.insertErrorInNode(nextMaster, 945) != 0) {
    g_err << "ERROR: inserting error 945 into next master " << nextMaster
          << endl;
    return NDBT_FAILED;
  }

  /**
   * 3. kill master
   */
  if (restarter.restartOneDbNode2(
          master, NdbRestarter::NRRF_NOSTART | NdbRestarter::NRRF_ABORT) == 0) {
    g_err << "ERROR: Old master " << master << " reached not started state "
          << "before arbitration win" << endl;
    return NDBT_FAILED;
  }

  /**
   * 4. disconnect api node
   */
  delete ndb;
  delete cluster_connection;

  /**
   * 5. next master should survive
   *
   * Verify cluster up with correct master.
   */

  if (restarter.waitNodesNoStart(&master, 1) != 0) {
    g_err << "ERROR: old master " << master << " not stopped" << endl;
    return NDBT_FAILED;
  }

  if (restarter.startNodes(&master, 1) != 0) {
    g_err << "ERROR: restarting old master " << master << " failed" << endl;
    return NDBT_FAILED;
  }

  if (restarter.waitClusterStarted() != 0) {
    g_err << "ERROR: wait cluster start failed" << endl;
    return NDBT_FAILED;
  }

  const int newMaster = restarter.getMasterNodeId();
  if (newMaster != nextMaster) {
    g_err << "ERROR: wrong master, got " << newMaster << " expected "
          << nextMaster << endl;
    return NDBT_FAILED;
  }

  /**
   * Clear error insert in next master.
   */
  restarter.insertErrorInNode(nextMaster, 0);

  return NDBT_OK;
}

int runLCPandRecordId(NDBT_Context *ctx, NDBT_Step *step) {
  /* Bug #23602217:  MISSES TO USE OLDER LCP WHEN LATEST LCP
   * IS NOT RECOVERABLE. This function is called twice so that
   * 2 consecutive LCPs are triggered and the id of the first
   * LCP is recorded in order to compare it to the id of LCP
   * restored in the restart in the next step.
   */
  NdbRestarter restarter;
  struct ndb_logevent event;
  int filter[] = {15, NDB_MGM_EVENT_CATEGORY_CHECKPOINT, 0};
  int arg1[] = {DumpStateOrd::DihMaxTimeBetweenLCP};
  int arg2[] = {DumpStateOrd::DihStartLcpImmediately};
  if (restarter.dumpStateAllNodes(arg1, 1) != 0) {
    g_err << "ERROR: Dump MaxTimeBetweenLCP failed" << endl;
    return NDBT_FAILED;
  }
  NdbLogEventHandle handle =
      ndb_mgm_create_logevent_handle(restarter.handle, filter);
  ndbout << "Triggering LCP..." << endl;
  if (restarter.dumpStateAllNodes(arg2, 1) != 0) {
    g_err << "ERROR: Dump StartLcpImmediately failed" << endl;
    ndb_mgm_destroy_logevent_handle(&handle);
    return NDBT_FAILED;
  }
  while (ndb_logevent_get_next(handle, &event, 0) >= 0 &&
         event.type != NDB_LE_LocalCheckpointCompleted)
    ;
  Uint32 LCPid = event.LocalCheckpointCompleted.lci;
  ndbout << "LCP: " << LCPid << endl;
  if (ctx->getProperty("LCP", (Uint32)0) == 0) {
    ndbout << "Recording id of first LCP" << endl;
    ctx->setProperty("LCP", LCPid);
  }
  ndb_mgm_destroy_logevent_handle(&handle);
  return NDBT_OK;
}

int runRestartandCheckLCPRestored(NDBT_Context *ctx, NDBT_Step *step) {
  /* Bug #23602217:  MISSES TO USE OLDER LCP WHEN LATEST LCP
   * IS NOT RECOVERABLE. The steps followed are as follows:
   * - Restart node in nostart state
   * - Insert error 7248 so first LCP is considered non-restorable
   * - Start node
   * - Wait for LCPRestored log event
   * - Check if restored LCP is same as first LCP id
   *   recorded in INITIALIZER
   */
  NdbRestarter restarter;
  struct ndb_logevent event;
  int filter[] = {15, NDB_MGM_EVENT_CATEGORY_STARTUP, 0};
  int node = restarter.getNode(NdbRestarter::NS_RANDOM);
  ndbout << "Triggering node restart " << node << endl;
  if (restarter.restartOneDbNode(node, false, true, true) != 0) {
    g_err << "ERROR: Restarting node " << node << " failed" << endl;
    return NDBT_FAILED;
  }
  ndbout << "Wait for NoStart state" << endl;
  if (restarter.waitNodesNoStart(&node, 1) != 0) {
    g_err << "ERROR: Node " << node << " stop failed" << endl;
    return NDBT_FAILED;
  }
  NdbLogEventHandle handle =
      ndb_mgm_create_logevent_handle(restarter.handle, filter);
  ndbout << "Insert error 7248 so most recent LCP is non-restorable" << endl;
  if (restarter.insertErrorInNode(node, 7248) != 0) {
    g_err << "ERROR: Error insert 7248 failed" << endl;
    ndb_mgm_destroy_logevent_handle(&handle);
    return NDBT_FAILED;
  }
  ndbout << "Start node" << endl;
  if (restarter.startNodes(&node, 1) != 0) {
    g_err << "ERROR: Node " << node << " start failed" << endl;
    if (restarter.insertErrorInNode(node, 0) != 0) {
      g_err << "ERROR: Error insert clear failed" << endl;
    }
    ndb_mgm_destroy_logevent_handle(&handle);
    return NDBT_FAILED;
  }
  if (restarter.waitNodesStarted(&node, 1) != 0) {
    g_err << "ERROR: Wait node " << node << " start failed" << endl;
    if (restarter.insertErrorInNode(node, 0) != 0) {
      g_err << "ERROR: Error insert clear failed" << endl;
    }
    ndb_mgm_destroy_logevent_handle(&handle);
    return NDBT_FAILED;
  }
  while (ndb_logevent_get_next(handle, &event, 0) >= 0 &&
         event.type != NDB_LE_LCPRestored)
    ;
  Uint32 lcp_restored = event.LCPRestored.restored_lcp_id;
  ndbout << "LCP Restored: " << lcp_restored << endl;
  Uint32 first_lcp = ctx->getProperty("LCP", (Uint32)0);
  if (lcp_restored != first_lcp && lcp_restored != (first_lcp + 1)) {
    g_err << "ERROR: LCP " << lcp_restored << " restored, "
          << "expected restore of LCP " << first_lcp << " or "
          << (first_lcp + 1) << endl;
    if (restarter.insertErrorInNode(node, 0) != 0) {
      g_err << "ERROR: Error insert clear failed" << endl;
    }
    ndb_mgm_destroy_logevent_handle(&handle);
    return NDBT_FAILED;
  }
  if (restarter.insertErrorInNode(node, 0) != 0) {
    g_err << "ERROR: Error insert clear failed" << endl;
    return NDBT_FAILED;
  }
  ndb_mgm_destroy_logevent_handle(&handle);
  return NDBT_OK;
}

int runTestStartNode(NDBT_Context *ctx, NDBT_Step *step) {
  /*
   * Bug #11757421:  SEND START OF NODE START COMMAND IGNORED IN RESTART
   *
   * This test checks the following scenarios:
   * - Restart of a single data node
   *   - When the shutdown process fails to begin
   *   - When the shutdown process fails to complete
   * - Restart of multiple data nodes
   *   - When the shutdown process fails to begin
   *   - When the shutdown process fails to complete
   *
   * The steps in each sub-scenario are as follows:
   * - Insert error code in management node
   * - Trigger restart which should fail to start node(s)
   * - Remove the error insert
   */
  NdbRestarter restarter;
  int cnt = restarter.getNumDbNodes();

  if (restarter.waitClusterStarted() != 0) {
    g_err << "ERROR: Cluster failed to start" << endl;
    return NDBT_FAILED;
  }

  int nodeId = restarter.getDbNodeId(rand() % cnt);
  int mgmdNodeId = ndb_mgm_get_mgmd_nodeid(restarter.handle);

  ndbout << "Case 1: Restart of a single data node where the"
         << " shutdown process fails to begin" << endl;
  ndbout << "Insert error 10006 in mgmd" << endl;
  if (restarter.insertErrorInNode(mgmdNodeId, 10006) != 0) {
    g_err << "ERROR: Error insert in mgmd failed" << endl;
    return NDBT_FAILED;
  }

  ndbout << "Trigger restart of node " << nodeId << " which should fail"
         << endl;
  if (restarter.restartOneDbNode(nodeId, false, true, true, false) == 0) {
    g_err << "ERROR: Restart of node " << nodeId
          << " succeeded instead of failing" << endl;
    return NDBT_FAILED;
  }

  // Check if the restart failed with correct error
  BaseString error_code(ndb_mgm_get_latest_error_desc(restarter.handle), 4);
  if (error_code != "5024") {
    g_err << "ERROR: Restart of node " << nodeId << " failed with "
          << "error " << error_code.c_str() << " instead of error "
          << "5024" << endl;
    return NDBT_FAILED;
  }

  ndbout << "Remove the error code from mgmd" << endl;
  if (restarter.insertErrorInNode(mgmdNodeId, 0) != 0) {
    g_err << "ERROR: Error insert clear failed" << endl;
    return NDBT_FAILED;
  }

  ndbout << "Case 2: Restart of a single data node where the"
         << " shutdown process fails to complete" << endl;
  ndbout << "Insert error 10007 in mgmd" << endl;
  if (restarter.insertErrorInNode(mgmdNodeId, 10007) != 0) {
    g_err << "ERROR: Error insert in mgmd failed" << endl;
    return NDBT_FAILED;
  }
  ndbout << "Trigger restart of node " << nodeId << " which should fail"
         << endl;
  if (restarter.restartOneDbNode(nodeId, false, true, true, false) == 0) {
    g_err << "ERROR: Restart of node " << nodeId
          << " succeeded instead of failing" << endl;
    return NDBT_FAILED;
  }

  // Check if the restart failed with correct error
  error_code.assign(ndb_mgm_get_latest_error_desc(restarter.handle), 4);
  if (error_code != "5025") {
    g_err << "ERROR: Restart of node " << nodeId << " failed with "
          << "error " << error_code.c_str() << " instead of error "
          << "5025" << endl;
    return NDBT_FAILED;
  }
  ndbout << "Remove the error code from mgmd" << endl;
  if (restarter.insertErrorInNode(mgmdNodeId, 0) != 0) {
    g_err << "ERROR: Error insert clear failed" << endl;
    return NDBT_FAILED;
  }

  ndbout << "Case 3: Restart of all data nodes where the"
         << " shutdown process fails to begin" << endl;
  ndbout << "Insert error 10006 in mgmd" << endl;
  if (restarter.insertErrorInNode(mgmdNodeId, 10006) != 0) {
    g_err << "ERROR: Error insert in mgmd failed" << endl;
    return NDBT_FAILED;
  }
  ndbout << "Trigger restart of all nodes which should fail" << endl;
  if (restarter.restartAll3(false, true, true, false) == 0) {
    g_err << "ERROR: Restart of nodes succeeded "
          << "instead of failing" << endl;
    return NDBT_FAILED;
  }

  // Check if the restart failed with correct error
  error_code.assign(ndb_mgm_get_latest_error_desc(restarter.handle), 4);
  if (error_code != "5024") {
    g_err << "ERROR: Restart of nodes failed with error " << error_code.c_str()
          << " instead of error "
          << "5024" << endl;
    return NDBT_FAILED;
  }
  ndbout << "Remove the error code from mgmd" << endl;
  if (restarter.insertErrorInNode(mgmdNodeId, 0) != 0) {
    g_err << "ERROR: Error insert clear failed" << endl;
    return NDBT_FAILED;
  }

  ndbout << "Case 4: Restart of all data nodes where the"
         << " shutdown process fails to complete" << endl;
  ndbout << "Insert error 10007 in mgmd" << endl;
  if (restarter.insertErrorInNode(mgmdNodeId, 10007) != 0) {
    g_err << "ERROR: Error insert in mgmd failed" << endl;
    return NDBT_FAILED;
  }
  ndbout << "Trigger restart of all nodes which should fail" << endl;
  if (restarter.restartAll3(false, true, true, false) == 0) {
    g_err << "ERROR: Restart of nodes succeeded instead of failing" << endl;
    return NDBT_FAILED;
  }

  // Check if the restart failed with correct error
  error_code.assign(ndb_mgm_get_latest_error_desc(restarter.handle), 4);
  if (error_code != "5025") {
    g_err << "ERROR: Restart of nodes failed with error " << error_code.c_str()
          << " instead of error "
          << "5025" << endl;
    return NDBT_FAILED;
  }
  ndbout << "Remove the error code from mgmd" << endl;
  if (restarter.insertErrorInNode(mgmdNodeId, 0) != 0) {
    g_err << "ERROR: Error insert clear failed" << endl;
    return NDBT_FAILED;
  }

  return NDBT_OK;
}

/**
 * In Partial LCP we need many LCPs to restore a checkpoint. The
 * maximum number of LCPs we need in order to restore a checkpoint
 * is 2048. This test uses error insert 10048 to ensure that each
 * LCP only stores 1 part completely. This means that this test
 * can generate checkpoints that have to write LCP control files
 * consisting of close to 2048 parts and similarly to restore those.
 *
 * The test loops for more than 2048 times to ensure that we come
 * to a situation with a large number of parts in each LCP and in
 * particular for the last one that we are to restore. The number
 * 2058 is somewhat arbitrarily chosen to ensure this.
 *
 * Between each LCP we perform a random amount of updates to ensure
 * that each part of this table will create a non-empty LCP. We
 * insert a number of random LCPs that are empty as well to ensure
 * that we generate empty LCPs correctly as well even if there are
 * many parts in the LCP.
 */
int run_PLCP_many_parts(NDBT_Context *ctx, NDBT_Step *step) {
  NdbRestarter restarter;
  Config conf;
  NdbMgmd mgmd;

  int node_1 = restarter.getDbNodeId(0);
  int node_2 = restarter.getDbNodeId(1);
  if (node_1 == -1 || node_2 == -1) {
    g_err << "Failed to find node ids of data nodes" << endl;
    return NDBT_FAILED;
  }

  mgmd.use_tls(opt_tls_search_path, opt_mgm_tls);
  if (!mgmd.connect()) {
    g_err << "Failed to connect to ndb_mgmd." << endl;
    return NDBT_FAILED;
  }
  if (!mgmd.get_config(conf)) {
    g_err << "Failed to get config from ndb_mgmd." << endl;
    return NDBT_FAILED;
  }
  ConfigValues::Iterator iter(conf.m_configuration->m_config_values);
  Uint32 enabledPartialLCP = 1;
  for (int idx = 0; iter.openSection(CFG_SECTION_NODE, idx); idx++) {
    Uint32 nodeId = 0;
    if (iter.get(CFG_NODE_ID, &nodeId)) {
      if (nodeId == (Uint32)node_1) {
        iter.get(CFG_DB_ENABLE_PARTIAL_LCP, &enabledPartialLCP);
        iter.closeSection();
        break;
      }
    }
    iter.closeSection();
  }

  if (enabledPartialLCP == 0) {
    g_err << "[SKIPPED] Test skipped. Needs EnablePartialLcp=1" << endl;
    iter.closeSection();
    return NDBT_SKIPPED;
  }

  Ndb *pNdb = GETNDB(step);
  int loops = 2200;
  int records = ctx->getNumRecords();
  bool drop_table = (bool)ctx->getProperty("DropTable", 1);
  HugoTransactions hugoTrans(*ctx->getTab());
  const Uint32 nodeCount = restarter.getNumDbNodes();
  NdbDictionary::Dictionary *pDict = GETNDB(step)->getDictionary();
  NdbDictionary::Table tab = *ctx->getTab();
  HugoOperations hugoOps(tab);
  if (nodeCount != 2) {
    g_err << "[SKIPPED] Test skipped.  Needs 2 nodes" << endl;
    return NDBT_SKIPPED; /* Requires exact 2 nodes to run */
  }

  Uint32 gcp_interval = 200;
  Uint32 key = CFG_DB_GCP_INTERVAL;
  if (setConfigValueAndRestartNode(&mgmd, &key, &gcp_interval, 1, node_1, true,
                                   &restarter, false) == NDBT_FAILED) {
    g_err << "Failed to set TimeBetweenGlobalCheckpoints to 200" << endl;
    return NDBT_FAILED;
  }
  g_err << "Restarting node " << node_2 << " to apply config change.." << endl;
  if (restarter.restartOneDbNode(node_2, false, false, true)) {
    g_err << "Failed to restart node." << endl;
    return NDBT_FAILED;
  }
  if (restarter.waitNodesStarted(&node_2, 1) != 0) {
    g_err << "Failed waiting for node started." << endl;
    return NDBT_FAILED;
  }
  if (hugoTrans.loadTable(pNdb, records) != NDBT_OK) {
    g_err << "Failed to load table" << endl;
    return NDBT_FAILED;
  }

  g_err << "Executing " << loops << " loops" << endl;
  if (restarter.insertErrorInNode(node_1, 10048) != 0) {
    g_err << "ERROR: Error insert 10048 failed" << endl;
    return NDBT_FAILED;
  }
  int i = 0;
  int result = NDBT_OK;
  while (++i <= loops && result != NDBT_FAILED) {
    g_err << "Start loop " << i << endl;
    ndbout << "Start an LCP" << endl;
    {
      int val = DumpStateOrd::DihStartLcpImmediately;
      if (restarter.dumpStateAllNodes(&val, 1) != 0) {
        g_err << "ERR: " << step->getName() << " failed on line " << __LINE__
              << endl;
        return NDBT_FAILED;
      }
    }
    Uint32 batch = 8;
    Uint32 row;
    row = rand() % records;
    if (row + batch > (Uint32)records) row = records - batch;

    if ((hugoOps.startTransaction(pNdb) != 0) ||
        (hugoOps.pkUpdateRecord(pNdb, row, batch, rand()) != 0) ||
        (hugoOps.execute_Commit(pNdb)) || (hugoOps.closeTransaction(pNdb))) {
      g_err << "Update failed" << endl;
      // return NDBT_FAILED;
    }
    NdbSleep_SecSleep(1);
    row = rand() % records;
    if (row + batch > (Uint32)records) row = records - batch;
    if ((hugoOps.startTransaction(pNdb) != 0) ||
        (hugoOps.pkUpdateRecord(pNdb, row, batch, rand()) != 0) ||
        (hugoOps.execute_Commit(pNdb)) || (hugoOps.closeTransaction(pNdb))) {
      g_err << "Update failed" << endl;
      // return NDBT_FAILED;
    }
  }
  if (drop_table) {
    /**
     * In this case we will drop this table, this will verify that
     * BUG#92955 is fixed. After this we create a new table and
     * perform a scan against the new table.
     * This will cause a crash if the bug isn't fixed.
     */
    pDict->dropTable(tab.getName());
    int res = pDict->createTable(tab);
    if (res) {
      ndbout_c("Failed to create table again");
      return NDBT_FAILED;
    }
    HugoTransactions trans(*pDict->getTable(tab.getName()));
    trans.loadTable(pNdb, ctx->getNumRecords());
    trans.scanUpdateRecords(pNdb, ctx->getNumRecords());
    CHECK(restarter.insertErrorInNode(node_1, 0) == 0,
          "Failed to clear insertError");
    return NDBT_OK;
  }
  /**
   * Finally after creating a complex restore situation we test this
   * by restarting node 2 to ensure that we can also recover the
   * complex LCP setup.
   */
  ndbout << "Restart node_1" << endl;
  if (restarter.restartOneDbNode(node_1, false, /* initial */
                                 true,          /* nostart  */
                                 false,         /* abort */
                                 false /* force */) != 0) {
    g_err << "Restart failed" << endl;
    return NDBT_FAILED;
  }
  ndbout << "Wait for NoStart state" << endl;
  restarter.waitNodesNoStart(&node_1, 1);
  ndbout << "Start node" << endl;
  if (restarter.startNodes(&node_1, 1) != 0) {
    g_err << "Start failed" << endl;
    return NDBT_FAILED;
  }
  ndbout << "Waiting for node to start" << endl;
  if (restarter.waitNodesStarted(&node_1, 1) != 0) {
    g_err << "Wait node start failed" << endl;
    return NDBT_FAILED;
  }
  ndbout << "Reset TimeBetweenGlobalCheckpoints to " << gcp_interval << endl;

  if (setConfigValueAndRestartNode(&mgmd, &key, &gcp_interval, 1, node_1, true,
                                   &restarter, false) == NDBT_FAILED) {
    g_err << "Failed to reset TimeBetweenGlobalCheckpoints" << endl;
    return NDBT_FAILED;
  }
  g_err << "Restarting node " << node_2 << " to apply config change.." << endl;
  if (restarter.restartOneDbNode(node_2, false, false, true)) {
    g_err << "Failed to restart node." << endl;
    return NDBT_FAILED;
  }
  if (restarter.waitNodesStarted(&node_2, 1) != 0) {
    g_err << "Failed waiting for node started." << endl;
    return NDBT_FAILED;
  }
  ndbout << "Test complete" << endl;
  return NDBT_OK;
}

int run_PLCP_I1(NDBT_Context *ctx, NDBT_Step *step) {
  Ndb *pNdb = GETNDB(step);
  int i = 0;
  int result = NDBT_OK;
  int loops = ctx->getNumLoops();
  int records = ctx->getNumRecords();
  bool initial = (bool)ctx->getProperty("Initial", 1);
  bool wait_start = (bool)ctx->getProperty("WaitStart", 1);
  NdbRestarter restarter;
  const Uint32 nodeCount = restarter.getNumDbNodes();
  int nodeId = restarter.getRandomNotMasterNodeId(rand());
  HugoTransactions hugoTrans(*ctx->getTab());
  g_err << "Will restart node " << nodeId << endl;

  if (nodeCount < 2) {
    g_err << "[SKIPPED] Test skipped. Requires at least 2 nodes" << endl;
    return NDBT_SKIPPED; /* Requires at least 2 nodes to run */
  }
  g_err << "Executing " << loops << " loops" << endl;
  while (++i <= loops && result != NDBT_FAILED) {
    g_err << "Start loop " << i << endl;
    g_err << "Loading " << records << " records..." << endl;
    if (hugoTrans.loadTable(pNdb, records) != NDBT_OK) {
      g_err << "Failed to load table" << endl;
      return NDBT_FAILED;
    }
    if (restarter.restartOneDbNode(nodeId, initial, /* initial */
                                   true,            /* nostart  */
                                   false,           /* abort */
                                   false /* force */) != 0) {
      g_err << "Restart failed" << endl;
      return NDBT_FAILED;
    }
    ndbout << "Wait for NoStart state" << endl;
    restarter.waitNodesNoStart(&nodeId, 1);
    if (restarter.insertErrorInNode(nodeId, 1011)) {
      g_err << "Failed to insert error 1011" << endl;
      return NDBT_FAILED;
    }
    if (!wait_start) {
      ndbout << "Start node" << endl;
      if (restarter.startNodes(&nodeId, 1) != 0) {
        g_err << "Start failed" << endl;
        return NDBT_FAILED;
      }
    }
    ndbout << "Delete records" << endl;

    Uint32 row_step = 10;
    Uint32 num_deleted_records = records / 10;
    Uint32 batch = 10;

    for (Uint32 start = 0; start < 10; start++) {
      CHECK((hugoTrans.pkDelRecords(pNdb, num_deleted_records, batch, true, 0,
                                    start, row_step) == 0),
            "");
      if (result == NDBT_FAILED) return result;
      NdbSleep_SecSleep(1);
      ndbout << "Completed Delete records (" << (start + 1) << ")" << endl;
    }
    if (wait_start) {
      ndbout << "Start node" << endl;
      if (restarter.startNodes(&nodeId, 1) != 0) {
        g_err << "Start failed" << endl;
        return NDBT_FAILED;
      }
    }
    ndbout << "Delete records" << endl;
    ndbout << "Wait for node restart to complete" << endl;
    if (restarter.waitNodesStarted(&nodeId, 1) != 0) {
      g_err << "Wait node restart failed" << endl;
      return NDBT_FAILED;
    }
  }
  return NDBT_OK;
}

int run_PLCP_I2(NDBT_Context *ctx, NDBT_Step *step) {
  Ndb *pNdb = GETNDB(step);
  int i = 0;
  int result = NDBT_OK;
  int loops = ctx->getNumLoops();
  int records = ctx->getNumRecords();
  NdbRestarter restarter;
  const Uint32 nodeCount = restarter.getNumDbNodes();
  int nodeId = restarter.getRandomNotMasterNodeId(rand());
  HugoTransactions hugoTrans(*ctx->getTab());

  if (nodeCount < 2) {
    g_info << "[SKIPPED] Requires at least 2 nodes" << endl;
    return NDBT_SKIPPED; /* Requires at least 2 nodes to run */
  }
  g_err << "Executing " << loops << " loops" << endl;
  while (++i <= loops && result != NDBT_FAILED) {
    g_err << "Start loop " << i << endl;
    g_err << "Loading " << records << " records..." << endl;
    if (hugoTrans.loadTable(pNdb, records) != NDBT_OK) {
      g_err << "Failed to load table" << endl;
      return NDBT_FAILED;
    }
    if (restarter.restartOneDbNode(nodeId, true, /* initial */
                                   true,         /* nostart  */
                                   false,        /* abort */
                                   false /* force */) != 0) {
      g_err << "Restart failed" << endl;
      return NDBT_FAILED;
    }
    ndbout << "Wait for NoStart state" << endl;
    restarter.waitNodesNoStart(&nodeId, 1);
    ndbout << "Start node" << endl;
    if (restarter.startNodes(&nodeId, 1) != 0) {
      g_err << "Start failed" << endl;
      return NDBT_FAILED;
    }
    ndbout << "Delete 10% of records" << endl;

    Uint32 row_step = 1;
    Uint32 start = 0;
    Uint32 num_deleted_records = records / 10;
    Uint32 batch = 1;

    CHECK((hugoTrans.pkDelRecords(pNdb, num_deleted_records, batch, true, 0,
                                  start, row_step) == 0),
          "");
    if (result == NDBT_FAILED) return result;
    ndbout << "Start an LCP" << endl;
    {
      int val = DumpStateOrd::DihStartLcpImmediately;
      if (restarter.dumpStateAllNodes(&val, 1) != 0) {
        g_err << "ERR: " << step->getName() << " failed on line " << __LINE__
              << endl;
        return NDBT_FAILED;
      }
    }
    ndbout << "Delete 80% of the records" << endl;
    for (Uint32 i = 2; i < 10; i++) {
      start += num_deleted_records;
      CHECK((hugoTrans.pkDelRecords(pNdb, num_deleted_records, batch, true, 0,
                                    start, row_step) == 0),
            "");
      if (result == NDBT_FAILED) return result;
    }
    ndbout << "Wait for initial node restart to complete" << endl;
    if (restarter.waitNodesStarted(&nodeId, 1) != 0) {
      g_err << "Wait node start failed" << endl;
      return NDBT_FAILED;
    }
    ndbout << "Delete remaining records" << endl;
    start += num_deleted_records;
    CHECK((hugoTrans.pkDelRecords(pNdb, num_deleted_records, batch, true, 0,
                                  start, row_step) == 0),
          "");
    if (result == NDBT_FAILED) return result;
  }
  return NDBT_OK;
}

int runNodeFailLcpStall(NDBT_Context *ctx, NDBT_Step *step) {
  NdbRestarter restarter;
  int master = restarter.getMasterNodeId();
  int other = restarter.getRandomNodeSameNodeGroup(master, rand());

  ndbout_c("Master %u  Other %u", master, other);

  ndbout_c("Stalling lcp in node %u", other);
  restarter.insertErrorInNode(other, 5073);

  int dump[] = {7099};
  ndbout_c("Triggering LCP");
  restarter.dumpStateOneNode(master, dump, 1);

  ndbout_c("Giving time for things to stall");
  NdbSleep_MilliSleep(10000);

  ndbout_c("Getting Master to kill other when Master LCP complete %u", master);
  restarter.insertError2InNode(master, 7178, other);

  ndbout_c("Releasing scans in node %u", other);
  restarter.insertErrorInNode(other, 0);

  ndbout_c("Expect other node failure");
  Uint32 retries = 100;
  while (restarter.getNodeStatus(other) == NDB_MGM_NODE_STATUS_STARTED) {
    if ((--retries) == 0) {
      ndbout_c("Timeout waiting for other node to restart");
      return NDBT_FAILED;
    }
    NdbSleep_MilliSleep(500);
  }

  ndbout_c("Other node failed, now wait for it to restart");
  restarter.insertErrorInNode(master, 0);

  if (restarter.waitNodesStarted(&other, 1) != 0) {
    ndbout_c("Timed out waiting for restart");
    return NDBT_FAILED;
  }

  ndbout_c("Restart succeeded");

  return NDBT_OK;
}

/* Check whether the deceased node died within max_timeout_sec*/
int checkOneNodeDead(int deceased, int max_timeout_sec) {
  int timeout = 0;
  NdbRestarter restarter;

  int victim_status = NDB_MGM_NODE_STATUS_UNKNOWN;
  while (timeout++ < max_timeout_sec) {
    victim_status = restarter.getNodeStatus(deceased);
    if (victim_status == NDB_MGM_NODE_STATUS_STARTED) {
      NdbSleep_SecSleep(1);
    } else {
      g_info << "Node " << deceased << " died after " << timeout << "secs, "
             << " node's status " << victim_status << endl;
      return 0;
    }
  }
  g_err << "Node " << deceased << " has not died after " << timeout << "secs, "
        << endl;
  return 1;
}

/**
 * Reads a config variable id and value from the test context
 * change the config and restarts the data nodes.
 */

int runChangeDataNodeConfig(NDBT_Context *ctx, NDBT_Step *step) {
  int num_config_vars = ctx->getProperty("NumConfigVars", Uint32(1));

  ctx->setProperty("NumConfigVars", Uint32(0));

  for (int c = 1; c <= num_config_vars; c++) {
    BaseString varId;
    BaseString varVal;
    varId.assfmt("ConfigVarId%u", c);
    varVal.assfmt("ConfigValue%u", c);

    Uint32 new_value_read = 0;
    int config_var_id = ctx->getProperty(varId.c_str(), (Uint32)new_value_read);

    Uint32 new_config_value =
        ctx->getProperty(varVal.c_str(), (Uint32)new_value_read);

    g_err << "Setting config " << config_var_id << " val " << new_config_value
          << endl;

    // Override the config
    NdbMgmd mgmd;
    mgmd.use_tls(opt_tls_search_path, opt_mgm_tls);
    Uint32 old_config_value = 0;
    CHECK(mgmd.change_config32(new_config_value, &old_config_value,
                               CFG_SECTION_NODE, config_var_id),
          "Change config failed");

    g_err << "  Success, old val : " << old_config_value << endl;

    // Save the old_value in the test property 'config_var%u'.
    ctx->setProperty(varVal.c_str(), old_config_value);
    ctx->setProperty("NumConfigVars", Uint32(c));
  }

  g_err << "Restarting nodes with new config." << endl;

  // Restart cluster to get the new config value
  NdbRestarter restarter;
  CHECK(restarter.restartAll() == 0, "Restart all failed");

  CHECK(restarter.waitClusterStarted() == 0, "Cluster has not started");
  g_err << "Nodes restarted with new config." << endl;
  return NDBT_OK;
}

int runPauseGcpCommitUntilNodeFailure(NDBT_Context *ctx, NDBT_Step *step) {
  int result = NDBT_OK;
  NdbRestarter restarter;
  if (restarter.getNumDbNodes() > 4) {
    g_err << endl
          << "ERROR: This test was not run since #data nodes exceeded 4" << endl
          << endl;

    ctx->stopTest();
    return result;
  }

  int master = restarter.getMasterNodeId();
  int victim = restarter.getRandomNotMasterNodeId(rand());

  /* Save current gcp commit lag */
  int dump = DumpStateOrd::DihSaveGcpCommitLag;

  restarter.dumpStateOneNode(master, &dump, 1);

  while (true) {
    // Delay gcp commit conf at victim participant,
    // causing master to kill it eventually
    CHECK2(restarter.insertErrorInNode(victim, 7239) == 0);

    // Error insert to hit CRASH INSERTION on failure so
    // that test framework does not report failure
    CHECK2(restarter.insertErrorInNode(victim, 1005) == 0);

    // Error insert on master to stall takeover when it comes
    CHECK2(restarter.insertErrorInNode(master, 8118) == 0);

    g_err << "Waiting for node " << victim << " to fail." << endl;

    CHECK2(checkOneNodeDead(victim, 400) == 0);
    g_err << "Victim died" << endl;

    // Now master is stalled on takeover

    g_err << "Checking commit lag is unchanged" << endl;

    int dump = DumpStateOrd::DihCheckGcpCommitLag;

    restarter.dumpStateOneNode(master, &dump, 1);

    g_err << "OK : GCP timeout not changed" << endl;

    g_err << "Cleaning up" << endl;
    /**
     * Release master
     */
    CHECK2(restarter.insertErrorInNode(master, 0) == 0);

    g_err << "Waiting victim node " << victim << " to start" << endl;
    CHECK2(restarter.waitNodesStarted(&victim, 1) == 0);
    break;
  }

  ctx->stopTest();
  return result;
}

static const char *NbTabName = "NBTAB";

int runCreateCharKeyTable(NDBT_Context *ctx, NDBT_Step *step) {
  Ndb *pNdb = GETNDB(step);
  NdbDictionary::Dictionary *pDict = pNdb->getDictionary();

  {
    NdbDictionary::Table nbTab;

    nbTab.setName(NbTabName);

    const char *charsetName;
    if (ctx->getProperty("CSCharset", Uint32(0)) == 0) {
      ndbout_c("Using non case-sensitive charset");
      charsetName = "latin1_swedish_ci";
      //    charsetName = "utf8mb3_unicode_ci";
    } else {
      ndbout_c("Using case-sensitive charset");
      charsetName = "latin1_general_cs";
    };

    const Uint32 numDataCols = ctx->getProperty("NumDataColumns", Uint32(1));
    ndbout_c("Using %u data columns", numDataCols);

    {
      NdbDictionary::Column c;
      c.setName("Key");
      c.setType(NdbDictionary::Column::Varchar);
      c.setLength(40);
      c.setCharset(get_charset_by_name(charsetName, MYF(0)));
      /* Charset, length */
      c.setPrimaryKey(true);
      nbTab.addColumn(c);
    }

    for (Uint32 i = 0; i < numDataCols; i++) {
      NdbDictionary::Column c;
      BaseString name;
      name.assfmt("Data_%u", i);
      c.setName(name.c_str());
      c.setType(NdbDictionary::Column::Unsigned);
      nbTab.addColumn(c);
    }

    CHECK(pDict->createTable(nbTab) == 0, pDict->getNdbError());
  }

  CHECK(pDict->getTable(NbTabName) != NULL, pDict->getNdbError());

  return NDBT_OK;
}

int runDropCharKeyTable(NDBT_Context *ctx, NDBT_Step *step) {
  Ndb *pNdb = GETNDB(step);
  NdbDictionary::Dictionary *pDict = pNdb->getDictionary();

  CHECK(pDict->dropTable(NbTabName) == 0, pDict->getNdbError());

  return NDBT_OK;
}

const Uint32 DataSetRows = 26;
const Uint32 NumDataSets = 5;

int runLoadCharKeyTable(NDBT_Context *ctx, NDBT_Step *step) {
  Ndb *pNdb = GETNDB(step);
  NdbDictionary::Dictionary *pDict = pNdb->getDictionary();

  const NdbDictionary::Table *nbTab = pDict->getTable(NbTabName);

  const Uint32 numDataCols = ctx->getProperty("NumDataColumns", Uint32(1));

  /* Load table with rows keyed lower case a to z 0|1|2... */
  for (Uint32 p = 0; p < NumDataSets;
       p++)  // a0, b0, ..z0, a1, .. z1, a2, ... z2, ...
  {
    for (Uint32 i = 0; i < DataSetRows; i++) {
      NdbTransaction *trans = pNdb->startTransaction();
      CHECK(trans != NULL, pNdb->getNdbError());

      NdbOperation *op = trans->getNdbOperation(nbTab);
      CHECK(op != NULL, trans->getNdbError());

      CHECK((op->insertTuple() == 0), op->getNdbError());

      char keyBuf[3];
      keyBuf[0] = 2;
      keyBuf[1] = 'a' + i;
      keyBuf[2] = '0' + p;

      CHECK(op->equal("Key", &keyBuf[0]) == 0, op->getNdbError());
      for (Uint32 c = 0; c < numDataCols; c++) {
        BaseString name;
        name.assfmt("Data_%u", c);
        CHECK(op->setValue(name.c_str(), i) == 0, op->getNdbError());
      }

      CHECK(trans->execute(Commit) == 0, trans->getNdbError());

      trans->close();
    }
  }

  return NDBT_OK;
}

int runCheckCharKeyTable(NDBT_Context *ctx, NDBT_Step *step) {
  /* Check that table has all the expected datasets, and nothing more */
  Ndb *pNdb = GETNDB(step);
  NdbDictionary::Dictionary *pDict = pNdb->getDictionary();

  const NdbDictionary::Table *nbTab = pDict->getTable(NbTabName);
  const Uint32 totalRows = NumDataSets * DataSetRows;
  Uint32 rows[totalRows];

  bool unexpectedValue;
  const Uint32 numDataCols = ctx->getProperty("NumDataColumns", Uint32(1));
  NdbRecAttr *ras[512];
  Uint32 scanRetries = 20;

  do {
    for (Uint32 i = 0; i < totalRows; i++) {
      rows[i] = 0;
    }

    unexpectedValue = false;
    NdbTransaction *trans = pNdb->startTransaction();
    CHECK(trans != NULL, pNdb->getNdbError());

    NdbScanOperation *sop = trans->getNdbScanOperation(nbTab);
    CHECK(sop != NULL, trans->getNdbError());

    CHECK((sop->readTuples(NdbOperation::LM_CommittedRead) == 0),
          sop->getNdbError());

    NdbRecAttr *key;

    CHECK(((key = sop->getValue("Key")) != NULL), sop->getNdbError());
    for (Uint32 c = 0; c < numDataCols; c++) {
      BaseString name;
      name.assfmt("Data_%u", c);
      CHECK(((ras[c] = sop->getValue(name.c_str())) != NULL),
            sop->getNdbError());
    }

    CHECK(trans->execute(NoCommit) == 0, trans->getNdbError());
    /* TODO : Temporary error handling */

    int scanRc;
    while ((scanRc = sop->nextResult()) == 0) {
      /* For each result, we check that the key is as
       * expected, and that the data columns are as
       * expected
       */

      /* Expect key of form xy
       * x = a..z
       * y = 0..NumDataSets-1
       */
      const char *keyData = (const char *)key->aRef();
      const Uint32 keyLen = keyData[0];
      const Uint32 keyChar = keyData[1];
      const Uint32 keySetSym = keyData[2];
      if (keyLen == 2 && (keyChar >= 'a' && keyChar <= 'z') &&
          (keySetSym >= '0' && keySetSym <= ((char)('0' + NumDataSets)))) {
        /* Value in range, count */
        const Uint32 dataSetNum = keySetSym - '0';
        const Uint32 rowNum = keyChar - 'a';
        const Uint32 index = (dataSetNum * DataSetRows) + rowNum;
        rows[index]++;
      } else {
        ndbout_c("Found unexpected key value in table : ");
        unexpectedValue = true;

        for (int i = 0; i < keyData[0]; i++) {
          ndbout_c(" %u : %u %c", i, keyData[1 + i], keyData[1 + i]);
        }
      }

      /* Check data */
      /* Require that each data col key is at most 1 less than first
       * and updates are in sequence
       * e.g.
       *  ok
       *   33 ... 33
       *   33 ... 32
       *  not ok
       *   33 ... 31
       *   33 ... 32 ... 33
       *   32 ... 33
       */
      Uint32 firstValue = 0;
      Uint32 prevValue = 0;
      for (Uint32 c = 0; c < numDataCols; c++) {
        Uint32 val = ras[c]->u_32_value();

        if (c == 0) {
          firstValue = prevValue = val;
        } else {
          if (val != prevValue) {
            if (val == (prevValue - 1) && prevValue == firstValue) {
              /* Step down, ok */
              prevValue = val;
            } else {
              /* Something wrong */
              ndbout_c("Row has incorrect sequences :");
              ndbout_c("Key length %u : %c%c", keyLen, keyChar, keySetSym);

              for (Uint32 k = 0; k < numDataCols; k++) {
                ndbout_c(" %u : %u", k, ras[k]->u_32_value());
              }
              unexpectedValue = true;
              break;
            }
          }
        }
      }
    }  // while nextResult()

    if (scanRc != 1) {
      const bool retry =
          (sop->getNdbError().status == NdbError::TemporaryError);
      ndbout_c("Scan problem : %u : %s ", sop->getNdbError().code,
               sop->getNdbError().message);
      trans->close();

      if (retry && scanRetries--) {
        ndbout_c("Retrying scan, %u retries remain", scanRetries);
        continue;
      } else {
        return NDBT_FAILED;
      }
    }

    trans->close();

    break;
  } while (true);

  /* Check results */
  for (Uint32 i = 0; i < totalRows; i++) {
    if (rows[i] != 1) {
      const char key = 'a' + (i % DataSetRows);
      const Uint32 dataSet = i / DataSetRows;

      unexpectedValue = true;

      if (rows[i] < 1) {
        ndbout_c("Missing row %c%u", key, dataSet);
      } else {
        ndbout_c("Extra row %c%u", key, dataSet);
      }
    }
  }

  if (!unexpectedValue) {
    g_info << "Table content ok" << endl;
    return NDBT_OK;
  }

  return NDBT_FAILED;
}

static int defineDeleteOp(NdbTransaction *trans,
                          const NdbDictionary::Table *nbTab, char keyLen,
                          char byte0, char byte1, char byte2) {
  const char key[4] = {keyLen, byte0, byte1, byte2};

  NdbOperation *delOp = trans->getNdbOperation(nbTab);
  CHECK(delOp != NULL, trans->getNdbError());

  CHECK(delOp->deleteTuple() == 0, delOp->getNdbError());
  CHECK(delOp->equal("Key", &key[0]) == 0, delOp->getNdbError());

  return NDBT_OK;
}

static int defineInsertOp(NdbTransaction *trans,
                          const NdbDictionary::Table *nbTab, Uint32 numDataCols,
                          char keyLen, char byte0, char byte1, char byte2,
                          Uint32 i) {
  const char key[4] = {keyLen, byte0, byte1, byte2};

  NdbOperation *insOp = trans->getNdbOperation(nbTab);
  CHECK(insOp != NULL, trans->getNdbError());

  CHECK(insOp->insertTuple() == 0, insOp->getNdbError());
  CHECK(insOp->equal("Key", &key[0]) == 0, insOp->getNdbError());

  for (Uint32 c = 0; c < numDataCols; c++) {
    BaseString name;
    name.assfmt("Data_%u", c);
    CHECK(insOp->setValue(name.c_str(), i) == 0, insOp->getNdbError());
  }
  return NDBT_OK;
}

static int defineUpdateOp(NdbTransaction *trans,
                          const NdbDictionary::Table *nbTab, Uint32 numDataCols,
                          char keyLen, char byte0, char byte1, char byte2,
                          Uint32 i, Uint32 iterations, Uint32 offset) {
  const char key[4] = {keyLen, byte0, byte1, byte2};

  NdbOperation *insOp = trans->getNdbOperation(nbTab);
  CHECK(insOp != NULL, trans->getNdbError());

  CHECK(insOp->updateTuple() == 0, insOp->getNdbError());
  CHECK(insOp->equal("Key", &key[0]) == 0, insOp->getNdbError());

  /* We just update one column */
  /* Updates retain invariant that col(n+1) = col(0) | col(0)+1 */

  const Uint32 colnum = (iterations - 1) % numDataCols; /* 0...numDataCols */
  BaseString name;
  name.assfmt("Data_%u", colnum);
  CHECK(insOp->setValue(name.c_str(), (offset + i)) == 0, insOp->getNdbError());

  return NDBT_OK;
}

/**
 * After an unexpected error, print the rows whose key starts with the
 * letter of the failed transaction, in any case. A committed read scan
 * reads the primary replicas, so a key the insert collided with that is
 * still there afterwards is on the primary replica, and the failed
 * transaction aborted without changing anything.
 */
static void printCharKeyRows(Ndb *pNdb, const NdbDictionary::Table *nbTab,
                             char letter) {
  NdbTransaction *trans = pNdb->startTransaction();
  if (trans == NULL) {
    g_err << "printCharKeyRows: " << pNdb->getNdbError() << endl;
    return;
  }
  NdbScanOperation *sop = trans->getNdbScanOperation(nbTab);
  NdbRecAttr *key = NULL;
  NdbRecAttr *data0 = NULL;
  if (sop == NULL || sop->readTuples(NdbOperation::LM_CommittedRead) != 0 ||
      (key = sop->getValue("Key")) == NULL ||
      (data0 = sop->getValue("Data_0")) == NULL ||
      trans->execute(NoCommit) != 0) {
    g_err << "printCharKeyRows: " << trans->getNdbError() << endl;
    trans->close();
    return;
  }
  /* The keys are ASCII letters, so case folding is a single bit */
  const char lower = (char)(letter | 0x20);
  int rc;
  while ((rc = sop->nextResult()) == 0) {
    const char *keyData = (const char *)key->aRef();
    const Uint32 keyLen = (Uint8)keyData[0];
    if (keyLen == 0 || (char)(keyData[1] | 0x20) != lower) continue;
    char keyBuf[41];
    const Uint32 copyLen = keyLen < 40 ? keyLen : 40;
    memcpy(keyBuf, keyData + 1, copyLen);
    keyBuf[copyLen] = 0;
    g_err << "  row key len " << keyLen << " '" << keyBuf << "' Data_0 "
          << data0->u_32_value() << endl;
  }
  if (rc != 1) {
    g_err << "printCharKeyRows: " << trans->getNdbError() << endl;
  }
  trans->close();
}

int runChangePkCharKeyTable(NDBT_Context *ctx, NDBT_Step *step) {
  Ndb *pNdb = GETNDB(step);
  NdbDictionary::Dictionary *pDict = pNdb->getDictionary();

  const NdbDictionary::Table *nbTab = pDict->getTable(NbTabName);

  const Uint32 numDataCols = ctx->getProperty("NumDataColumns", Uint32(1));
  const bool case_sensitive_collation =
      (ctx->getProperty("CSCharset", Uint32(0)) != 0);

  bool cycle = false;
  Uint32 iterations = 0;
  Uint32 offset;

  /**
   * Run transactions until stopped which contain
   *
   *   BEGIN
   *     # Same logical key, different actual key
   *       Delete row where pk = 'a0'|'A0'
   *       Insert row setting pk = 'A0' | 'a0'
   *
   *     # Different logical key, different actual key
   *       Delete row where pk = 'a1'|'AQ'
   *       Insert row setting pk = 'AQ'|'a1'
   *
   *     # Delete or Insert just to mix rowids a little
   *       Delete row where pk = 'a2'
   *       or
   *       Insert row where pk = 'A2'
   *
   *     # Same logical key, different actual key
   *        via trailing spaces
   *       Delete row where pk = 'a3' |'A3 '
   *       Insert row setting pk = 'A3 ' | 'a3'
   *
   *     # Same logical key, updating data in a pattern
   *        over time
   *       Update row where pk = 'a4' set col X = y
   *
   *   COMMIT
   *
   * As the table has a case-insensitive (non binary)
   * collation, we need proper collation aware comparisons
   * to be used as appropriate.
   * We can describe the key of a row being looked up (for
   * read, update, delete) using any case and trailing spaces,
   * and expect it to be found.
   * When we insert a row we expect :
   *  - Trailing spaces and case are preserved
   *
   * Mix of different variants to help surface bugs.
   */
  while (!ctx->isTestStopped()) {
    cycle = !cycle;
    offset = 1 + (iterations / numDataCols);
    iterations++;

    /**
     * Periodically check the table content on the
     * true cycle, when data should be in its original
     * state
     */
    if (cycle && (iterations % 33) == 0) {
      if (runCheckCharKeyTable(ctx, step) != NDBT_OK) {
        return NDBT_FAILED;
      }
    }

    for (Uint32 i = 0; i < DataSetRows; i++) {
      while (true)  // Temp retry loop
      {
        /**
         * For case-sensitive collations, we must use correct case
         * when specifying keys.
         * For case-insensitive collations, we do not need to, so use
         * the 'to' case for the key, and the 'to' value.
         */
        const char toCaseKey = ((cycle ? 'A' : 'a') + i);
        const char fromCaseKey =
            case_sensitive_collation ? ((cycle ? 'a' : 'A') + i) : toCaseKey;

        NdbTransaction *trans = pNdb->startTransaction();
        CHECK(trans != NULL, pNdb->getNdbError());

        {
          /* Case 1 */
          /* Single transaction, Key changes only case */
          /* a0..z0 */
          /* a0 -> A0, A0 -> a0 */
          CHECK(defineDeleteOp(trans, nbTab, 2, fromCaseKey, '0', 0) == NDBT_OK,
                "Failed to define delete op 1");
          CHECK(defineInsertOp(trans, nbTab, numDataCols, 2, toCaseKey, '0', 0,
                               i) == NDBT_OK,
                "Failed to define insert op 1");
        }

        {
          /* Case 2 */
          /* Single transaction, Key changes case and other value */
          /* a1..z1 */
          /* a1 -> AQ, AQ -> a1 */
          const char fromKey = cycle ? '1' : 'Q';
          const char toKey = cycle ? 'Q' : '1';

          CHECK(defineDeleteOp(trans, nbTab, 2, fromCaseKey, fromKey, 0) ==
                    NDBT_OK,
                "Failed to define delete op 2");
          CHECK(defineInsertOp(trans, nbTab, numDataCols, 2, toCaseKey, toKey,
                               0, i) == NDBT_OK,
                "Failed to define insert op 2");
        }

        {
          /* Case 3 */
          /* Separate transactions, Delete or Insert (of every second row) */
          /* a2..z2 */
          /* b2 -> -, - -> B2 */

          if (i % 2 == 1) {
            if (cycle) {
              CHECK(defineDeleteOp(trans, nbTab, 2, fromCaseKey, '2', 0) ==
                        NDBT_OK,
                    "Failed to define delete op 3");
            } else {
              CHECK(defineInsertOp(trans, nbTab, numDataCols, 2, toCaseKey, '2',
                                   0, i) == NDBT_OK,
                    "Failed to define insert op 3");
            }
          }
        }

        {
          /* Case 4 */
          /* Single transaction Same key, different data due to trailing space
           */
          /* a3..z3 */
          /* 'a3' -> 'a3 ', 'a3 ' -> 'a3' */

          /* Length of key, without + with trailing data */
          const char keyLen = (cycle ? 3 : 2);
          const char lowerCaseKey = 'a' + i;
          const char caseKey =
              (case_sensitive_collation ? lowerCaseKey
                                        : /* Stick with lower case */
                   toCaseKey);            /* Also flip case */

          CHECK(defineDeleteOp(trans, nbTab, keyLen, caseKey, '3', ' ') ==
                    NDBT_OK,
                "Failed to define delete op 1");
          CHECK(defineInsertOp(trans, nbTab, numDataCols, keyLen, caseKey, '3',
                               ' ', i) == NDBT_OK,
                "Failed to define insert op 1");
        }

        {
          /* Case 5 */
          /* Update column values inplace, using diff key */
          /* a4..z4 */
          /* UPDATE A4 set data_2 = <next> */
          /* UPDATE A4 set data_3 = <next> */
          /* e.g. :
           *  Key  Col0  Col1  Col2  Col3 .. Coln
           *  'a4'    0     0     0     0       0
           *          1     0     0     0       0
           *          1     1     0     0       0
           *          ...
           *          1     1     1     1       1
           *          2     1     1     1       1
           *          ...
           *
           * Intention is that missing updates on replicas
           * become visible (as the pattern above is broken)
           * This is checked in runCheckCharKeyTable()
           */
          const char lowerCaseKey = 'a' + i;
          const char upperCaseKey = 'A' + i;
          const char caseKey =
              (case_sensitive_collation ? lowerCaseKey
                                        : /* Stick with lower case */
                   upperCaseKey);         /* Always use the 'wrong' case */

          CHECK(defineUpdateOp(trans, nbTab, numDataCols, 2, caseKey, '4', 0, i,
                               iterations, offset) == NDBT_OK,
                "Failed to define update op");
        }

        if (trans->execute(Commit) != 0) {
          char buf[2] = {toCaseKey, 0};
          g_err << "Failed to execute transaction " << trans->getNdbError()
                << endl;
          g_err << "Cycle " << cycle << " i " << i << " toCaseKey " << buf
                << endl;
          /* Which operation failed: 1-2 case 1, 3-4 case 2, then case 3
           * (odd i only), case 4 and case 5 */
          const NdbOperation *errOp = trans->getNdbErrorOperation();
          g_err << "Failed operation " << trans->getNdbErrorLine()
                << " type " << (errOp ? (int)errOp->getType() : -1)
                << endl;
          if (trans->getNdbError().status == NdbError::TemporaryError) {
            /* Ignore temporary errors due to restarts etc */
            trans->close();
            continue;
          }
          trans->close();
          printCharKeyRows(pNdb, nbTab, toCaseKey);
          return NDBT_FAILED;
        }
        trans->close();

        break;
      }
    }
  }

  return NDBT_OK;
}

int runErrorInsertSlowCopyFrag(NDBT_Context *ctx, NDBT_Step *step) {
  /* Slow down CopyFrag, to give more time to find errors */
  NdbRestarter restarter;

  return restarter.insertErrorInAllNodes(5106);
}

int runClearErrorInsert(NDBT_Context *ctx, NDBT_Step *step) {
  NdbRestarter restarter;

  return restarter.insertErrorInAllNodes(0);
}

/**
 * DUMP 2368 1 / 0 (LqhNrKeyDebug): log node restart copy decisions on
 * tables with character keys and key errors 626/630 on any replica, in
 * debug and error insert builds. Turned off again at the end so that it does
 * not affect later test cases. runRestarter turns it on again in each
 * restarted node when the test case sets NrKeyDebug.
 */
static int setNrKeyDebug(int on) {
  NdbRestarter restarter;
  const int dump[] = {DumpStateOrd::LqhNrKeyDebug, on};
  if (restarter.dumpStateAllNodes(dump, 2) != 0) {
    g_err << "Failed to set NR key debug to " << on << endl;
    return NDBT_FAILED;
  }
  return NDBT_OK;
}

int runNrKeyDebugOn(NDBT_Context *ctx, NDBT_Step *step) {
  return setNrKeyDebug(1);
}

int runNrKeyDebugOff(NDBT_Context *ctx, NDBT_Step *step) {
  return setNrKeyDebug(0);
}

/**
 * DUMP 2384 <tableId> (TupHugoRowCheck): in debug and error insert builds,
 * every insert and update of the table crashes the data node if the row
 * it leaves is not what HugoCalculator writes for its id and update count,
 * also when RESTORE, the REDO log or the copy fragment phase writes it.
 * Only for test cases whose writes all go through HugoCalculator.
 * runRestarter turns it on again in each restarted node when the test
 * case sets HugoRowCheck.
 */
int runHugoRowCheckOn(NDBT_Context *ctx, NDBT_Step *step) {
  NdbRestarter restarter;
  const int dump[] = {DumpStateOrd::TupHugoRowCheck,
                      (int)ctx->getTab()->getTableId()};
  if (restarter.dumpStateAllNodes(dump, 2) != 0) {
    g_err << "Failed to turn on the Hugo row check" << endl;
    return NDBT_FAILED;
  }
  return NDBT_OK;
}

int runHugoRowCheckOff(NDBT_Context *ctx, NDBT_Step *step) {
  NdbRestarter restarter;
  const int dump[] = {DumpStateOrd::TupHugoRowCheck};
  if (restarter.dumpStateAllNodes(dump, 1) != 0) {
    g_err << "Failed to turn off the Hugo row check" << endl;
    return NDBT_FAILED;
  }
  return NDBT_OK;
}

/**
 * Replica chain switch tests, see
 * storage/ndb/claude_files/replica_chain_switch/design.md and
 * same_row_serialization.md there.
 *
 * Two writes of one row in one transaction that go along different
 * replica chains can reach a replica in the opposite order. The tests
 * update the same rows twice in one batch while DBDIH changes chains
 * (the fragment copies of node restarts insert the starting node right
 * after the primary, and COMMIT_STORED switches the primary to it), and
 * then check that all replicas agree and where the primary replicas are.
 */

static int readBackupTableHook(Ndb *, NdbDictionary::Table &table, int when,
                               void *) {
  if (when == 0) {
    table.setReadBackupFlag(true);
  }
  return 0;
}

/**
 * Re-creates the test table with Read Backup. A simple read through a
 * data node with a replica of the row then reads that replica, so that
 * runVerifyTableReplicas compares all replicas, not only the primary.
 */
int runCreateReadBackupTable(NDBT_Context *ctx, NDBT_Step *step) {
  Ndb *pNdb = GETNDB(step);
  NdbDictionary::Dictionary *pDict = pNdb->getDictionary();
  const BaseString tabName(ctx->getTab()->getName());
  if (pDict->dropTable(tabName.c_str()) != 0 &&
      pDict->getNdbError().code != 723) {
    g_err << "Failed to drop table " << tabName.c_str() << ": "
          << pDict->getNdbError() << endl;
    return NDBT_FAILED;
  }
  if (NDBT_Tables::createTable(pNdb, tabName.c_str(), false, false,
                               readBackupTableHook) != 0) {
    g_err << "Failed to create table " << tabName.c_str()
          << " with Read Backup: " << pDict->getNdbError() << endl;
    return NDBT_FAILED;
  }
  const NdbDictionary::Table *tab = pDict->getTable(tabName.c_str());
  if (tab == nullptr || !tab->getReadBackupFlag()) {
    g_err << "Table " << tabName.c_str() << " was not created with Read"
          << " Backup" << endl;
    return NDBT_FAILED;
  }
  ctx->setTab(tab);
  return NDBT_OK;
}

/**
 * Updates the same rows twice in each transaction, with update counts u
 * and u + 1, both in one batch so that both are on their way at the same
 * time. If DBDIH changed the chain of a fragment between the two, a
 * replica could apply them in the opposite order and commit u while the
 * others commit u + 1; DBTC holds back the second write until the first
 * has completed. Temporary errors are retried, among them 1204: the
 * primary refuses an operation sent with a distribution key from before
 * the fragment copy started.
 */
int runPkDoubleUpdateUntilStopped(NDBT_Context *ctx, NDBT_Step *step) {
  const int records = ctx->getNumRecords();
  Ndb *pNdb = GETNDB(step);
  HugoOperations hugoOps(*ctx->getTab());
  Uint32 commits = 0;
  Uint32 temporaryErrors = 0;
  Uint32 distributionChanged = 0;

  while (!ctx->isTestStopped()) {
    const int row = rand() % records;
    int batch = (rand() % 10) + 1;
    if (row + batch > records) batch = records - row;
    const int updates = rand() % 1000000000;

    if (hugoOps.startTransaction(pNdb) == 0 &&
        hugoOps.pkUpdateRecord(pNdb, row, batch, updates) == 0 &&
        hugoOps.pkUpdateRecord(pNdb, row, batch, updates + 1) == 0 &&
        hugoOps.execute_Commit(pNdb) == 0) {
      hugoOps.closeTransaction(pNdb);
      commits++;
      continue;
    }

    NdbConnection *pCon = hugoOps.getTransaction();
    if (pCon == nullptr) {
      /* No transaction started, e.g. during a node failure */
      NdbSleep_MilliSleep(50);
      continue;
    }
    const NdbError error = pCon->getNdbError();
    hugoOps.closeTransaction(pNdb);
    if (error.status != NdbError::TemporaryError) {
      g_err << "Double update of rows " << row << ".." << (row + batch - 1)
            << " failed: " << error << endl;
      return NDBT_FAILED;
    }
    temporaryErrors++;
    if (error.code == 1204) distributionChanged++;
    NdbSleep_MilliSleep(50);
  }

  ndbout_c("Double update: %u transactions committed, %u temporary errors,"
           " %u of them 1204 (distribution changed)",
           commits, temporaryErrors, distributionChanged);
  return NDBT_OK;
}

/**
 * Reads the current primary replica of each fragment of the test table
 * from ndbinfo table_fragments_all, as each data node sees it
 * (table_fragments has the rows of the master only). agree is false when
 * two data nodes see different primaries for a fragment, or when a data
 * node did not report. primaryCount[n] is the number of fragments node n
 * is primary for.
 */
static int readTablePrimaries(NDBT_Context *ctx, Uint32 *fragCount,
                              Uint32 primaryCount[ABS_MAX_NDB_NODES],
                              bool *agree) {
  const Uint32 tableId = ctx->getTab()->getTableId();
  *fragCount = 0;
  *agree = true;
  for (Uint32 n = 0; n < ABS_MAX_NDB_NODES; n++) primaryCount[n] = 0;

  NdbInfo ndbinfo(&ctx->m_cluster_connection, "ndbinfo/");
  if (!ndbinfo.init()) {
    g_err << "ndbinfo.init failed" << endl;
    return NDBT_FAILED;
  }
  const NdbInfo::Table *table;
  if (ndbinfo.openTable("ndbinfo/table_fragments_all", &table) != 0) {
    g_err << "Failed to open ndbinfo table_fragments_all" << endl;
    return NDBT_FAILED;
  }
  NdbInfoScanOperation *scanOp = nullptr;
  if (ndbinfo.createScanOperation(table, &scanOp)) {
    g_err << "No NdbInfoScanOperation" << endl;
    ndbinfo.closeTable(table);
    return NDBT_FAILED;
  }
  const NdbInfoRecAttr *nodeCol = nullptr;
  const NdbInfoRecAttr *tableCol = nullptr;
  const NdbInfoRecAttr *fragCol = nullptr;
  const NdbInfoRecAttr *primaryCol = nullptr;
  if (scanOp->readTuples() != 0 ||
      (nodeCol = scanOp->getValue("node_id")) == nullptr ||
      (tableCol = scanOp->getValue("table_id")) == nullptr ||
      (fragCol = scanOp->getValue("fragment_id")) == nullptr ||
      (primaryCol = scanOp->getValue("current_primary")) == nullptr ||
      scanOp->execute() != 0) {
    g_err << "Failed to scan ndbinfo table_fragments_all" << endl;
    ndbinfo.releaseScanOperation(scanOp);
    ndbinfo.closeTable(table);
    return NDBT_FAILED;
  }

  /* Primary of each fragment id, 0 when not seen yet */
  Vector<Uint32> primaries;
  const Uint32 notSeen = 0;
  bool reported[ABS_MAX_NDB_NODES] = {};
  Uint32 reportingNodes = 0;
  int rc;
  while ((rc = scanOp->nextResult()) > 0) {
    if (tableCol->u_32_value() != tableId) continue;
    const Uint32 nodeId = nodeCol->u_32_value();
    if (nodeId < ABS_MAX_NDB_NODES && !reported[nodeId]) {
      reported[nodeId] = true;
      reportingNodes++;
    }
    const Uint32 fragId = fragCol->u_32_value();
    const Uint32 primary = primaryCol->u_32_value();
    if (fragId >= primaries.size()) primaries.fill(fragId + 1, notSeen);
    if (primaries[fragId] == notSeen) {
      primaries[fragId] = primary;
    } else if (primaries[fragId] != primary) {
      *agree = false;
      g_err << "Node " << nodeCol->u_32_value() << " sees node " << primary
            << " as primary of fragment " << fragId << ", another node sees"
            << " node " << primaries[fragId] << endl;
    }
  }
  ndbinfo.releaseScanOperation(scanOp);
  ndbinfo.closeTable(table);
  if (rc < 0) {
    g_err << "Failed to read ndbinfo table_fragments_all" << endl;
    return NDBT_FAILED;
  }
  NdbRestarter restarter;
  const Uint32 dataNodes = restarter.getNumDbNodes();
  if (reportingNodes != dataNodes) {
    *agree = false;
    g_err << reportingNodes << " of " << dataNodes << " data nodes reported"
          << " the fragments of table " << tableId << endl;
  }

  *fragCount = primaries.size();
  for (Uint32 f = 0; f < primaries.size(); f++) {
    if (primaries[f] < ABS_MAX_NDB_NODES) primaryCount[primaries[f]]++;
  }
  return NDBT_OK;
}

/**
 * Waits until all data nodes see the same primary replicas of the test
 * table and each data node is primary for its share of the fragments. A
 * node restart calculates the primary replicas of each table again when
 * it starts to copy the table, and COMMIT_STORED
 * of each fragment switches to them, which gives each alive node of a
 * node group the same number of primary replicas when the node group's
 * fragments divide evenly among its nodes, as they do when the fragment
 * count of the table is a multiple of the number of data nodes.
 */
static int waitTablePrimaries(NDBT_Context *ctx, int timeoutSec) {
  NdbRestarter restarter;
  const int numNodes = restarter.getNumDbNodes();
  for (int sec = 0;; sec++) {
    Uint32 fragCount = 0;
    Uint32 primaryCount[ABS_MAX_NDB_NODES];
    bool agree = false;
    bool ok = readTablePrimaries(ctx, &fragCount, primaryCount, &agree) ==
                  NDBT_OK &&
              agree && fragCount > 0;
    const bool even = (fragCount % numNodes) == 0;
    BaseString counts;
    for (int i = 0; i < numNodes; i++) {
      const int nodeId = restarter.getDbNodeId(i);
      counts.appfmt(" node %d: %u", nodeId, primaryCount[nodeId]);
      if (even && primaryCount[nodeId] != fragCount / numNodes) {
        ok = false;
      }
    }
    if (ok) {
      ndbout_c("Primary replicas of the %u fragments of %s:%s%s", fragCount,
               ctx->getTab()->getName(), counts.c_str(),
               even ? "" : " (balance not checked, the fragments do not"
                           " divide evenly)");
      return NDBT_OK;
    }
    if (sec >= timeoutSec) {
      g_err << "After " << timeoutSec << " s the primary replicas of the "
            << fragCount << " fragments of " << ctx->getTab()->getName()
            << " are not the same on all data nodes and balanced:"
            << counts.c_str() << endl;
      return NDBT_FAILED;
    }
    NdbSleep_SecSleep(1);
  }
}

/**
 * Finalizer: the primary replicas are the same on all data nodes and
 * balanced.
 */
int runCheckTablePrimaries(NDBT_Context *ctx, NDBT_Step *step) {
  return waitTablePrimaries(ctx, 60);
}

/**
 * All replicas of each row are the same, read through every data node.
 * Needs a Read Backup table (runCreateReadBackupTable).
 */
int runVerifyTableReplicas(NDBT_Context *ctx, NDBT_Step *step) {
  UtilTransactions utilTrans(*ctx->getTab());
  utilTrans.setVerbosity(1);
  if (utilTrans.verifyTableReplicas(GETNDB(step), true) != NDBT_OK) {
    g_err << "The replicas of table " << ctx->getTab()->getName()
          << " differ" << endl;
    return NDBT_FAILED;
  }
  return NDBT_OK;
}

/**
 * Same-row write serialization and the limit on operations in flight in
 * DBTC, see same_row_serialization.md in
 * storage/ndb/claude_files/replica_chain_switch/. Error insert 8321 makes
 * a write wait while an earlier write of the same row in the same
 * transaction is in flight, as if the replica chain had changed between
 * them; 8322 limits the operations of a transaction in flight to 4. The
 * DBTC counters of ndbinfo.counters show that the waits happened.
 */
static const Uint32 TC_SAME_ROW_WAITS = 32;
static const Uint32 TC_PARALLEL_OP_WAITS = 33;

/* Sum of a DBTC counter of ndbinfo.counters over all nodes and instances */
static int readTcCounter(NDBT_Context *ctx, Uint32 counterId, Uint64 *sum) {
  *sum = 0;
  NdbInfo ndbinfo(&ctx->m_cluster_connection, "ndbinfo/");
  if (!ndbinfo.init()) {
    g_err << "ndbinfo.init failed" << endl;
    return NDBT_FAILED;
  }
  const NdbInfo::Table *table;
  if (ndbinfo.openTable("ndbinfo/counters", &table) != 0) {
    g_err << "Failed to open ndbinfo counters" << endl;
    return NDBT_FAILED;
  }
  NdbInfoScanOperation *scanOp = nullptr;
  if (ndbinfo.createScanOperation(table, &scanOp)) {
    g_err << "No NdbInfoScanOperation" << endl;
    ndbinfo.closeTable(table);
    return NDBT_FAILED;
  }
  const NdbInfoRecAttr *idCol = nullptr;
  const NdbInfoRecAttr *valCol = nullptr;
  if (scanOp->readTuples() != 0 ||
      (idCol = scanOp->getValue("counter_id")) == nullptr ||
      (valCol = scanOp->getValue("val")) == nullptr ||
      scanOp->execute() != 0) {
    g_err << "Failed to scan ndbinfo counters" << endl;
    ndbinfo.releaseScanOperation(scanOp);
    ndbinfo.closeTable(table);
    return NDBT_FAILED;
  }
  int rc;
  while ((rc = scanOp->nextResult()) > 0) {
    if (idCol->u_32_value() == counterId) *sum += valCol->u_64_value();
  }
  ndbinfo.releaseScanOperation(scanOp);
  ndbinfo.closeTable(table);
  if (rc < 0) {
    g_err << "Failed to read ndbinfo counters" << endl;
    return NDBT_FAILED;
  }
  return NDBT_OK;
}

/* The rows [row, row + numRows) exist with updates value updates */
static int checkRowsUpdates(Ndb *pNdb, const NdbDictionary::Table *tab,
                            int row, int numRows, int updates) {
  HugoOperations ops(*tab);
  int result = NDBT_FAILED;
  int rc = -1;
  if (ops.startTransaction(pNdb) == 0 &&
      ops.pkReadRecord(pNdb, row, numRows) == 0 &&
      (rc = ops.execute_Commit(pNdb)) == 0) {
    result = ops.verifyUpdatesValue(updates, numRows);
  } else {
    g_err << "Failed to read rows " << row << ".." << (row + numRows - 1)
          << ": " << rc << endl;
  }
  ops.closeTransaction(pNdb);
  return result;
}

/* None of the rows [row, row + numRows) exists */
static int checkRowsAbsent(Ndb *pNdb, const NdbDictionary::Table *tab,
                           int row, int numRows) {
  for (int r = row; r < row + numRows; r++) {
    HugoOperations ops(*tab);
    int rc = -1;
    if (ops.startTransaction(pNdb) == 0 && ops.pkReadRecord(pNdb, r, 1) == 0) {
      rc = ops.execute_Commit(pNdb);
    }
    ops.closeTransaction(pNdb);
    if (rc != 626) {
      g_err << "Row " << r << " should not exist, read gave " << rc << endl;
      return NDBT_FAILED;
    }
  }
  return NDBT_OK;
}

/**
 * Batches that write the same rows two or three times: update/update,
 * delete/insert, locked read/update, update/locked read, and
 * insert/update/delete of rows that did not exist. The writes of a row
 * must apply in batch order. A locked read returns the row as it was
 * before its batch, whether the write of the row comes before or after
 * it in the batch: all operations of a batch have the same savepoint, and
 * a read sees only the changes of earlier savepoints
 * (Dbtup::find_savepoint()). TcErrorInsert is set in all data nodes
 * during the step, and the DBTC counter TcCounter must have increased.
 */
int runSameRowBatches(NDBT_Context *ctx, NDBT_Step *step) {
  Ndb *pNdb = GETNDB(step);
  const NdbDictionary::Table *tab = ctx->getTab();
  const int records = ctx->getNumRecords();
  const int loops = ctx->getNumLoops();
  const int errorInsert =
      (int)ctx->getProperty("TcErrorInsert", Uint32(8321));
  const Uint32 counterId = ctx->getProperty("TcCounter", TC_SAME_ROW_WAITS);
  NdbRestarter restarter;

  Uint64 before = 0;
  if (readTcCounter(ctx, counterId, &before) != NDBT_OK) return NDBT_FAILED;
  if (restarter.insertErrorInAllNodes(errorInsert) != 0) {
    g_err << "Failed to insert error " << errorInsert << endl;
    return NDBT_FAILED;
  }

  int result = NDBT_OK;
  for (int l = 0; l < loops && result == NDBT_OK; l++) {
    const int batch = 1 + (rand() % 20);
    const int row = rand() % (records - batch + 1);
    const int u = 1000 * (l + 1);

    HugoOperations upd(*tab);
    int rc = -1;
    if (upd.startTransaction(pNdb) == 0 &&
        upd.pkUpdateRecord(pNdb, row, batch, u) == 0 &&
        upd.pkUpdateRecord(pNdb, row, batch, u + 1) == 0) {
      rc = upd.execute_Commit(pNdb);
    }
    upd.closeTransaction(pNdb);
    if (rc != 0 || checkRowsUpdates(pNdb, tab, row, batch, u + 1) != 0) {
      g_err << "Update/update of rows " << row << ".." << (row + batch - 1)
            << " failed: " << rc << endl;
      result = NDBT_FAILED;
      break;
    }

    HugoOperations delIns(*tab);
    rc = -1;
    if (delIns.startTransaction(pNdb) == 0 &&
        delIns.pkDeleteRecord(pNdb, row, batch) == 0 &&
        delIns.pkInsertRecord(pNdb, row, batch, u + 2) == 0) {
      rc = delIns.execute_Commit(pNdb);
    }
    delIns.closeTransaction(pNdb);
    if (rc != 0 || checkRowsUpdates(pNdb, tab, row, batch, u + 2) != 0) {
      g_err << "Delete/insert of rows " << row << ".." << (row + batch - 1)
            << " failed: " << rc << endl;
      result = NDBT_FAILED;
      break;
    }

    /* A locked read before an update of the row reads the row before it */
    HugoOperations readUpd(*tab);
    rc = -1;
    if (readUpd.startTransaction(pNdb) == 0 &&
        readUpd.pkReadRecord(pNdb, row, batch, NdbOperation::LM_Exclusive) ==
            0 &&
        readUpd.pkUpdateRecord(pNdb, row, batch, u + 3) == 0 &&
        (rc = readUpd.execute_NoCommit(pNdb)) == 0) {
      if (readUpd.verifyUpdatesValue(u + 2, batch) != NDBT_OK) {
        rc = -2;
      } else {
        rc = readUpd.execute_Commit(pNdb);
      }
    }
    readUpd.closeTransaction(pNdb);
    if (rc != 0 || checkRowsUpdates(pNdb, tab, row, batch, u + 3) != 0) {
      g_err << "Read/update of rows " << row << ".." << (row + batch - 1)
            << " failed: " << rc << endl;
      result = NDBT_FAILED;
      break;
    }

    /*
     * A locked read after an update of the row in the same batch also
     * reads the row before the batch; the commit keeps the update
     */
    HugoOperations updRead(*tab);
    rc = -1;
    if (updRead.startTransaction(pNdb) == 0 &&
        updRead.pkUpdateRecord(pNdb, row, batch, u + 4) == 0 &&
        updRead.pkReadRecord(pNdb, row, batch, NdbOperation::LM_Read) == 0 &&
        (rc = updRead.execute_Commit(pNdb)) == 0 &&
        updRead.verifyUpdatesValue(u + 3, batch) != NDBT_OK) {
      rc = -2;
    }
    updRead.closeTransaction(pNdb);
    if (rc != 0 || checkRowsUpdates(pNdb, tab, row, batch, u + 4) != 0) {
      g_err << "Update/read of rows " << row << ".." << (row + batch - 1)
            << " failed: " << rc << endl;
      result = NDBT_FAILED;
      break;
    }

    const int newRow = records + row;
    HugoOperations insUpdDel(*tab);
    rc = -1;
    if (insUpdDel.startTransaction(pNdb) == 0 &&
        insUpdDel.pkInsertRecord(pNdb, newRow, batch, u) == 0 &&
        insUpdDel.pkUpdateRecord(pNdb, newRow, batch, u + 1) == 0 &&
        insUpdDel.pkDeleteRecord(pNdb, newRow, batch) == 0) {
      rc = insUpdDel.execute_Commit(pNdb);
    }
    insUpdDel.closeTransaction(pNdb);
    if (rc != 0 || checkRowsAbsent(pNdb, tab, newRow, batch) != 0) {
      g_err << "Insert/update/delete of rows " << newRow << ".."
            << (newRow + batch - 1) << " failed: " << rc << endl;
      result = NDBT_FAILED;
      break;
    }
  }

  restarter.insertErrorInAllNodes(0);
  Uint64 after = 0;
  if (result == NDBT_OK && readTcCounter(ctx, counterId, &after) != NDBT_OK) {
    result = NDBT_FAILED;
  }
  if (result == NDBT_OK) {
    ndbout_c("DBTC counter %u: %llu waits", counterId,
             (unsigned long long)(after - before));
    if (after <= before) {
      g_err << "No waits counted in DBTC counter " << counterId
            << " with error insert " << errorInsert << endl;
      result = NDBT_FAILED;
    }
  }
  return result;
}

/**
 * With at most 4 operations of a transaction in flight (8322), batches
 * of 20 updates are aborted while operations wait in DBTC:
 * - the first four updates wait for row locks of another transaction, so
 *   the deadlock timeout aborts the transaction (266) with 16 operations
 *   waiting;
 * - the first operation fails (insert of an existing row, 630) with
 *   AbortOnError;
 * and with IgnoreError the waiting operations go on after that error and
 * commit. Nothing of the aborted transactions may remain.
 */
int runWaitingOperationAbort(NDBT_Context *ctx, NDBT_Step *step) {
  Ndb *pNdb = GETNDB(step);
  const NdbDictionary::Table *tab = ctx->getTab();
  if (ctx->getNumRecords() < 30) {
    g_err << "The test needs at least 30 records" << endl;
    return NDBT_FAILED;
  }
  NdbRestarter restarter;
  Uint64 before = 0;
  if (readTcCounter(ctx, TC_PARALLEL_OP_WAITS, &before) != NDBT_OK) {
    return NDBT_FAILED;
  }
  if (restarter.insertErrorInAllNodes(8322) != 0) {
    g_err << "Failed to insert error 8322" << endl;
    return NDBT_FAILED;
  }

  int result = NDBT_OK;
  do {
    /* runLoadTable loads the rows with updates value 0 */
    HugoOperations locker(*tab);
    if (locker.startTransaction(pNdb) != 0 ||
        locker.pkReadRecord(pNdb, 0, 4, NdbOperation::LM_Exclusive) != 0 ||
        locker.execute_NoCommit(pNdb) != 0) {
      g_err << "Failed to lock rows 0..3" << endl;
      locker.closeTransaction(pNdb);
      result = NDBT_FAILED;
      break;
    }
    HugoOperations victim(*tab);
    int rc = -1;
    if (victim.startTransaction(pNdb) == 0 &&
        victim.pkUpdateRecord(pNdb, 0, 20, 7) == 0) {
      rc = victim.execute_Commit(pNdb);
    }
    victim.closeTransaction(pNdb);
    locker.closeTransaction(pNdb);
    if (rc != 266) {
      g_err << "Updates of locked rows: expected 266, got " << rc << endl;
      result = NDBT_FAILED;
      break;
    }
    if (checkRowsUpdates(pNdb, tab, 0, 20, 0) != NDBT_OK) {
      result = NDBT_FAILED;
      break;
    }

    HugoOperations failing(*tab);
    rc = -1;
    if (failing.startTransaction(pNdb) == 0 &&
        failing.pkInsertRecord(pNdb, 0, 1) == 0 &&
        failing.pkUpdateRecord(pNdb, 1, 20, 8) == 0) {
      rc = failing.execute_Commit(pNdb);
    }
    failing.closeTransaction(pNdb);
    if (rc != 630) {
      g_err << "Insert of an existing row: expected 630, got " << rc << endl;
      result = NDBT_FAILED;
      break;
    }
    if (checkRowsUpdates(pNdb, tab, 0, 21, 0) != NDBT_OK) {
      result = NDBT_FAILED;
      break;
    }

    HugoOperations ignoring(*tab);
    if (ignoring.startTransaction(pNdb) == 0 &&
        ignoring.pkInsertRecord(pNdb, 0, 1) == 0 &&
        ignoring.pkUpdateRecord(pNdb, 1, 20, 9) == 0) {
      /* The insert fails, checked below through the rows */
      (void)ignoring.execute_Commit(pNdb, AO_IgnoreError);
    }
    ignoring.closeTransaction(pNdb);
    if (checkRowsUpdates(pNdb, tab, 0, 1, 0) != NDBT_OK ||
        checkRowsUpdates(pNdb, tab, 1, 20, 9) != NDBT_OK) {
      g_err << "IgnoreError batch did not commit as expected" << endl;
      result = NDBT_FAILED;
      break;
    }
  } while (0);

  restarter.insertErrorInAllNodes(0);
  Uint64 after = 0;
  if (result == NDBT_OK &&
      readTcCounter(ctx, TC_PARALLEL_OP_WAITS, &after) != NDBT_OK) {
    result = NDBT_FAILED;
  }
  if (result == NDBT_OK && after <= before) {
    g_err << "No waits counted in PARALLEL_OP_WAITS with error insert 8322"
          << endl;
    result = NDBT_FAILED;
  }
  return result;
}

int runWatchdogSlowShutdown(NDBT_Context *ctx, NDBT_Step *step) {
  /* Steps
   * 1 Set low watchdog threshold
   * 2 Get error reporter to be slow during shutdown
   * 3 Trigger shutdown
   *
   * Expectation
   * - Shutdown triggered, but very slow
   * - Watchdog detects and also attempts shutdown
   * - No crash results, shutdown completes eventually
   */

  NdbRestarter restarter;

  /* Scenarios
   *  1 : Stall during error reporting after releasing lock
   *  2 : Stall during error reporting before releasing lock
   */
  for (int scenario = 1; scenario < 3; scenario++) {
    g_err << "Scenario " << scenario << endl;
    /* 1 Set low watchdog threshold */
    {
      const int dumpVals[] = {DumpStateOrd::CmvmiSetWatchdogInterval, 2000};
      CHECK((restarter.dumpStateAllNodes(dumpVals, 2) == NDBT_OK),
            "Failed to set watchdog thresh");
    }

    /* 2 Use error insert to get error reporter to be slow
     *   during shutdown
     */
    {
      int dumpVals[] = {DumpStateOrd::CmvmiSetErrorHandlingError, 0};
      dumpVals[1] = scenario;
      CHECK((restarter.dumpStateAllNodes(dumpVals, 2) == NDBT_OK),
            "Failed to set error handling mode");
    }

    /* 3 Trigger shutdown */
    const int nodeId = restarter.getNode(NdbRestarter::NS_RANDOM);
    g_err << "Injecting crash in node " << nodeId << endl;
    /* First request a 'NOSTART' restart on error insert */
    {
      const int dumpVals[] = {DumpStateOrd::CmvmiSetRestartOnErrorInsert, 1};
      CHECK((restarter.dumpStateOneNode(nodeId, dumpVals, 2) == NDBT_OK),
            "Failed to request error insert restart");
    }

    /* Next cause an error insert failure */
    CHECK((restarter.insertErrorInNode(nodeId, 9999) == NDBT_OK),
          "Failed to request node crash");

    /* Expect shutdown to be stalled, and shortly after, watchdog
     * to detect this and act
     */
    g_err << "Waiting for node " << nodeId << " to stop." << endl;
    CHECK((restarter.waitNodesNoStart(&nodeId, 1) == NDBT_OK),
          "Timeout waiting for node to stop");

    g_err << "Waiting for node " << nodeId << " to start." << endl;
    CHECK((restarter.startNodes(&nodeId, 1) == NDBT_OK),
          "Timeout waiting for node to start");

    CHECK((restarter.waitClusterStarted() == NDBT_OK),
          "Timeout waiting for cluster to start");
  }

  g_err << "Success" << endl;
  return NDBT_OK;
}

int runWatchdogSlowShutdownCleanup(NDBT_Context *ctx, NDBT_Step *step) {
  NdbRestarter restarter;

  g_err << "Cleaning up" << endl;

  /* Cleanup special measures */
  {
    const int dumpVals[] = {DumpStateOrd::CmvmiSetWatchdogInterval};
    if (restarter.dumpStateAllNodes(dumpVals, 1) != NDBT_OK) {
      g_err << "Failed to clear interval" << endl;
      return NDBT_FAILED;
    }
  }
  {
    const int dumpVals[] = {DumpStateOrd::CmvmiSetErrorHandlingError};
    if (restarter.dumpStateAllNodes(dumpVals, 1) != NDBT_OK) {
      g_err << "Failed to clear error handlng" << endl;
      return NDBT_FAILED;
    }
  }

  return NDBT_OK;
}

int runApiDetectNoFirstHeartbeat(NDBT_Context *ctx, NDBT_Step *step) {
  /* Steps
   * 1 Stop a random data node from witch link to API node will be blocked
   * 2 Connect new API Node
   * 3 Block data node for sending signals to API node
   * 4 Start data node
   *
   * Expectation
   * - API node disconnected after 60 secs timeout
   */

  NdbRestarter restarter;

  const int nodeId = restarter.getNode(NdbRestarter::NS_RANDOM);
  g_err << "Stop target Data Node." << endl;
  if (restarter.restartOneDbNode(nodeId,
                                 /** initial */ false,
                                 /** nostart */ true,
                                 /** abort   */ true)) {
    return NDBT_FAILED;
  }

  if (restarter.waitNodesNoStart(&nodeId, 1)) return NDBT_FAILED;

  g_err << "Connect new API Node." << endl;
  Ndb_cluster_connection *cluster_connection = new Ndb_cluster_connection();
  cluster_connection->configure_tls(opt_tls_search_path, opt_mgm_tls);
  if (cluster_connection->connect() != 0) {
    g_err << "ERROR: connect failure." << endl;
    return NDBT_FAILED;
  }

  Ndb *ndb = new Ndb(cluster_connection, "TEST_DB");
  if (ndb->init() != 0) {
    g_err << "ERROR: Ndb::init failure." << endl;
    return NDBT_FAILED;
  }
  if (ndb->waitUntilReady(30) != 0) {
    g_err << "ERROR: Ndb::waitUntilReady timeout." << endl;
    return NDBT_FAILED;
  }

  const int apiNodeId = ndb->getNodeId();
  g_err << "Blocking node " << nodeId << " for sending signals to API node "
        << apiNodeId << "." << endl;
  const int dumpCodeBlockSend[] = {9988, apiNodeId};
  const int dumpCodeUnblockSend[] = {9989, apiNodeId};
  if (restarter.dumpStateOneNode(nodeId, dumpCodeBlockSend, 2)) {
    g_err << "Dump state failed." << endl;
    return NDBT_FAILED;
  }

  g_err << "Start target Data Node." << endl;
  if (restarter.startNodes(&nodeId, 1) != 0) {
    g_err << "Wait node start failed" << endl;
    CHECK(
        (restarter.dumpStateOneNode(nodeId, dumpCodeUnblockSend, 2)) == NDBT_OK,
        "Dump state failed.")
    return NDBT_FAILED;
  }

  if (restarter.waitClusterStarted() != 0) {
    g_err << "ERROR: Cluster failed to start" << endl;
    CHECK(
        (restarter.dumpStateOneNode(nodeId, dumpCodeUnblockSend, 2)) == NDBT_OK,
        "Dump state failed.")
    return NDBT_FAILED;
  }

  struct ndb_logevent event;
  int filter[] = {15, NDB_MGM_EVENT_CATEGORY_CONNECTION, 0};
  NdbLogEventHandle handle =
      ndb_mgm_create_logevent_handle(restarter.handle, filter);

  Uint32 timeout = 65000;
  while (ndb_logevent_get_next(handle, &event, 1) >= 0 &&
         event.type != NDB_LE_Disconnected && timeout > 0) {
    timeout--;
  }
  ndb_mgm_destroy_logevent_handle(&handle);

  g_err << "Cleaning up" << endl;
  // disconnect api node
  delete ndb;
  delete cluster_connection;

  CHECK((restarter.dumpStateOneNode(nodeId, dumpCodeUnblockSend, 2)) == NDBT_OK,
        "Dump state failed.")

  if (timeout == 0) {
    g_err << "Timeout waiting for node " << nodeId << " to disconnect." << endl;
    return NDBT_FAILED;
  }
  if (event.NODE_FAILREP.failed_node != static_cast<Uint32>(apiNodeId)) {
    g_err << "Node " << event.NODE_FAILREP.failed_node << " disconnect "
          << "Expected node to disconnect is " << apiNodeId << "." << endl;
    return NDBT_FAILED;
  }
  return NDBT_OK;
}

/**
 * LCPFragWatchdog (LCPFSW) monitors LCP progress and stops the DB node if no
 * progress is made for a max lag, initialized by the config
 * variable DB_LCP_SCAN_WATCHDOG_LIMIT = 60000 ms.  However this is
 * relaxed in one phase of the LCP (LCP_WAIT_END_LCP) to allow for the
 * worst case GCP completion, as the LCP requires a GCP to complete,
 * and that may take more time than the configured LCP 'stall'
 * limit. Max time a GCP is allowed to complete (gcp_stop_timer)
 * depending primarily on the number of nodes in the cluster at any
 * time, and is recalculated when nodes leave or join.
 *
 * The test case tests whether the lcp watchdog limit reflects the
 * newly calculated values in the following cases :
 * - 1) after all configured nodes joined initially
 * - 2) one node leves while the system is running
 * - 3) the node left in 2) rejoins.

 * The test case runs the following steps after the above 3 scenarios :
 *
 * - delays GCP_SAVEREQ by error insertion (EI) to stall GCP.  This
 *   tests the behaviour of the LCPFSWs when GCP is stalled for longer
 *   than the configured LCPFSW limit.  One sub-case of that is where
 *   the GCP is stalled for an LCP which was running prior to a node
 *   completing its start.
 *
 * - waits for 3*lcp_max_lag, which is a little longer than the expected
 *   LCP max lag.
 *
 * - clears EI and sleeps for 'clear_error_insert_seconds' to allow
 *   the delayed GCP and LCP to complete.
 *
 * The test will fail if the calculated values is not applied to newer LCPs.
 * Checked manually whether the newly calculated values in all 3 scenarios
 * are applied.
 */
int runDelayGCP_SAVEREQ(NDBT_Context *ctx, NDBT_Step *step) {
  NdbRestarter restarter;
  Uint32 db_node_count = restarter.getNumDbNodes();

  if (db_node_count == 2) {
    /**
     * With just 2 nodes, in the node stopped case the survivor
     * is Master and so the non-Master timer-change code is
     * not exercised.
     */
    g_err << "Number of db nodes found " << db_node_count
          << ".  The test gives better coverage with 3 or more nodes." << endl;
  }

  int result = NDBT_OK;
  unsigned int timeout = 240;  // To suite many node/replica tests
  const int victim = restarter.getNode(NdbRestarter::NS_RANDOM);
  const Uint32 lcp_max_lag = ctx->getProperty("MaxLcpLag", Uint32(60));
  const Uint32 clear_error_insert_seconds = 60;

  for (int scenario = 1; scenario < 4; scenario++) {
    switch (scenario) {
      case 1:
        g_err << "Scenario 1 : block GCP, check no LCP stall" << endl;
        break;
      case 2:
        g_err << "Scenario 2 : Stop node, block GCP, check no LCP stall"
              << endl;
        g_err << "Stopping node : " << victim << endl;
        CHECK2(restarter.restartOneDbNode(victim, true, /* initial */
                                          true,         /* nostart  */
                                          false,        /* abort */
                                          false /* force */) == 0);
        g_err << "Waiting until node " << victim << " stops" << endl;
        restarter.waitNodesNoStart(&victim, 1, timeout);
        break;
      case 3:
        g_err << "Scenario 3 : Start node, block GCP, check no LCP stall"
              << endl;
        g_err << "Starting node " << victim << endl;
        CHECK2(restarter.startNodes(&victim, 1) == 0);
        CHECK2(restarter.waitClusterStarted(timeout) == 0);
        break;
      default:
        abort();
    }

    g_err << "Inserting err delaying GCP_SAVEREQ" << endl;
    CHECK2(restarter.insertErrorInAllNodes(7237) == 0);

    g_err << "Sleeping for 3 * MaxLcpLag = " << 3 * lcp_max_lag << " seconds."
          << endl;
    NdbSleep_SecSleep(3 * lcp_max_lag);

    // Remove the error insertion and let the GCP and LCP to finish
    CHECK2(restarter.insertErrorInAllNodes(0) == 0);

    g_err << "Sleeping for " << clear_error_insert_seconds
          << "s to allow GCP and LCP to resume." << endl;
    NdbSleep_SecSleep(clear_error_insert_seconds);
  }

  ctx->stopTest();
  return result;
}

/* Basic callback data + function */
struct CallbackData {
  int ready;
  int result;
};

void asyncCallbackFn(int res, NdbTransaction *pCon, void *data) {
  CallbackData *cbd = (CallbackData *)data;

  if (res) {
    cbd->result = pCon->getNdbError().code;
    ndbout_c("%p:asyncCallbackFn, res != 0, error: %d",
      pCon, cbd->result);
  } else {
    cbd->result = 0;
    ndbout_c("%p:asyncCallbackFn, res == 0, error: %d",
      pCon, pCon->getNdbError().code);
  }

  /* todo : sync */
  cbd->ready = 1;
}

int runTestStallTimeout(NDBT_Context *ctx, NDBT_Step *step) {
  /**
   * Testing for fix of bug#22602898
   *   NDB : CURIOUS STATE OF TC COMMIT_SENT / COMPLETE_SENT TIMEOUT HANDLING
   *
   * This fix removed the 'switch to serial commit/complete
   * protocol due to transaction timeout behaviour.
   * This is done as the serial commit/complete protocol further
   * slows the system when a timeout is detected.
   *
   * This means that if we stall the normal parallel commit/complete
   * signal handlers then commit/complete is stalled indefinitely,
   * whereas before it would switch protocol and complete.
   *
   * This behavioural change is tested here.
   */
  Ndb *pNdb = GETNDB(step);
  NdbRestarter restarter;

  struct TestCase {
    const char *type;
    NdbTransaction::ExecType execType;
    int errorCode;
    bool execOk;
  };

  TestCase testcases[] = {
      {
          "Stall in commit",                   /* LQH execCOMMIT()    */
          NdbTransaction::Commit, 5110, false, /* Commit stall blocks API ack */
      },
      {
          "Stall in complete",               /* LQH execCOMPLETE()  */
          NdbTransaction::Commit, 5111, true /* Complete stall does not block
                                              * API ack (ReadPrimary) */
      }};

  for (int stallPoint = 0; stallPoint < 2; stallPoint++) {
    HugoOperations hugoOps(*ctx->getTab());
    TestCase &test = testcases[stallPoint];

    ndbout_c("- *** Case : %s ***", test.type);

    /* Prepare some update operations on a number of rows */
    const Uint32 numUpdates = 10;
    CHECK(hugoOps.startTransaction(pNdb) == 0, "Start transaction failed");
    CHECK(hugoOps.pkUpdateRecord(pNdb, 1, numUpdates) == 0,
          "Define Updates failed");
    CHECK(hugoOps.execute_NoCommit(pNdb) == 0, "Execute NoCommit failed");

    int errorCode = test.errorCode;
    ndbout_c("  - Inserting error %u on all data nodes", errorCode);
    CHECK(restarter.insertErrorInAllNodes(errorCode) == 0,
          "Error insert failed");

    ndbout_c("  - Sending commit with async api");

    NdbTransaction *trans = hugoOps.getTransaction();
    CallbackData cbd;
    cbd.ready = 0;
    cbd.result = 0;

    trans->executeAsynchPrepare(test.execType, asyncCallbackFn, &cbd);
    pNdb->sendPreparedTransactions();

    CHECK(trans->getNdbError().code == 0, "Async send failed");

    const int waitTime = 8;
    ndbout_c("  - Waiting for up to %u seconds for result, trans: %p",
      waitTime, trans);

    for (int i = 0; i < waitTime; i++) {
      pNdb->pollNdb(1000);

      if (cbd.ready) {
        ndbout_c("Response after %u seconds", i);
        break;
      }
    }

    if (cbd.ready != test.execOk) {
      /* Mismatch with expectations */
      ndbout_c("cbd.ready : %u  test.execOk : %u, failed.", cbd.ready,
               test.execOk);
      /* Clear error insert and wait for cleanup */
      restarter.insertErrorInAllNodes(0);
      pNdb->pollNdb(20000);
      return NDBT_FAILED;
    }

    if (cbd.ready) {
      ndbout_c("  - Got a result : OK");
    } else {
      ndbout_c("  - No result after %u seconds : OK", waitTime);
    }

    ndbout_c(
        "  - Check that we cannot perform a further update on the same rows");
    {
      HugoOperations hugoOps2(*ctx->getTab());

      /* Prepare an update on the same rows from a different transaction */
      CHECK(hugoOps2.startTransaction(pNdb) == 0, "Start transaction failed");
      CHECK(hugoOps2.pkUpdateRecord(pNdb, 1, numUpdates) == 0,
            "Define updates failed");

      NdbTransaction *trans2 = hugoOps2.getTransaction();
      CallbackData cbd2;
      cbd2.ready = 0;
      cbd2.result = 0;

      /* This will block as the first transaction has not
       * managed to commit/complete, and row locks
       * are still held
       */
      trans2->executeAsynchPrepare(NdbTransaction::Commit, asyncCallbackFn,
                                   &cbd2);
      pNdb->sendPreparedTransactions();

      CHECK(trans2->getNdbError().code == 0, "Async send2 failed");

      ndbout_c("    - Waiting for up to %u seconds for result, trans2: %p",
        waitTime, trans2);

      /* For commit + complete blocking, update will fail
       * after TDDT.
       */
      for (int i = 0; i < waitTime; i++) {
        pNdb->pollNdb(1000);

        if (cbd2.ready) {
          /* Commit + Complete stalls */
          break;
        }
      }

      ndbout_c("    - Removing error insert");
      restarter.insertErrorInAllNodes(0);

      if (!cbd2.ready) {
        const int FurtherDelay = 5;
        ndbout_c("    - Waited for %us with no result on second update",
                 waitTime);
        ndbout_c("    - Waiting for a further %us with no stall", FurtherDelay);
        for (int i = 0; i < FurtherDelay; i++) {
          pNdb->pollNdb(1000);

          if (cbd2.ready) break;
        }

        if (!cbd2.ready) {
          ndbout_c("No result at all - failed.");
          pNdb->pollNdb(20000);
          return NDBT_FAILED;
        }
      }
      ndbout_c("    - Received response on second update");

      ndbout_c("    - Checking that second update received timeout");

      if (trans2->getNdbError().code != 266) {
        ndbout_c("Error, expected 266, but got %u %s",
                 trans2->getNdbError().code, trans2->getNdbError().message);
        return NDBT_FAILED;
      }

      CHECK(hugoOps2.closeTransaction(pNdb) == 0,
            "Failed to close transaction");
    }

    ndbout_c("  - Waiting for result of first request");
    const int FurtherDelay = 2;
    pNdb->pollNdb(FurtherDelay * 1000);

    if (!cbd.ready) {
      ndbout_c("No result on first request after %u seconds, failed",
               waitTime + FurtherDelay);
      pNdb->pollNdb(20000);
      return NDBT_FAILED;
    }

    ndbout_c("  - Original request result : %u", cbd.result);
    CHECK(cbd.result == 0, "Transaction failed");
  }

  return NDBT_OK;
}

int runTestStallTimeoutAndNF(NDBT_Context *ctx, NDBT_Step *step) {
  /**
   * Testing for fix of bug#22602898
   *   NDB : CURIOUS STATE OF TC COMMIT_SENT / COMPLETE_SENT TIMEOUT HANDLING
   *
   * This fix removed the 'switch to serial commit/complete
   * protocol due to transaction timeout behaviour.
   * This is done as the serial commit/complete protocol further
   * slows the system when a timeout is detected.
   *
   * However we still need the serial commit/complete protocol to
   * handle node failures :
   *  - Failure of participant
   *    Surviving TC will switch protocol to commit/complete
   *    the transaction remains
   *  - Failure of TC
   *    Master TC will gather transaction state, then commit/complete
   *    the remains using a different (non stalled) protocol
   */
  Ndb *pNdb = GETNDB(step);
  NdbRestarter restarter;

  struct TestCase {
    const char *type;
    NdbTransaction::ExecType execType;
    int errorCode;
  };

  TestCase testcases[] = {{
                              "Stall in commit",
                              NdbTransaction::Commit,
                              5110,
                          },
                          {
                              "Stall in complete",
                              NdbTransaction::Commit,
                              5111,
                          }};

  const char *failTypes[] = {"Participant failure", "TC failure"};

  for (int failType = 0; failType < 2; failType++) {
    ndbout_c("Scenario : %s", failTypes[failType]);

    for (int stallPoint = 0; stallPoint < 2; stallPoint++) {
      TestCase &test = testcases[stallPoint];

      ndbout_c("  Stall case : %s", test.type);

      HugoOperations hugoOps(*ctx->getTab());

      /* Prepare a single update operation on a row,
       * in a single transaction hinted for the row
       */
      int rowNum = ndb_rand() % ctx->getNumRecords();

      ndbout_c("   - Preparing update on row %u", rowNum);

      CHECK(hugoOps.startTransaction(pNdb, rowNum) == 0,
            "Start transaction failed");
      CHECK(hugoOps.pkUpdateRecord(pNdb, rowNum, 1) == 0,
            "Define Update failed");
      CHECK(hugoOps.execute_NoCommit(pNdb) == 0, "Execute NoCommit failed");

      NdbTransaction *trans = hugoOps.getTransaction();
      int primaryNodeId = trans->getConnectedNodeId();
      int participantNodeId =
          restarter.getRandomNodeSameNodeGroup(primaryNodeId, ndb_rand());

      ndbout_c("   - Performing error insert on primary node %u",
               primaryNodeId);
      CHECK(restarter.insertErrorInNode(primaryNodeId, test.errorCode) == 0,
            "Failed to insertError");

      ndbout_c("   - Executing commit/abort");
      CallbackData cbd;
      cbd.ready = 0;
      cbd.result = 0;

      trans->executeAsynchPrepare(test.execType, asyncCallbackFn, &cbd);
      pNdb->sendPreparedTransactions();

      CHECK(trans->getNdbError().code == 0, "Async send failed");

      const int waitTime = 5;
      for (int i = 0; i < waitTime; i++) {
        pNdb->pollNdb(1000);

        if (cbd.ready) {
          ndbout_c("     Result ready : %u", trans->getNdbError().code);
          break;
        }
      }
      if (!cbd.ready) {
        ndbout_c("     No result yet");
      }

      /* Transaction stalled now */

      /* Next, restart a node */
      /* For participant failure, restart non-TC node which should be
       * backup -> TC knows trans outcome so will handle.
       * For TC failure, restart TC node which will be taken over
       * by master.  As backup was not stalled, it knows outcome
       */
      int nodeToRestart = (failType == 0) ? participantNodeId : primaryNodeId;

      ndbout_c("   - Transaction stalled, now restarting node %u",
               nodeToRestart);

      CHECK(restarter.restartOneDbNode(nodeToRestart, false, false,
                                       true, /* abort */
                                       false) == 0,
            "Failed node restart");

      CHECK(restarter.waitNodesStarted(&nodeToRestart, 1) == 0,
            "Failed waiting for node to recover");

      ndbout_c("   - Restart complete, now checking trans result");

      // Now, wait for result to materialise and
      // check it

      for (int i = 0; i < waitTime; i++) {
        pNdb->pollNdb(1000);

        if (cbd.ready) {
          break;
        }
      }

      if (!cbd.ready) {
        ndbout_c("Failed to get any result");
        restarter.insertErrorInAllNodes(0);
        return NDBT_FAILED;
      }

      if (trans->getNdbError().code != 0) {
        ndbout_c("Got unexpected failure code : %u : %s",
                 trans->getNdbError().code, trans->getNdbError().message);
        return NDBT_FAILED;
      }

      NdbTransaction::CommitStatusType cst = trans->commitStatus();

      if (cst != NdbTransaction::Committed) {
        ndbout_c("ERROR : Bad commitstatus.  Expected %u, got %u",
                 NdbTransaction::Committed, cst);
        restarter.insertErrorInAllNodes(0);
        return NDBT_FAILED;
      }

      ndbout_c("   - Result ok, clearing error insert");

      restarter.insertErrorInAllNodes(0);
    } /* stallpoint */
  }   /* failType */

  return NDBT_OK;
}

int runLargeLockingReads(NDBT_Context *ctx, NDBT_Step *step) {
  int result = NDBT_OK;
  int readsize = MIN(100, ctx->getNumRecords());
  int i = 0;
  HugoTransactions hugoTrans(*ctx->getTab());
  while (ctx->isTestStopped() == false) {
    g_info << i << ": ";
    if (hugoTrans.pkReadRecords(GETNDB(step), readsize, readsize,
                                NdbOperation::LM_Read) != 0) {
      return NDBT_FAILED;
    }
    i++;
  }
  return result;
}

int runRestartsWithSlowCommitComplete(NDBT_Context *ctx, NDBT_Step *step) {
  int result = NDBT_OK;
  NdbRestarter restarter;
  const int numRestarts = 4;

  if (restarter.getNumDbNodes() < 2) {
    g_err << "Too few nodes" << endl;
    ctx->stopTest();
    return NDBT_SKIPPED;
  }

  for (int i = 0; i < numRestarts && !ctx->isTestStopped(); i++) {
    int errorCode = 8123;  // Slow commit and complete sending at TC
    ndbout << "Injecting error " << errorCode << " for slow commits + completes"
           << endl;
    restarter.insertErrorInAllNodes(errorCode);

    /* Give some time for things to get stuck in slowness */
    NdbSleep_MilliSleep(1000);

    const int id = restarter.getNode(NdbRestarter::NS_RANDOM);
    ndbout << "Restart node " << id << endl;

    if (restarter.restartOneDbNode(id, false, true, true) != 0) {
      g_err << "Failed to restart Db node" << endl;
      result = NDBT_FAILED;
      break;
    }

    if (restarter.waitNodesNoStart(&id, 1)) {
      g_err << "Failed to waitNodesNoStart" << endl;
      result = NDBT_FAILED;
      break;
    }

    restarter.insertErrorInAllNodes(0);

    if (restarter.startNodes(&id, 1)) {
      g_err << "Failed to start node" << endl;
      result = NDBT_FAILED;
      break;
    }

    if (restarter.waitClusterStarted() != 0) {
      g_err << "Cluster failed to start" << endl;
      result = NDBT_FAILED;
      break;
    }

    /* Ensure connected */
    if (GETNDB(step)->get_ndb_cluster_connection().wait_until_ready(30, 30) !=
        0) {
      g_err << "Timeout waiting for NdbApi reconnect" << endl;
      result = NDBT_FAILED;
      break;
    }
  }

  restarter.insertErrorInAllNodes(0);
  ctx->stopTest();

  return result;
}

static constexpr Uint32 MAX_EXTRA_CONNECTIONS = ABS_MAX_NODES;
static Uint32 g_numExtraConnections = 0;
static Ndb_cluster_connection *g_extraConnections[MAX_EXTRA_CONNECTIONS];

int runSetupExtraConnections(NDBT_Context *ctx, NDBT_Step *step) {
  const Uint32 extraConnections =
      ctx->getProperty("ExtraConnections", Uint32(0));
  assert(g_numExtraConnections == 0);
  if (extraConnections > MAX_EXTRA_CONNECTIONS) {
    g_err << "Too many extra connections requested " << extraConnections
          << endl;
    return NDBT_FAILED;
  }

  g_err << "Setting up " << extraConnections << " extra connections." << endl;

  for (Uint32 c = 0; c < extraConnections; c++) {
    Ndb_cluster_connection *ncc = new Ndb_cluster_connection();
    ncc->configure_tls(opt_tls_search_path, opt_mgm_tls);
    if (ncc->connect() != 0) {
      g_err << "ERROR : connect failure." << endl;
      return NDBT_FAILED;
    }
    g_err << "Connection " << c << " node id " << ncc->node_id() << endl;

    g_extraConnections[c] = ncc;
    g_numExtraConnections++;
  }

  return NDBT_OK;
}

int applyDumpCodes(const char *codeGroupsString) {
  NdbRestarter restarter;

  /* Format is Code 1 [Code 2]*[, Code 1 [Code 2]*]* */

  g_err << "Applying dump codes " << codeGroupsString << endl;
  Vector<BaseString> codeGroups;
  {
    BaseString list(codeGroupsString);
    list.split(codeGroups, ",");
  }

  for (Uint32 g = 0; g < codeGroups.size(); g++) {
    Vector<BaseString> codes;
    codeGroups[g].split(codes, " ");
    constexpr int maxCodes = 25;
    int codeNums[maxCodes];
    const int numCodes = codes.size();

    if (numCodes > maxCodes) {
      g_err << "Too many codes " << numCodes << endl;
      return NDBT_FAILED;
    }

    for (int c = 0; c < numCodes; c++) {
      codeNums[c] = atoi(codes[c].c_str());
    }

    g_err << "  Injecting code group " << codeGroups[g].c_str()
          << " in all nodes " << endl;

    if (restarter.dumpStateAllNodes(codeNums, numCodes) != NDBT_OK) {
      g_err << "Failed to dump codeGroup " << codeGroups[g].c_str() << endl;
      return NDBT_FAILED;
    }
  }

  return NDBT_OK;
}

int runClearExtraConnections(NDBT_Context *ctx, NDBT_Step *step) {
  g_err << "Clearing away " << g_numExtraConnections << " extra connections"
        << endl;
  for (Uint32 c = 0; c < g_numExtraConnections; c++) {
    Ndb_cluster_connection *ncc = g_extraConnections[c];
    delete ncc;

    g_extraConnections[c] = nullptr;
  }

  g_numExtraConnections = 0;
  return NDBT_OK;
}

int runDumpSetup(NDBT_Context *ctx, NDBT_Step *step) {
  const char *dumpSetupList = ctx->getProperty("DumpSetup", "");
  if (strcmp(dumpSetupList, "") == 0) {
    return NDBT_OK;
  }

  return applyDumpCodes(dumpSetupList);
}

int runDumpClear(NDBT_Context *ctx, NDBT_Step *step) {
  const char *dumpClearList = ctx->getProperty("DumpClear", "");
  if (strcmp(dumpClearList, "") == 0) {
    return NDBT_OK;
  }

  return applyDumpCodes(dumpClearList);
}

int runSetupErrorInjections(NDBT_Context *ctx, NDBT_Step *step) {
  const char *errorList = ctx->getProperty("ErrorInjections", "");
  if (strcmp(errorList, "") == 0) {
    return NDBT_OK;
  }
  NdbRestarter restarter;

  Uint32 errorInjectionNode = ctx->getProperty("ErrorInjectionNode", Uint32(0));
  g_err << "Error list : " << errorList << endl;
  if (errorInjectionNode) {
    /* 0 == ALL
     * 1..n == specific node
     * ~Uint32(0) == choose one
     */
    if (errorInjectionNode == ~Uint32(0)) {
      errorInjectionNode = restarter.getNode(NdbRestarter::NS_RANDOM);
    }
    g_err << "Error node : " << errorInjectionNode << endl;
  }

  Vector<BaseString> codes;
  {
    BaseString list(errorList);
    list.split(codes, ",");
  }

  for (Uint32 i = 0; i < codes.size(); i++) {
    const int code = atoi(codes[i].c_str());
    if (errorInjectionNode) {
      g_err << "  Injecting code " << code << " in node " << errorInjectionNode
            << endl;
      if (restarter.insertErrorInNode(errorInjectionNode, code) != NDBT_OK) {
        g_err << "Failed to inject error " << code << " in node "
              << errorInjectionNode << endl;
        return NDBT_FAILED;
      }
    } else {
      g_err << "  Injecting code " << code << " in all nodes" << endl;
      if (restarter.insertErrorInAllNodes(code) != NDBT_OK) {
        g_err << "Failed to inject error " << code << endl;
        return NDBT_FAILED;
      }
    }
  }

  return NDBT_OK;
}

int runClearErrorInjections(NDBT_Context *ctx, NDBT_Step *step) {
  NdbRestarter restarter;

  restarter.insertErrorInAllNodes(0);
  return NDBT_OK;
}

int runFailExtraConnections(NDBT_Context *ctx, NDBT_Step *step) {
  const Uint32 connectFailIterations =
      ctx->getProperty("ConnectionFailIterations", Uint32(10));
  const Uint32 connectFailDelaySecs =
      ctx->getProperty("ConnectionFailDelaySecs", Uint32(10));
  const bool connectFailWaitReconnect =
      (ctx->getProperty("ConnectionFailWaitReconnect", Uint32(0)) != 0);

  g_err << "runFailExtraConnections : Extra connections "
        << g_numExtraConnections << " iterations " << connectFailIterations
        << " delay secs " << connectFailDelaySecs << " wait reconnect "
        << connectFailWaitReconnect << endl;

  if (g_numExtraConnections == 0) {
    g_err << "No extra connections - nothing to do" << endl;
    ctx->stopTest();
    return NDBT_OK;
  }

  NdbRestarter restarter;

  /* Get list of data nodes */
  const int numDataNodes = restarter.getNumDbNodes();
  int dataNodes[ABS_MAX_NDB_NODES];
  for (int i = 0; i < numDataNodes; i++) {
    dataNodes[i] = restarter.getDbNodeId(i);
  }

  Ndb_cluster_connection *failSet[MAX_EXTRA_CONNECTIONS];
  for (Uint32 c = 0; c < g_numExtraConnections; c++) {
    failSet[c] = g_extraConnections[c];
  }

  int dumpCodes[] = {900, 0};

  NdbSleep_SecSleep(connectFailDelaySecs);

  for (Uint32 i = 0; i < connectFailIterations; i++) {
    if (ctx->isTestStopped()) {
      g_err << "Test stopped by another step" << endl;
      break;
    }

    /* Rotate set of apis left */
    Ndb_cluster_connection *prev = failSet[0];
    for (Uint32 c = g_numExtraConnections; c > 0; c--) {
      Ndb_cluster_connection *curr = failSet[c - 1];
      failSet[c - 1] = prev;
      prev = curr;
    }

    const Uint32 concurrentFailures = 1 + (i % g_numExtraConnections);

    for (Uint32 f = 0; f < concurrentFailures; f++) {
      const int nodeId = failSet[f]->node_id();
      g_err << "Failing node " << f + 1 << "/" << concurrentFailures
            << " nodeid : " << nodeId << endl;
      dumpCodes[1] = nodeId;
      /* Todo : Consider dumping in just one data node, allowing to propagate */
      restarter.dumpStateAllNodes(dumpCodes, 2);
    }

    NdbSleep_SecSleep(connectFailDelaySecs);

    if (connectFailWaitReconnect) {
      for (Uint32 f = 0; f < concurrentFailures; f++) {
        const int nodeId = failSet[f]->node_id();

        g_err << "Waiting for Api node id " << nodeId
              << " to report connected to " << numDataNodes << " data nodes."
              << endl;
        if (failSet[f]->wait_until_ready(dataNodes, numDataNodes, 120) !=
            numDataNodes) {
          g_err << "Timed out waiting for api node " << nodeId << " to connect."
                << endl;
          ctx->stopTest();
          return NDBT_FAILED;
        }
        g_err << "  Api node id " << nodeId << " now connected to "
              << numDataNodes << " data nodes" << endl;
      }
    }
  }

  g_err << "All Api failures generated, stopping test" << endl;
  ctx->stopTest();

  return NDBT_OK;
}

int runMixedLoadExtra(NDBT_Context *ctx, NDBT_Step *step) {
  /* One thread running transactions towards a cluster
   * across the main and extra cluster connections.
   * Cluster connections may fail and recover during
   * execution
   */
  const Uint32 totalSteps = step->getStepTypeCount();
  const Uint32 stepNo = step->getStepTypeNo();

  int api_node_id = 0;
  Ndb_cluster_connection *ncc = nullptr;
  {
    Ndb *pMainNdb = GETNDB(step);
    Uint32 connectionNo = stepNo % (1 + g_numExtraConnections);

    if (connectionNo == 0) {
      ncc = &pMainNdb->get_ndb_cluster_connection();
    } else {
      ncc = g_extraConnections[connectionNo - 1];
    }

    api_node_id = ncc->node_id();

    g_err << "runMixedLoadExtra step " << stepNo << "/" << totalSteps
          << " using connection " << connectionNo << " (api id " << api_node_id
          << ")" << endl;
  }

  /* Setup an Ndb object using the connection */
  Ndb *pNdb = new Ndb(ncc, "TEST_DB");
  if (pNdb->init() != 0) {
    g_err << "Error initialising Ndb connection : " << pNdb->getNdbError()
          << endl;
    delete pNdb;
    return NDBT_FAILED;
  }

  if (pNdb->waitUntilReady(30) != 0) {
    g_err << "Error waiting until ready in step " << stepNo << endl;
    delete pNdb;
    return NDBT_FAILED;
  }

  HugoTransactions hugoTrans(
      *ctx->getTab()); /* Cheat using main connection dict */
  /* Have hugoTrans instances across step threads avoid each other */
  hugoTrans.setThrInfo(totalSteps, stepNo);
  int records = ctx->getNumRecords();
  int batch = 10;

  Uint32 loopCount = 0;
  while (!ctx->isTestStopped()) {
    int ret = hugoTrans.pkUpdateRecords(pNdb, records, batch);
    if (ret != 0) {
      g_err << "Step " << stepNo << " running updates as api node "
            << api_node_id << " got hugoTrans error " << hugoTrans.getNdbError()
            << endl;
      g_err << "Ignoring." << endl;
    }

    ret = hugoTrans.scanReadRecords(pNdb, records, 10, /* abortPct */
                                    0, NdbOperation::LM_CommittedRead);
    if (ret != 0) {
      g_err << "Step " << stepNo << " running scan as api node " << api_node_id
            << " got hugoTrans error " << hugoTrans.getNdbError() << endl;
      g_err << "Ignoring." << endl;
    }

    if ((++loopCount % 10) == 0) {
      g_err << "Step " << stepNo << " on api node " << api_node_id
            << " completed " << loopCount << " iterations." << endl;
    }
  }

  delete pNdb;

  return NDBT_OK;
}

/**
 * Wait for a crashed node to come back to the started state, regardless of
 * whether its angel brings it back in nostart mode (it is then started
 * explicitly) or performs a full automatic restart.
 */
static int waitNodeBackToStarted(NdbRestarter &res, int node,
                                 int timeoutSec) {
  for (int elapsed = 0; elapsed < timeoutSec; elapsed++) {
    const int status = res.getNodeStatus(node);
    if (status == NDB_MGM_NODE_STATUS_STARTED) {
      return 0;
    }
    if (status == NDB_MGM_NODE_STATUS_NOT_STARTED) {
      if (res.startNodes(&node, 1) != 0) {
        g_err << "startNodes(" << node << ") failed, retrying" << endl;
      }
    }
    NdbSleep_SecSleep(1);
  }
  g_err << "Node " << node << " did not return to started state within "
        << timeoutSec << " seconds" << endl;
  return -1;
}

/**
 * Reproduce the DBDIH m_NF_COMPLETE_REP leak: a node that dies while it is
 * starting can never re-allocate its node id (error 1703) if any node that
 * owed an NF_COMPLETEREP for its death dies before reporting it.
 *
 * Interleaving (all steps deterministic through error inserts armed
 * before F starts - error inserts sent to a node that is already inside
 * its early start phases are not delivered promptly):
 * 1. Node F is stopped, armed with error insert 7121 (crash on receiving
 *    START_PERMCONF) and started again.
 * 2. Witness W (other node group) is armed with error insert 1006:
 *    crash when NODE_FAILREP is received, at the entry of
 *    Ndbcntr::execNODE_FAILREP, before the report reaches DBDIH.
 * 3. F crashes at START_PERMCONF: the master grants start permission only
 *    after every alive node acknowledged START_INFOREQ, and DIH inclusion
 *    (which would make F ALIVE) comes much later - so F dies while it is
 *    STARTING, not ALIVE, in DIH on every survivor. The survivors run the
 *    "node not even started" branch of failedNodeSynchHandling: F is
 *    marked DEAD but its m_NF_COMPLETE_REP mask was already armed with
 *    all then-alive nodes.
 * 4. W crashes while processing F's NODE_FAILREP, before broadcasting its
 *    NF_COMPLETEREP for F. W's bit in F's mask stays set on every
 *    survivor: DBDIH never sends NDB_FAILCONF, QMGR keeps failState
 *    WAITING_FOR_NDB_FAILCONF and refuses F's node id with error 1703.
 *
 * On a broken build F's fresh process can never re-allocate its node id.
 * On a fixed build the failure handling of W itself rescues F's record,
 * and F rejoins within seconds.
 */
int runNodeFailLeakDuringNodeStart(NDBT_Context *ctx, NDBT_Step *step) {
  NdbRestarter res;
  if (res.getNumDbNodes() < 4 || res.getNumNodeGroups() < 2 ||
      res.getNumReplicas() < 2) {
    g_err << "[SKIPPED] Test needs at least 4 data nodes in at least 2"
          << " node groups with at least 2 replicas" << endl;
    return NDBT_SKIPPED;
  }

  /* Keep the master out of the crash roles to avoid takeover noise */
  const int master = res.getMasterNodeId();
  const int nodeF = res.getRandomNotMasterNodeId(rand());
  int nodeW = -1;
  for (int i = 0; i < 50; i++) {
    nodeW = res.getRandomNodeOtherNodeGroup(nodeF, rand());
    if (nodeW != -1 && nodeW != master) break;
  }
  CHECK(nodeF != -1 && nodeW != -1 && nodeW != master,
        "Failed to select test nodes");
  ndbout_c("F (dies while starting) = %d, W (witness) = %d", nodeF, nodeW);

  /* Make error insert crashes come back in nostart mode */
  int dumpRestartOnEI[] = {DumpStateOrd::CmvmiSetRestartOnErrorInsert, 1};
  CHECK(res.dumpStateOneNode(nodeW, dumpRestartOnEI, 2) == 0,
        "Failed to set RestartOnErrorInsert on W");

  ndbout_c("Stopping node %d", nodeF);
  CHECK(res.restartOneDbNode(nodeF, /* initial */ false, /* nostart */ true,
                             /* abort */ true) == 0,
        "Failed to stop F");
  CHECK(res.waitNodesNoStart(&nodeF, 1) == 0, "F did not reach nostart");
  CHECK(res.dumpStateOneNode(nodeF, dumpRestartOnEI, 2) == 0,
        "Failed to set RestartOnErrorInsert on F");

  /* F: crash on receiving START_PERMCONF, i.e. while every survivor
   * regards F as STARTING (not ALIVE) in DIH */
  CHECK(res.insertErrorInNode(nodeF, 7121) == 0, "EI 7121 in F failed");
  /* W: crash when the next NODE_FAILREP (= F's death below) is received */
  CHECK(res.insertErrorInNode(nodeW, 1006) == 0, "EI 1006 in W failed");

  ndbout_c("Starting node %d; it will crash at START_PERMCONF", nodeF);
  CHECK(res.startNodes(&nodeF, 1) == 0, "Failed to start F");

  /**
   * Prove the interleaving: W must crash on F's NODE_FAILREP. If W did not
   * die, error insert 1006 never fired and the test setup is broken.
   */
  ndbout_c("Waiting for witness %d to crash on F's NODE_FAILREP", nodeW);
  if (res.waitNodesNoStart(&nodeW, 1, 120) != 0) {
    g_err << "Witness " << nodeW << " did not crash on NODE_FAILREP - "
          << "test setup failed to produce the leak interleaving" << endl;
    return NDBT_FAILED;
  }

  ndbout_c("Bringing witness %d back", nodeW);
  CHECK(res.startNodes(&nodeW, 1) == 0, "Failed to start W");
  CHECK(res.waitNodesStarted(&nodeW, 1, 300) == 0, "W did not restart");

  /**
   * The regression assert: F's fresh process must be able to re-allocate
   * its node id. On a broken build the surviving nodes never conclude F's
   * failure handling, so every allocation attempt is refused with error
   * 1703 and F never reaches the nostart state.
   */
  ndbout_c("Checking that node %d can re-allocate its node id", nodeF);
  if (res.waitNodesNoStart(&nodeF, 1, 180) != 0) {
    g_err << "Node " << nodeF << " could not re-allocate its node id within"
          << " 180s: m_NF_COMPLETE_REP leak (error 1703 wedge) reproduced"
          << endl;
    /* Dump the DIH node failure state to the cluster log for post-mortem
     * (on the master; a dump to the dead node F itself would fail) */
    int dumpNfState[] = {7019, nodeF};
    res.dumpStateOneNode(res.getMasterNodeId(), dumpNfState, 2);
    return NDBT_FAILED;
  }
  CHECK(res.startNodes(&nodeF, 1) == 0, "Failed to start F");
  CHECK(res.waitNodesStarted(&nodeF, 1, 300) == 0, "F did not rejoin");
  CHECK(res.waitClusterStarted() == 0, "Cluster did not fully start");
  return NDBT_OK;
}

int runPrepareUpdatesTransaction(NDBT_Context *ctx, NDBT_Step *step) {
  ndb::scoped_barrier steps_barrier(*ctx->getStepsBarrierPtr());
  int result = NDBT_OK;
  int records = ctx->getNumRecords();
  int batch = std::min(100, records / step->getStepTypeCount());
  int step_num = step->getStepTypeNo();
  Ndb *pNdb = GETNDB(step);
  NdbRestarter restarter;
  std::string prefix;
  prefix = prefix + "Step thread " + std::to_string(step_num) + ": " +
           __func__ + ": ";
  const char *step_prefix = prefix.c_str();
  int i = 0;
  while (!ctx->isTestStopped()) {
    g_info << i << ": ";

    // Try wait for whole cluster up and connected before preceeding, not
    // critical
    restarter.waitClusterStarted();
    CHK_NDB_READY(pNdb);

    int nodeid = restarter.getDbNodeId(rand() % restarter.getNumDbNodes());

    ndbout_c("%sPreparing transaction on node %d.", step_prefix, nodeid);

    HugoOperations hugoOps(*ctx->getTab());

    if (hugoOps.startTransaction(pNdb, nodeid, 0) != NDBT_OK) {
      ndbout_c("%sFailed to start transaction.", step_prefix);
      hugoOps.closeTransaction(pNdb);
      continue;
    }
    // Check actual node id of transaction
    NdbConnection *pCon = hugoOps.getTransaction();
    nodeid = pCon->getConnectedNodeId();

    int op_count = 0;
    for (int j = 0; j < batch; j++) {
      int record_no = step_num * batch + j;
      if (hugoOps.pkUpdateRecord(pNdb, record_no, 1, rand())) {
        ndbout_c("%sFailed to update record number = %d.", step_prefix,
                 record_no);
      } else {
        op_count++;
      }
    }
    if (hugoOps.execute_NoCommit(pNdb) != 0) {
      ndbout_c("%sFailed to execute no commit.", step_prefix);
      hugoOps.closeTransaction(pNdb);
      continue;
    }
    ndbout_c("%sPrepared transaction with %d updates on node %d.", step_prefix,
             op_count, nodeid);

    steps_barrier.arrive_and_wait();  // Transaction is prepared

    ndbout_c("%sWaiting for node restart to complete.", step_prefix);
    steps_barrier.arrive_and_wait();  // Wait for a restart

    hugoOps.closeTransaction(pNdb);

    i++;
  }
  return result;
}

int runSlowCompleteNF(NDBT_Context *ctx, NDBT_Step *step) {
  ndb::scoped_barrier steps_barrier(*ctx->getStepsBarrierPtr());
  int result = NDBT_OK;
  NdbRestarter restarter;
  // Error codes to slow down completion of transactions
  const Uint32 err_codes[] = {0, 8123, 8127};
  int loops = ctx->getNumLoops();

  if (restarter.getNumDbNodes() < 2) {
    g_err << "Too few nodes" << endl;
    ctx->stopTest();
    return NDBT_SKIPPED;
  }

  for (int i = 0; i < loops && result == NDBT_OK && !ctx->isTestStopped();
       i++) {
    for (unsigned j = 0; j < std::size(err_codes) && !ctx->isTestStopped();
         j++) {
      int errorCode = err_codes[j];
      // sending at TC
      ndbout << "Injecting error " << errorCode << " for slow complete."
             << endl;
      restarter.insertErrorInAllNodes(errorCode);

      ndbout << "Waiting for transactions to be prepared." << endl;
      steps_barrier.arrive_and_wait();  // Wait for transactions preparation

      const int id = restarter.getNode(NdbRestarter::NS_RANDOM);
      ndbout << "Restart node " << id << endl;

      {
        // NRT_NoStart_Restart = 1
        const int dumpVals[] = {DumpStateOrd::CmvmiSetRestartOnErrorInsert, 1};
        CHECK((restarter.dumpStateOneNode(id, dumpVals, 2) == NDBT_OK),
              "Failed to request error insert restart");
      }

      /* Next cause an error insert failure */
      CHECK((restarter.insertErrorInNode(id, 9999) == NDBT_OK),
            "Failed to request node crash");
      if (restarter.waitNodesNoStart(&id, 1)) {
        g_err << "Failed to waitNodesNoStart" << endl;
        result = NDBT_FAILED;
        break;
      }
      if (restarter.startNodes(&id, 1)) {
        g_err << "Failed to start node" << endl;
        result = NDBT_FAILED;
        break;
      }
      if (restarter.waitClusterStarted() != 0) {
        result = NDBT_FAILED;
        break;
      }

      CHECK((restarter.insertErrorInNode(id, 0) == NDBT_OK),
            "Failed to clear error injections");

      /* Ensure connected */
      if (GETNDB(step)->get_ndb_cluster_connection().wait_until_ready(30, 30) !=
          0) {
        g_err << "Timeout waiting for NdbApi reconnect" << endl;
        result = NDBT_FAILED;
        break;
      }

      ndbout << "Restart completed." << endl;
      steps_barrier.arrive_and_wait();  // Restart done
    }
  }

  restarter.insertErrorInAllNodes(0);
  ctx->stopTest();

  if (result != NDBT_OK) {
    // TODO dump ops and trans
    ndbout_c("%s: Dump TC operations", __func__);
    int val1[] = {2517, 0, 99999, 1, 1};
    if (restarter.dumpStateAllNodes(val1, std::size(val1)) == 0) {
      NdbSleep_SecSleep(5);
    }
    ndbout_c("%s: Dump LQH operations", __func__);
    int val2[] = {DumpStateOrd::LqhDumpAllTcRec};
    if (restarter.dumpStateAllNodes(val2, 1) == 0) {
      NdbSleep_SecSleep(5);
    }
  }

  return result;
}

/**
 * Helper: Build and execute a self-join aggregation query on the test table.
 *
 * Builds: scanTable(tab) -> readTuple(tab, PK=PK) with GROUP BY col1, SUM(col1)
 * This triggers the full join aggregation signal path:
 *   DBTC -> SETUP_REQ -> DBLQH -> scans -> COMPLETE_REQ -> RELEASE_REQ
 *
 * Returns 0 on success, -1 on expected/tolerated failure, -2 on fatal error.
 */
static int
runJoinAggQuery(Ndb *ndb, const NdbDictionary::Table *tab)
{
  /* Find PK column and a non-PK unsigned column for aggregation */
  const char *pkColName = nullptr;
  const char *aggColName = nullptr;
  for (int i = 0; i < tab->getNoOfColumns(); i++) {
    const NdbDictionary::Column *col = tab->getColumn(i);
    if (col->getPrimaryKey()) {
      if (pkColName == nullptr) pkColName = col->getName();
    } else if (col->getType() == NdbDictionary::Column::Unsigned ||
               col->getType() == NdbDictionary::Column::Int) {
      if (aggColName == nullptr) aggColName = col->getName();
    }
  }
  if (pkColName == nullptr || aggColName == nullptr) {
    g_err << "Table " << tab->getName()
          << " lacks suitable PK or unsigned column" << endl;
    return -2;
  }

  /* Build aggregation program: GROUP BY aggCol, SUM(aggCol)
   * aggCol from child row (not linked), so no AGG_LINKED_COL_FLAG */
  NdbAggregator agg(tab);
  if (!agg.GroupBy(aggColName) ||
      !agg.LoadColumn(aggColName, 0) ||
      !agg.Sum(0, 0) ||
      !agg.Finalize()) {
    g_err << "Agg program build failed: " << agg.GetError().err_msg_ << endl;
    return -2;
  }

  /* Build pushed join query: scan(tab) -> lookup(tab, PK=PK) */
  NdbQueryBuilder *qb = NdbQueryBuilder::create();
  if (qb == nullptr) return -2;

  const NdbQueryTableScanOperationDef *parentOp = qb->scanTable(tab);
  if (parentOp == nullptr) {
    g_err << "scanTable failed: " << qb->getNdbError().message << endl;
    qb->destroy();
    return -2;
  }

  const NdbQueryOperand *joinKey[] = {
    qb->linkedValue(parentOp, pkColName),
    nullptr
  };

  NdbQueryOptions opts;
  opts.setAggregation(agg);

  const NdbQueryLookupOperationDef *childOp =
      qb->readTuple(tab, joinKey, &opts);
  if (childOp == nullptr) {
    g_err << "readTuple failed: " << qb->getNdbError().message << endl;
    qb->destroy();
    return -2;
  }

  const NdbQueryDef *queryDef = qb->prepare(ndb);
  if (queryDef == nullptr) {
    g_err << "prepare failed: " << qb->getNdbError().message << endl;
    qb->destroy();
    return -2;
  }
  qb->destroy();

  /* Execute */
  NdbTransaction *trans = ndb->startTransaction();
  if (trans == nullptr) {
    g_err << "startTransaction failed: " << ndb->getNdbError().message << endl;
    queryDef->destroy();
    return -1;
  }

  NdbQuery *query = trans->createQuery(queryDef);
  if (query == nullptr) {
    g_err << "createQuery failed: " << trans->getNdbError().message << endl;
    trans->close();
    queryDef->destroy();
    return -1;
  }

  if (trans->execute(NdbTransaction::NoCommit) != 0) {
    g_info << "execute failed (expected during NF): "
           << trans->getNdbError().message << endl;
    trans->close();
    queryDef->destroy();
    return -1;
  }

  /* Consume all scan batches */
  NdbQuery::NextResultOutcome outcome;
  while ((outcome = query->nextResult(true)) == NdbQuery::NextResult_gotRow) {
    /* consume */
  }

  if (outcome == NdbQuery::NextResult_error) {
    g_info << "nextResult error (may be expected during NF): "
           << query->getNdbError().message << endl;
  }

  query->close();
  trans->close();
  queryDef->destroy();
  return (outcome == NdbQuery::NextResult_error) ? -1 : 0;
}

/**
 * Test join aggregation node failure handling.
 *
 * For each CRASH_INSERTION code (5121=SETUP, 5122=COMPLETE, 5123=RELEASE):
 *   1. Enable auto-restart on error insert
 *   2. Inject the crash error on one data node
 *   3. Execute a join aggregation query (triggers the crash)
 *   4. Wait for the crashed node to restart
 *   5. Verify the cluster is healthy with a normal scan
 *
 * Requires at least 2 data nodes for node failure survival.
 */
static int
runJoinAggNodeRestart(NDBT_Context *ctx, NDBT_Step *step)
{
  Ndb *ndb = GETNDB(step);
  NdbRestarter restarter;
  const NdbDictionary::Table *tab = ctx->getTab();
  int records = ctx->getNumRecords();

  if (restarter.getNumDbNodes() < 2) {
    g_info << "JoinAggNodeRestart: need >= 2 data nodes, skipping" << endl;
    return NDBT_OK;
  }

  /* CRASH_INSERTION codes for the three join agg signal phases */
  int crashCodes[] = { 5121, 5122, 5123 };
  const char *phaseNames[] = { "SETUP_REQ", "COMPLETE_REQ", "RELEASE_REQ" };

  for (int phase = 0; phase < 3; phase++) {
    g_err << "=== JoinAggNodeRestart phase " << phase
          << " (" << phaseNames[phase] << ")"
          << " error=" << crashCodes[phase] << " ===" << endl;

    int nodeId = restarter.getDbNodeId(
        rand() % restarter.getNumDbNodes());

    /* Enable auto-restart on error insert */
    int val2[] = { DumpStateOrd::CmvmiSetRestartOnErrorInsert, 1 };
    if (restarter.dumpStateOneNode(nodeId, val2, 2)) {
      g_err << "dumpState failed on node " << nodeId << endl;
      return NDBT_FAILED;
    }

    /* Inject CRASH_INSERTION on the target node */
    if (restarter.insertErrorInNode(nodeId, crashCodes[phase]) != 0) {
      g_err << "insertErrorInNode failed: node=" << nodeId
            << " error=" << crashCodes[phase] << endl;
      return NDBT_FAILED;
    }

    /* Execute join agg query - this triggers the crash */
    g_info << "Executing join agg query (node " << nodeId
           << " should crash)..." << endl;
    int qrc = runJoinAggQuery(ndb, tab);
    if (qrc == -2) {
      g_err << "Fatal error building query" << endl;
      return NDBT_FAILED;
    }
    /* qrc == -1 is expected (query fails due to node crash) */
    /* qrc == 0 is also possible if crash happens after query completes */

    /* Wait for the node to come back */
    if (restarter.waitNodesNoStart(&nodeId, 1)) {
      g_err << "waitNodesNoStart failed for node " << nodeId << endl;
      return NDBT_FAILED;
    }

    if (restarter.startNodes(&nodeId, 1)) {
      g_err << "startNodes failed for node " << nodeId << endl;
      return NDBT_FAILED;
    }

    if (restarter.waitClusterStarted(120)) {
      g_err << "waitClusterStarted failed after restarting node "
            << nodeId << endl;
      return NDBT_FAILED;
    }

    CHK_NDB_READY(ndb);

    /* Verify cluster is healthy: read all records */
    HugoTransactions hugoTrans(*tab);
    if (hugoTrans.scanReadRecords(ndb, records) != 0) {
      g_err << "Post-restart scan verify failed" << endl;
      return NDBT_FAILED;
    }

    /* Also verify a normal join agg query succeeds after recovery */
    int vrc = runJoinAggQuery(ndb, tab);
    if (vrc == -2) {
      g_err << "Post-restart join agg query failed fatally" << endl;
      return NDBT_FAILED;
    }
    if (vrc == -1) {
      g_err << "Post-restart join agg query failed" << endl;
      return NDBT_FAILED;
    }

    /* Verify all agg states released on all surviving nodes.
     * DUMP 2361 (LqhDumpJoinAggStates) calls ndbabort() if any
     * states are leaked, making the failure visible in Autotest. */
    int dump[] = { DumpStateOrd::LqhDumpJoinAggStates };
    if (restarter.dumpStateAllNodes(dump, 1)) {
      g_err << "dumpStateAllNodes(LqhDumpJoinAggStates) failed" << endl;
      return NDBT_FAILED;
    }

    g_err << "=== Phase " << phase << " (" << phaseNames[phase]
          << ") passed ===" << endl;
  }

  return NDBT_OK;
}

/**
 * Test join aggregation with ERROR_INSERT (non-crash) error paths.
 *
 * 5124: COMPLETE_REQ returns REF (state-not-found simulation)
 * 5125: SETUP_REQ returns REF (allocation failure simulation)
 *
 * These don't crash the node - they just cause the query to fail gracefully.
 * Verify the query fails without crashing and subsequent queries still work.
 */
static int
runJoinAggErrorInsert(NDBT_Context *ctx, NDBT_Step *step)
{
  Ndb *ndb = GETNDB(step);
  NdbRestarter restarter;
  const NdbDictionary::Table *tab = ctx->getTab();

  int errorCodes[] = { 5124, 5125 };
  const char *errorNames[] = { "SETUP_REF", "COMPLETE_REF" };

  for (int i = 0; i < 2; i++) {
    g_err << "=== JoinAggErrorInsert: " << errorNames[i]
          << " error=" << errorCodes[i] << " ===" << endl;

    if (restarter.insertErrorInAllNodes(errorCodes[i]) != 0) {
      g_err << "insertErrorInAllNodes failed: " << errorCodes[i] << endl;
      return NDBT_FAILED;
    }

    /* Query should fail but not crash */
    int qrc = runJoinAggQuery(ndb, tab);
    if (qrc == -2) {
      g_err << "Fatal error building query" << endl;
      restarter.insertErrorInAllNodes(0);
      return NDBT_FAILED;
    }
    if (qrc == 0) {
      g_info << "Query unexpectedly succeeded with error insert "
             << errorCodes[i] << " (may happen if error was consumed)" << endl;
    }

    /* Clear error insert */
    restarter.insertErrorInAllNodes(0);

    CHK_NDB_READY(ndb);

    /* Verify normal query works after error */
    int vrc = runJoinAggQuery(ndb, tab);
    if (vrc == -2) {
      g_err << "Post-error join agg query failed fatally" << endl;
      return NDBT_FAILED;
    }
    if (vrc == -1) {
      g_err << "Post-error join agg query failed" << endl;
      return NDBT_FAILED;
    }

    /* Verify all agg states released (ndbabort on leak) */
    int dump[] = { DumpStateOrd::LqhDumpJoinAggStates };
    if (restarter.dumpStateAllNodes(dump, 1)) {
      g_err << "dumpStateAllNodes(LqhDumpJoinAggStates) failed" << endl;
      return NDBT_FAILED;
    }

    g_err << "=== " << errorNames[i] << " passed ===" << endl;
  }

  return NDBT_OK;
}

/**
 * Restart barrier tests (RONDB-1096)
 * ----------------------------------
 * A node restart parks in start phase 110 (the restart barrier) when
 * it is fully recovered, until all concurrently restarting nodes have
 * completed their recovery. The tests below stall one restarting node
 * below the barrier using DUMP 71 (NdbcntrStallStartPhase, error
 * insert 1002) and restart a second node in another node group, which
 * then parks at the barrier.
 *
 * The tests require at least 4 data nodes in at least 2 node groups;
 * with a single restarting node the barrier releases immediately and
 * nothing can be observed.
 */
static const int RESTART_BARRIER_PHASE = 110;
static const int RESTART_BARRIER_STALL_PHASE = 100;

static int restartBarrierCheckPrereqs(NdbRestarter &res) {
  // A transient management connection failure is not a topology mismatch.
  if (res.waitConnected(60) != 0) {
    g_err << "Failed to connect to management server for restart barrier"
             " prerequisites"
          << endl;
    return NDBT_FAILED;
  }
  const int numDbNodes = res.getNumDbNodes();
  if (numDbNodes < 0) {
    g_err << "Failed to read data node count" << endl;
    return NDBT_FAILED;
  }
  if (numDbNodes < 4) {
    g_err << "[SKIPPED] Test requires at least 4 data nodes" << endl;
    return NDBT_SKIPPED;
  }
  const int numNodeGroups = res.getNumNodeGroups();
  if (numNodeGroups < 0) {
    g_err << "Failed to read node group count" << endl;
    return NDBT_FAILED;
  }
  if (numNodeGroups < 2) {
    g_err << "[SKIPPED] Test requires at least 2 node groups" << endl;
    return NDBT_SKIPPED;
  }
  return NDBT_OK;
}

static int restartBarrierPickNodes(NdbRestarter &res, int &stalledNode,
                                   int &parkedNode) {
  stalledNode = res.getRandomNotMasterNodeId(rand());
  if (stalledNode == -1) return NDBT_FAILED;
  parkedNode = res.getRandomNodeOtherNodeGroup(stalledNode, rand());
  if (parkedNode == -1) return NDBT_FAILED;
  if (parkedNode == res.getMasterNodeId()) {
    /* Keep the master out of the restarts, pick its node group peer */
    parkedNode = res.getRandomNodeSameNodeGroup(parkedNode, rand());
    if (parkedNode == -1 || parkedNode == res.getMasterNodeId())
      return NDBT_FAILED;
  }
  return NDBT_OK;
}

static int restartBarrierStallAndPark(NdbRestarter &res, int stalledNode,
                                      int parkedNode) {
  ndbout_c("restart barrier: stalled node %u, parked node %u", stalledNode,
           parkedNode);

  /**
   * Stop both nodes before starting either of them. The stalled node
   * must not be mid-restart when the parked node is aborted, that
   * would kill it, which is the very problem the restart barrier
   * solves.
   */
  if (res.restartOneDbNode(stalledNode, false, true, true)) return NDBT_FAILED;
  if (res.waitNodesNoStart(&stalledNode, 1)) return NDBT_FAILED;
  if (res.restartOneDbNode(parkedNode, false, true, true)) return NDBT_FAILED;
  if (res.waitNodesNoStart(&parkedNode, 1)) return NDBT_FAILED;

  /**
   * Start the first node and stall its restart below the barrier
   * phase. The stall (DUMP 71) is set once the node is visibly
   * restarting: a node waiting in not-started state does not reliably
   * process the DUMP. A restarting node spends a long time in the
   * copy fragment / LCP wait part of the restart, reported as start
   * phase <= 4, so the DUMP arrives well before the stall phase 100
   * is reached.
   */
  if (res.startNodes(&stalledNode, 1)) return NDBT_FAILED;
  if (res.waitNodesStartPhase(&stalledNode, 1, 2, 300)) return NDBT_FAILED;
  int dump[] = {DumpStateOrd::NdbcntrStallStartPhase,
                RESTART_BARRIER_STALL_PHASE};
  if (res.dumpStateOneNode(stalledNode, dump, 2)) return NDBT_FAILED;

  /**
   * Confirm the stall engaged: a node stalled entering phase 100
   * reports "starting" with last completed phase 99 and stays there.
   * If the node races to started state instead, the stall was set
   * too late and the wait below times out.
   */
  if (res.waitNodesStartPhase(&stalledNode, 1, RESTART_BARRIER_STALL_PHASE - 1,
                              300))
    return NDBT_FAILED;

  /* Restart the second node, it must park at the barrier */
  if (res.startNodes(&parkedNode, 1)) return NDBT_FAILED;
  if (res.waitNodesStartPhase(&parkedNode, 1, RESTART_BARRIER_PHASE, 600))
    return NDBT_FAILED;
  return NDBT_OK;
}

static int restartBarrierClearStall(NdbRestarter &res, int stalledNode) {
  int dump[] = {DumpStateOrd::NdbcntrStallStartPhase};
  return res.dumpStateOneNode(stalledNode, dump, 1);
}

/**
 * Verify that the parked node survived an event and is still parked
 * (or already released and completing); a node that died shows up as
 * no-contact or not-started while the angel restarts it.
 */
static int restartBarrierCheckSurvived(NdbRestarter &res, int parkedNode) {
  NdbSleep_SecSleep(3);
  const int status = res.getNodeStatus(parkedNode);
  if (status != NDB_MGM_NODE_STATUS_STARTING &&
      status != NDB_MGM_NODE_STATUS_STARTED) {
    g_err << "Parked node " << parkedNode << " did not survive, status "
          << status << endl;
    return NDBT_FAILED;
  }
  return NDBT_OK;
}

static int restartBarrierExpectNodeRestartLock(NDBT_Step *step,
                                               bool expectLocked,
                                               bool waitForTakeover = false) {
  NdbDictionary::Dictionary *dict = GETNDB(step)->getDictionary();
  NdbDictionaryImpl &dictImpl = NdbDictionaryImpl::getImpl(*dict);

  /*
   * QMGR can report the new master before DBDICT has processed the
   * node failure and completed dictionary takeover. The API's internal
   * retries can expire during that interval, especially while another
   * failed node is still being detected. Only the post-failure probes
   * wait here; BusyWithNR and successful begins must reach the assertion.
   */
  const Uint64 start = NdbTick_CurrentMillisecond();
  int result;
  for (;;) {
    result = dictImpl.beginSchemaTrans(false);
    if (result == 0 || !waitForTakeover) break;

    const int errorCode = dictImpl.getNdbError().code;
    if (errorCode != SchemaTransBeginRef::NotMaster &&
        errorCode != SchemaTransBeginRef::Busy)
      break;

    if (NdbTick_CurrentMillisecond() - start >= Uint64(300) * 1000)
      break;
    NdbSleep_SecSleep(1);
  }
  if (expectLocked) {
    if (result == 0) {
      dictImpl.endSchemaTrans(
          NdbDictionary::Dictionary::SchemaTransAbort);
      g_err << "Schema transaction started while NodeRestartLock should"
               " be held"
            << endl;
      return NDBT_FAILED;
    }

    const NdbError &error = dictImpl.getNdbError();
    if (error.code != SchemaTransBeginRef::BusyWithNR) {
      g_err << "Expected BusyWithNR while NodeRestartLock is held, got "
            << error << endl;
      return NDBT_FAILED;
    }
    return NDBT_OK;
  }

  if (result != 0) {
    g_err << "Schema transaction remained blocked after node restarts: "
          << dictImpl.getNdbError() << endl;
    return NDBT_FAILED;
  }
  if (dictImpl.endSchemaTrans(
          NdbDictionary::Dictionary::SchemaTransAbort) != 0) {
    g_err << "Failed to abort NodeRestartLock probe transaction: "
          << dictImpl.getNdbError() << endl;
    return NDBT_FAILED;
  }
  return NDBT_OK;
}

/**
 * Reproduce QMGR receiving FAIL_REP while the own node has not yet joined
 * the cluster, and check that the node dies with the graceful error 2308
 * (NDBD_EXIT_SR_OTHERNODEFAILED) instead of error 2341 (failed ndbrequire).
 *
 * Interleaving (deterministic through error insert 962):
 * 1. Node X is stopped and started again.
 * 2. Node Y (a running member in another node group) is armed with error
 *    insert 962: crash when processing CM_ADD(AddCommit) for X. At that
 *    point every running member starts regarding X as ZRUNNING, while X
 *    itself is still ZSTARTING waiting for CM_ADD(CommitNew) - which the
 *    president cannot send yet, since the CM_ACKADD it needs died with Y.
 * 3. The members detect Y's death and broadcast FAIL_REP(Y) to every node
 *    they consider running - X included. X receives FAIL_REP while its own
 *    phase is still ZSTARTING.
 *
 * The forced shutdown of X is observed through the NDBStopForced cluster
 * log event and its error code is asserted.
 */
int runFailRepBeforeJoin(NDBT_Context *ctx, NDBT_Step *step) {
  NdbRestarter res;
  if (res.getNumDbNodes() < 4 || res.getNumNodeGroups() < 2 ||
      res.getNumReplicas() < 2) {
    g_err << "[SKIPPED] Test needs at least 4 data nodes in at least 2"
          << " node groups with at least 2 replicas" << endl;
    return NDBT_SKIPPED;
  }

  /* Keep the master out of the crash roles: if the president itself dies
   * at AddCommit the add protocol unwinds differently and the FAIL_REP
   * delivery to X is no longer deterministic. */
  const int master = res.getMasterNodeId();
  const int nodeX = res.getRandomNotMasterNodeId(rand());
  int nodeY = -1;
  for (int i = 0; i < 50; i++) {
    nodeY = res.getRandomNodeOtherNodeGroup(nodeX, rand());
    if (nodeY != -1 && nodeY != master) break;
  }
  CHECK(nodeX != -1 && nodeY != -1 && nodeY != master,
        "Failed to select test nodes");
  ndbout_c("X (joining) = %d, Y (fails during X's join) = %d", nodeX, nodeY);

  int dumpRestartOnEI[] = {DumpStateOrd::CmvmiSetRestartOnErrorInsert, 1};

  /**
   * Y's crash also makes X observe a transporter disconnect. While X is
   * not fully started, execDISCONNECT_REP has a pre-existing graceful
   * 2308 exit of its own; if that raced ahead of the FAIL_REP the test
   * would pass without exercising the FAIL_REP path at all. Error insert
   * 932 sits in that execDISCONNECT_REP branch and turns such a run into
   * an error-insert shutdown, which is retried instead of counted as a
   * pass.
   */
  int result = NDBT_FAILED;
  for (int attempt = 1; attempt <= 3; attempt++) {
    ndbout_c("Attempt %d: stopping node %d", attempt, nodeX);
    CHECK(res.restartOneDbNode(nodeX, /* initial */ false, /* nostart */ true,
                               /* abort */ true) == 0,
          "Failed to stop X");
    CHECK(res.waitNodesNoStart(&nodeX, 1) == 0, "X did not reach nostart");

    CHECK(res.dumpStateOneNode(nodeY, dumpRestartOnEI, 2) == 0,
          "Failed to set RestartOnErrorInsert on Y");
    /* Y: crash when processing CM_ADD(AddCommit) for the joining X */
    CHECK(res.insertErrorInNode(nodeY, 962) == 0, "EI 962 in Y failed");
    /* X: guard against a disconnect-first execution (see above) */
    CHECK(res.insertErrorInNode(nodeX, 932) == 0, "EI 932 in X failed");

    /* Watch the cluster log for forced node shutdowns */
    int filter[] = {15, NDB_MGM_EVENT_CATEGORY_STARTUP, 0};
    NdbLogEventHandle handle =
        ndb_mgm_create_logevent_handle(res.handle, filter);
    CHECK(handle != NULL, "Failed to create log event handle");

    ndbout_c("Starting node %d", nodeX);
    if (res.startNodes(&nodeX, 1) != 0) {
      g_err << "Failed to start X" << endl;
      ndb_mgm_destroy_logevent_handle(&handle);
      return NDBT_FAILED;
    }

    bool seenStopX = false;
    bool retry = false;
    struct ndb_logevent event;
    const time_t deadline = time(NULL) + 120;
    while (!seenStopX && time(NULL) < deadline) {
      const int r = ndb_logevent_get_next(handle, &event, 500);
      if (r < 0) {
        g_err << "Error reading log events" << endl;
        break;
      }
      if (r == 0 || event.type != NDB_LE_NDBStopForced) {
        continue;
      }
      if ((int)event.source_nodeid == nodeY) {
        ndbout_c("Node %d stopped (error insert 962, expected), error %u",
                 nodeY, event.NDBStopForced.error);
        continue;
      }
      if ((int)event.source_nodeid != nodeX) {
        continue;
      }
      seenStopX = true;
      ndbout_c("Node %d forced shutdown: error %u in start phase %u", nodeX,
               event.NDBStopForced.error, event.NDBStopForced.sphase);
      if (event.NDBStopForced.error == 2341) {
        g_err << "Defect reproduced: node " << nodeX << " died with error"
              << " 2341 (failed ndbrequire) on a FAIL_REP received before"
              << " joining, instead of the graceful error 2308" << endl;
      } else if (event.NDBStopForced.error == 2308) {
        result = NDBT_OK;
      } else {
        ndbout_c("Shutdown not caused by FAIL_REP (likely the DISCONNECT_REP"
                 " guard, error insert 932) - retrying");
        retry = true;
      }
    }
    ndb_mgm_destroy_logevent_handle(&handle);

    if (!seenStopX) {
      ndbout_c("No forced shutdown of node %d observed - retrying", nodeX);
      retry = true;
    }

    /* Recover the cluster before finishing or retrying. Both crashed
     * nodes come back: Y in nostart mode (RestartOnErrorInsert), X either
     * by a full angel restart or in nostart mode. */
    CHECK(waitNodeBackToStarted(res, nodeY, 300) == 0, "Y did not rejoin");
    CHECK(waitNodeBackToStarted(res, nodeX, 300) == 0, "X did not rejoin");
    CHECK(res.waitClusterStarted() == 0, "Cluster did not fully start");

    if (!retry) {
      return result;
    }
  }
  g_err << "Could not produce the FAIL_REP-before-join window in 3 attempts"
        << endl;
  return NDBT_FAILED;
}

/**
 * Reproduce a TC take over master failing with a partially delivered
 * TAKE_OVERTCCONF broadcast (DBTC error inserts 8308 + 8309) and check
 * that the survivors handle both halves of the split broadcast:
 *
 * 1. Node A is stopped with abort. The master runs the TC take over of
 *    A, completes it, broadcasts TAKE_OVERTCCONF and crashes shortly
 *    after (error insert 8308, delayed so that the broadcast is
 *    flushed to the other nodes first).
 * 2. One chosen survivor, the victim, discards its copy of the
 *    broadcast (error insert 8309), as if the master had died before
 *    the send to it left the node.
 *
 * With the victim being the next master (TcTakeOverConfDuplicate) the
 * new master still has A in its take over queue, takes A over again
 * and broadcasts a second TAKE_OVERTCCONF: the other survivors, which
 * received the original, must drop the duplicate instead of failing
 * the ndbrequire in execTAKE_OVERTCCONF.
 *
 * With the victim being a non-master survivor (TcTakeOverConfLost)
 * the new master has seen A's take over complete and must re-announce
 * TAKE_OVERTCCONF at master take over: without that the victim's node
 * failure handling for A never completes, A can never rejoin and GCP
 * completion stays blocked on the victim.
 *
 * In both cases no survivor may crash and both stopped nodes must be
 * able to rejoin.
 */
int runTcTakeOverConfPartialBroadcast(NDBT_Context *ctx, NDBT_Step *step) {
  NdbRestarter res;
  const bool victimIsNextMaster =
      ctx->getProperty("VictimIsNextMaster", Uint32(0)) != 0;
  if (res.getNumDbNodes() < 4 || res.getNumNodeGroups() < 2 ||
      res.getNumReplicas() < 2) {
    g_err << "[SKIPPED] Test needs at least 4 data nodes in at least 2"
          << " node groups with at least 2 replicas" << endl;
    return NDBT_SKIPPED;
  }

  const int master = res.getMasterNodeId();
  const int nextMaster = res.getNextMasterNodeId(master);

  /* A is the node whose failure starts the take over. A and the master
   * are dead at the same time, so A must belong to another node group
   * than the master. */
  int nodeA = -1;
  for (int i = 0; i < 50; i++) {
    nodeA = res.getRandomNodeOtherNodeGroup(master, rand());
    if (nodeA != -1 && nodeA != nextMaster) break;
    nodeA = -1;
  }
  CHECK(nodeA != -1, "Failed to select node A");

  /* The victim discards the master's TAKE_OVERTCCONF broadcast */
  int victim = -1;
  if (victimIsNextMaster) {
    victim = nextMaster;
  } else {
    for (int i = 0; i < res.getNumDbNodes(); i++) {
      const int node = res.getDbNodeId(i);
      if (node != master && node != nextMaster && node != nodeA) {
        victim = node;
        break;
      }
    }
  }
  CHECK(victim != -1, "Failed to select a victim node");
  ndbout_c("master = %d, next master = %d, A (fails first) = %d,"
           " victim (discards TAKE_OVERTCCONF) = %d",
           master, nextMaster, nodeA, victim);

  /* Make the master's error insert crash come back in nostart mode */
  int dumpRestartOnEI[] = {DumpStateOrd::CmvmiSetRestartOnErrorInsert, 1};
  CHECK(res.dumpStateOneNode(master, dumpRestartOnEI, 2) == 0,
        "Failed to set RestartOnErrorInsert on the master");

  /* Victim: discard one incoming TAKE_OVERTCCONF */
  CHECK(res.insertErrorInNode(victim, 8309) == 0, "EI 8309 failed");
  /* Master: crash shortly after broadcasting TAKE_OVERTCCONF */
  CHECK(res.insertErrorInNode(master, 8308) == 0, "EI 8308 failed");

  ndbout_c("Stopping node %d with abort", nodeA);
  CHECK(res.restartOneDbNode(nodeA, /* initial */ false, /* nostart */ true,
                             /* abort */ true) == 0,
        "Failed to stop A");
  CHECK(res.waitNodesNoStart(&nodeA, 1) == 0, "A did not reach nostart");

  ndbout_c("Waiting for master %d to crash after the broadcast", master);
  CHECK(res.waitNodesNoStart(&master, 1, 120) == 0,
        "Master did not crash after broadcasting TAKE_OVERTCCONF");

  /**
   * Let the new master conclude the take overs of the failed master
   * and of A (redone or re-announced) and the survivors process the
   * resulting TAKE_OVERTCCONF.
   */
  NdbSleep_SecSleep(10);

  /* No survivor may have crashed or restarted */
  for (int i = 0; i < res.getNumDbNodes(); i++) {
    const int node = res.getDbNodeId(i);
    if (node == master || node == nodeA) continue;
    if (res.getNodeStatus(node) != NDB_MGM_NODE_STATUS_STARTED) {
      g_err << "Node " << node << " is no longer started: it crashed"
            << " or restarted during the take over master failure" << endl;
      return NDBT_FAILED;
    }
  }

  CHECK(res.insertErrorInAllNodes(0) == 0, "Failed to clear error inserts");

  /**
   * Both stopped nodes must be able to rejoin. On a broken build the
   * lost CONF wedges the victim's node failure handling for A, which
   * blocks A from rejoining.
   */
  int startlist[] = {nodeA, master};
  ndbout_c("Restarting nodes %d and %d", nodeA, master);
  CHECK(res.startNodes(startlist, 2) == 0, "Failed to start nodes");
  CHECK(res.waitNodesStarted(startlist, 2, 300) == 0,
        "Stopped nodes did not rejoin");
  CHECK(res.waitClusterStarted() == 0, "Cluster did not fully start");
  return NDBT_OK;
}

/**
 * Wait for the next checkpoint log event of type `type` on `handle`.
 * Returns true and fills in `event` if it arrives within timeoutSec.
 */
static bool waitLcpEvent(NdbLogEventHandle handle, Ndb_logevent_type type,
                         unsigned timeoutSec, struct ndb_logevent &event) {
  const Uint64 start = NdbTick_CurrentMillisecond();
  while (NdbTick_CurrentMillisecond() - start < Uint64(timeoutSec) * 1000) {
    const int rc = ndb_logevent_get_next(handle, &event, 1000);
    if (rc < 0) return false;
    if (rc > 0 && event.type == type) return true;
  }
  return false;
}

/**
 * Make sure that no LCP is in progress: drive one LCP to completion
 * and then check that no further LCP starts right after it (an LCP
 * that was already running when this is called makes the immediate
 * LCP start queue up a second one behind it).
 */
static int waitLcpIdle(NdbRestarter &res, NdbLogEventHandle handle) {
  int dump[] = {DumpStateOrd::DihStartLcpImmediately};
  struct ndb_logevent event;
  CHECK(res.dumpStateAllNodes(dump, 1) == 0, "Failed to start an LCP");
  CHECK(waitLcpEvent(handle, NDB_LE_LocalCheckpointCompleted, 300, event),
        "LCP did not complete");
  while (waitLcpEvent(handle, NDB_LE_LocalCheckpointStarted, 5, event)) {
    ndbout_c("Waiting for LCP %u to complete",
             event.LocalCheckpointStarted.lci);
    CHECK(waitLcpEvent(handle, NDB_LE_LocalCheckpointCompleted, 300, event),
          "LCP did not complete");
  }
  return NDBT_OK;
}

/**
 * Fail the LCP participant `victim` while the DIH master is still
 * waiting for its START_LCP_CONF, and verify that the master and the
 * other survivors stay up and that the LCP completes.
 *
 * DBDIH error insert 7236 makes the victim delay the end of its
 * START_LCP_REQ handling (the last CONTINUEB(ZINIT_LCP) of
 * initLcpLab) by 20 seconds, so its START_LCP_CONF stays outstanding
 * at the master after all the other participants have confirmed. The
 * victim is stopped with abort inside that window.
 *
 * On a broken build the master's NODE_FAILREP handling sees that the
 * victim was an LCP participant and calls startNextChkpt() right away,
 * although the START_LCP_REQ handshake is not complete. The synthetic
 * START_LCP_CONF that the same NODE_FAILREP handling queues for the
 * victim then completes the handshake, and startLcpRoundLoopLab fails
 * ndbrequire(noOfStartedChkpt == 0) for the first live node (error
 * 2341 in the master) if the premature call started any fragment
 * checkpoints.
 *
 * Whether it does depends on the master's m_allReplicasQueuedLQH,
 * which is only cleared in startLcpRoundLoopLab and is filled as the
 * LCP round proceeds:
 *
 * - freshMaster: the current master is stopped with abort first and
 *   the LCP is the first one the new master starts (the observed
 *   production sequence). The new master has never run an LCP round
 *   as master, its bitmask is empty, the premature startNextChkpt()
 *   sends LCP_FRAG_ORD to the surviving LQHs and the master crashes.
 * - !freshMaster: the master has completed an LCP round with the same
 *   participants and still has all of them in the bitmask. The
 *   premature call takes the allReplicaCheckpointsQueued branch and
 *   sends nothing, since m_LAST_LCP_FRAG_ORD is empty between LCPs.
 *   The bug is masked here; the case guards the normal path.
 *
 * The nodes stopped by this function are appended to `stopped`.
 */
static int lcpStartParticipantFail(NdbRestarter &res,
                                   NdbLogEventHandle handle, bool freshMaster,
                                   int master, int nextMaster, int victim,
                                   int *stopped, int &numStopped) {
  /**
   * Start from an LCP idle cluster: with an LCP in progress the error
   * insert could hit the wrong LCP, and a new master would take over
   * an active LCP instead of starting one. DUMP 7099 also leaves the
   * non-masters with an LCP counter that makes a new master start an
   * LCP as soon as it has taken over.
   */
  ndbout_c("Waiting for the cluster to become LCP idle");
  if (waitLcpIdle(res, handle) != NDBT_OK) return NDBT_FAILED;

  /* Victim: delay the START_LCP_CONF of the next LCP by 20 seconds */
  CHECK(res.insertErrorInNode(victim, 7236) == 0, "EI 7236 failed");

  struct ndb_logevent event;
  bool lcpStarted = false;
  if (freshMaster) {
    ndbout_c("Stopping master %d with abort", master);
    CHECK(res.restartOneDbNode(master, /* initial */ false,
                               /* nostart */ true, /* abort */ true) == 0,
          "Failed to stop the master");
    stopped[numStopped++] = master;
    master = nextMaster;

    /* The new master normally starts an LCP right after taking over */
    lcpStarted =
        waitLcpEvent(handle, NDB_LE_LocalCheckpointStarted, 15, event);
  }
  if (!lcpStarted) {
    /* DUMP 7099 only acts on the master, so send it to all nodes */
    int dump[] = {DumpStateOrd::DihStartLcpImmediately};
    CHECK(res.dumpStateAllNodes(dump, 1) == 0, "Failed to start an LCP");
    CHECK(waitLcpEvent(handle, NDB_LE_LocalCheckpointStarted, 60, event),
          "LCP did not start");
  }
  const Uint32 lcpId = event.LocalCheckpointStarted.lci;
  ndbout_c("LCP %u started, master %d now waits for START_LCP_CONF", lcpId,
           master);

  /**
   * LocalCheckpointStarted is reported before the master sends
   * START_LCP_REQ. Give it time to send the requests and the other
   * participants time to confirm; the victim's confirmation is 20
   * seconds away, so the master is now waiting for the victim alone.
   */
  NdbSleep_SecSleep(3);

  ndbout_c("Stopping LCP participant %d with abort", victim);
  CHECK(res.restartOneDbNode(victim, /* initial */ false, /* nostart */ true,
                             /* abort */ true) == 0,
        "Failed to stop the victim");
  stopped[numStopped++] = victim;
  CHECK(res.waitNodesNoStart(stopped, numStopped) == 0,
        "Stopped nodes did not reach nostart");

  /**
   * Watch the survivors while the master handles the victim's failure
   * and the LCP runs to completion.
   */
  const Uint64 start = NdbTick_CurrentMillisecond();
  Uint64 lastCheck = 0;
  bool lcpCompleted = false;
  while (NdbTick_CurrentMillisecond() - start < Uint64(300) * 1000) {
    const int rc = ndb_logevent_get_next(handle, &event, 1000);
    CHECK(rc >= 0, "Failed to read log events");

    /**
     * Check the survivors on a timer rather than once per event.
     * getNodeStatus() is a full ndb_mgm_get_status() round trip per
     * node, so doing it for every event makes this loop read the
     * listener socket slower than the cluster fills it, and the
     * completion this case waits for is never reached.
     */
    const Uint64 now = NdbTick_CurrentMillisecond();
    if (now - lastCheck >= 1000) {
      lastCheck = now;
      for (int i = 0; i < res.getNumDbNodes(); i++) {
        const int node = res.getDbNodeId(i);
        bool isStopped = false;
        for (int j = 0; j < numStopped; j++) {
          if (stopped[j] == node) isStopped = true;
        }
        if (isStopped) continue;
        if (res.getNodeStatus(node) != NDB_MGM_NODE_STATUS_STARTED) {
          g_err << "Node " << node << " is no longer started: it crashed"
                << " or restarted when LCP participant " << victim
                << " failed during the START_LCP_REQ handshake of LCP "
                << lcpId << " (master " << master << ")" << endl;
          return NDBT_FAILED;
        }
      }
    }

    if (rc > 0 && event.type == NDB_LE_LocalCheckpointCompleted &&
        event.LocalCheckpointCompleted.lci >= lcpId) {
      lcpCompleted = true;
      break;
    }
  }
  CHECK(lcpCompleted, "LCP did not complete after the participant failure");
  ndbout_c("LCP %u completed, master %d still started", lcpId, master);
  return NDBT_OK;
}

/**
 * Reproduce a DIH master crash when an LCP participant fails while the
 * master is still waiting for its START_LCP_CONF (see
 * lcpStartParticipantFail above).
 *
 * LcpStartParticipantFail (FreshMaster=1) stops the master first so
 * that the LCP is the first one started by a master that has just
 * taken over. This is the production sequence and it triggers the bug.
 *
 * LcpStartParticipantFailSettledMaster (FreshMaster=0) fails a
 * participant of an LCP started by a master that has already run an
 * LCP round. The bug is masked in this state; the case guards the
 * normal path.
 */
int runLcpStartParticipantFail(NDBT_Context *ctx, NDBT_Step *step) {
  NdbRestarter res;
  const bool freshMaster = ctx->getProperty("FreshMaster", Uint32(1)) != 0;

  if (res.getNumReplicas() < 2) {
    g_err << "[SKIPPED] Test needs at least 2 replicas" << endl;
    return NDBT_SKIPPED;
  }
  if (freshMaster &&
      (res.getNumDbNodes() < 4 || res.getNumNodeGroups() < 2)) {
    g_err << "[SKIPPED] Test needs at least 4 data nodes in at least 2"
          << " node groups" << endl;
    return NDBT_SKIPPED;
  }

  /* Release the log event handle on every return path */
  struct LogEventHandleGuard {
    NdbLogEventHandle handle = NULL;
    ~LogEventHandleGuard() {
      if (handle != NULL) ndb_mgm_destroy_logevent_handle(&handle);
    }
  } guard;
  /**
   * Subscribe at log level 10, not 15. This case only reads
   * LocalCheckpointStarted and LocalCheckpointCompleted, both of
   * which have threshold 7, while LCPFragmentCompleted has threshold
   * 11. At level 15 the handle also receives one LCPFragmentCompleted
   * per fragment and LDM instance, which is hundreds of events per
   * LCP on this cluster, and the events this case waits for end up
   * queued behind them on the listener socket.
   */
  int filter[] = {10, NDB_MGM_EVENT_CATEGORY_CHECKPOINT, 0};
  guard.handle = ndb_mgm_create_logevent_handle(res.handle, filter);
  CHECK(guard.handle != NULL, "Failed to create log event handle");

  const int master = res.getMasterNodeId();
  int nextMaster = -1;
  int victim = -1;

  if (freshMaster) {
    nextMaster = res.getNextMasterNodeId(master);
    /* The old master and the victim are dead at the same time, so the
     * victim must belong to another node group than the old master. */
    for (int i = 0; i < 50; i++) {
      victim = res.getRandomNodeOtherNodeGroup(master, rand());
      if (victim != -1 && victim != nextMaster) break;
      victim = -1;
    }
    CHECK(victim != -1, "Failed to select a victim node");
    ndbout_c("master = %d, next master = %d, victim = %d", master,
             nextMaster, victim);
  } else {
    victim = res.getRandomNotMasterNodeId(rand());
    CHECK(victim != -1, "Failed to select a victim node");
    ndbout_c("master = %d, victim = %d", master, victim);
  }

  int stopped[2];
  int numStopped = 0;
  const int result =
      lcpStartParticipantFail(res, guard.handle, freshMaster, master,
                              nextMaster, victim, stopped, numStopped);

  /* Bring the stopped nodes back, also after a failure */
  res.insertErrorInAllNodes(0);
  if (numStopped > 0) {
    ndbout_c("Restarting the stopped nodes");
    CHECK(res.startNodes(stopped, numStopped) == 0, "Failed to start nodes");
    CHECK(res.waitNodesStarted(stopped, numStopped, 300) == 0,
          "Stopped nodes did not rejoin");
  }
  CHECK(res.waitClusterStarted() == 0, "Cluster did not fully start");
  return result;
}

/**
 * Bring the cluster back to fully started, starting any node that
 * ended up in not-started state (nodes stopped with nostart, or
 * crashed nodes when StopOnError is set).
 */
static int restartBarrierRecoverAll(NdbRestarter &res) {
  for (int retry = 0; retry < 120; retry++) {
    bool allStarted = true;
    for (int i = 0; i < res.getNumDbNodes(); i++) {
      int nodeId = res.getDbNodeId(i);
      const int status = res.getNodeStatus(nodeId);
      if (status == NDB_MGM_NODE_STATUS_NOT_STARTED) {
        res.startNodes(&nodeId, 1);
        allStarted = false;
      } else if (status != NDB_MGM_NODE_STATUS_STARTED) {
        allStarted = false;
      }
    }
    if (allStarted) return NDBT_OK;
    NdbSleep_SecSleep(5);
  }
  g_err << "Cluster did not return to fully started state" << endl;
  return NDBT_FAILED;
}

int runRestartBarrierWaitRelease(NDBT_Context *ctx, NDBT_Step *step) {
  NdbRestarter res;
  int r = restartBarrierCheckPrereqs(res);
  if (r != NDBT_OK) return r;
  int stalledNode, parkedNode;
  if (restartBarrierPickNodes(res, stalledNode, parkedNode)) return NDBT_FAILED;
  if (restartBarrierStallAndPark(res, stalledNode, parkedNode))
    return NDBT_FAILED;

  /* The barrier must hold while the stalled node is below phase 110 */
  NdbSleep_SecSleep(3);
  if (res.getNodeStatus(parkedNode) != NDB_MGM_NODE_STATUS_STARTING) {
    g_err << "Node " << parkedNode << " did not stay parked at the barrier"
          << endl;
    return NDBT_FAILED;
  }

  /* Release the stalled node, both must now complete together */
  if (restartBarrierClearStall(res, stalledNode)) return NDBT_FAILED;
  if (res.waitClusterStarted(600)) return NDBT_FAILED;
  return NDBT_OK;
}

int runRestartBarrierSelfRelease(NDBT_Context *ctx, NDBT_Step *step) {
  NdbRestarter res;
  int r = restartBarrierCheckPrereqs(res);
  if (r != NDBT_OK) return r;
  int stalledNode, parkedNode;
  if (restartBarrierPickNodes(res, stalledNode, parkedNode)) return NDBT_FAILED;

  /**
   * Suppress the master's barrier Grant (EI 1027). The parked nodes
   * must then complete through the local release evaluation, which is
   * the release path under an old-version master in a mixed-version
   * cluster (a state this homogeneous test cluster cannot enter for
   * real).
   */
  const int master = res.getMasterNodeId();
  ndbout_c("suppressing restart barrier Grant on master %u", master);
  if (res.insertErrorInNode(master, 1027)) return NDBT_FAILED;

  int result = NDBT_FAILED;
  do {
    if (restartBarrierStallAndPark(res, stalledNode, parkedNode)) break;

    /* The barrier must hold while the stalled node is below phase 110 */
    NdbSleep_SecSleep(3);
    if (res.getNodeStatus(parkedNode) != NDB_MGM_NODE_STATUS_STARTING) {
      g_err << "Node " << parkedNode << " did not stay parked at the barrier"
            << endl;
      break;
    }

    /**
     * Release the stall; with the Grant suppressed both nodes must
     * still complete, each through its own local release.
     */
    if (restartBarrierClearStall(res, stalledNode)) break;
    if (res.waitClusterStarted(600)) {
      g_err << "Parked nodes did not release themselves with the master"
            << " Grant suppressed" << endl;
      break;
    }
    result = NDBT_OK;
  } while (0);

  res.insertErrorInAllNodes(0);
  return result;
}

int runRestartBarrierRepeatedWaves(NDBT_Context *ctx, NDBT_Step *step) {
  NdbRestarter res;
  int r = restartBarrierCheckPrereqs(res);
  if (r != NDBT_OK) return r;

  int stalledNode, parkedNode;
  if (restartBarrierPickNodes(res, stalledNode, parkedNode))
    return NDBT_FAILED;

  for (int wave = 0; wave < 2; wave++) {
    ndbout_c("restart barrier wave %u: stalled node %u, parked node %u",
             wave + 1, stalledNode, parkedNode);
    if (restartBarrierStallAndPark(res, stalledNode, parkedNode))
      return NDBT_FAILED;

    if (restartBarrierExpectNodeRestartLock(step, true) != NDBT_OK)
      return NDBT_FAILED;

    NdbSleep_SecSleep(3);
    if (res.getNodeStatus(parkedNode) !=
        NDB_MGM_NODE_STATUS_STARTING) {
      g_err << "Node " << parkedNode
            << " did not remain parked in wave " << wave + 1 << endl;
      return NDBT_FAILED;
    }

    if (restartBarrierClearStall(res, stalledNode))
      return NDBT_FAILED;
    if (res.waitClusterStarted(600))
      return NDBT_FAILED;

    /* Allow the final asynchronous unlock to reach the DICT master. */
    NdbSleep_SecSleep(1);
    if (restartBarrierExpectNodeRestartLock(step, false) != NDBT_OK)
      return NDBT_FAILED;

    const int previousStalledNode = stalledNode;
    stalledNode = parkedNode;
    parkedNode = previousStalledNode;
  }

  return NDBT_OK;
}

int runRestartBarrierStarterFail(NDBT_Context *ctx, NDBT_Step *step) {
  NdbRestarter res;
  int r = restartBarrierCheckPrereqs(res);
  if (r != NDBT_OK) return r;
  int stalledNode, parkedNode;
  if (restartBarrierPickNodes(res, stalledNode, parkedNode)) return NDBT_FAILED;
  if (restartBarrierStallAndPark(res, stalledNode, parkedNode))
    return NDBT_FAILED;

  /**
   * Kill the stalled node. Its failure must release the barrier so
   * that the parked node completes its start.
   */
  ndbout_c("killing stalled node %u", stalledNode);
  if (res.restartOneDbNode(stalledNode, false, true, true)) return NDBT_FAILED;
  if (restartBarrierCheckSurvived(res, parkedNode)) return NDBT_FAILED;
  if (res.waitNodesStarted(&parkedNode, 1, 300)) return NDBT_FAILED;

  /* The killed node starts fresh (new process, no stall) */
  return restartBarrierRecoverAll(res);
}

int runRestartBarrierStartedNodeFail(NDBT_Context *ctx, NDBT_Step *step) {
  NdbRestarter res;
  int r = restartBarrierCheckPrereqs(res);
  if (r != NDBT_OK) return r;
  int stalledNode, parkedNode;
  if (restartBarrierPickNodes(res, stalledNode, parkedNode)) return NDBT_FAILED;
  if (restartBarrierStallAndPark(res, stalledNode, parkedNode))
    return NDBT_FAILED;

  int peerNode = res.getRandomNodeSameNodeGroup(parkedNode, rand());
  if (peerNode == -1 || peerNode == parkedNode) return NDBT_FAILED;

  /**
   * Crash the parked node's started node group peer. The parked node
   * must survive (before the restart barrier existed a restarting
   * node died with NDBD_EXIT_SR_OTHERNODEFAILED here) and its node
   * group is then represented only by the parked node, which also
   * verifies that arbitration counts a parked node as alive. The
   * stalled node is still below the barrier and dies on the failure
   * of a started node; its death releases the barrier and the parked
   * node completes its start.
   */
  ndbout_c("crashing started node %u", peerNode);
  if (res.restartOneDbNode(peerNode, false, true, true)) return NDBT_FAILED;
  if (restartBarrierCheckSurvived(res, parkedNode)) return NDBT_FAILED;
  if (res.waitNodesStarted(&parkedNode, 1, 300)) return NDBT_FAILED;

  return restartBarrierRecoverAll(res);
}

int runRestartBarrierMasterFail(NDBT_Context *ctx, NDBT_Step *step) {
  NdbRestarter res;
  int r = restartBarrierCheckPrereqs(res);
  if (r != NDBT_OK) return r;

  /**
   * The stalled node must be in a different node group than the
   * master: the stalled node dies together with the master failure
   * (it is below the barrier), and if they shared a node group that
   * group would lose both its members and the cluster would go down.
   * The parked node is chosen as the master's node group peer, so
   * that group stays represented by the parked (recovered) node.
   */
  const int master = res.getMasterNodeId();
  int stalledNode = res.getRandomNodeOtherNodeGroup(master, rand());
  int parkedNode = res.getRandomNodeSameNodeGroup(master, rand());
  if (stalledNode == -1 || parkedNode == -1 || parkedNode == master)
    return NDBT_FAILED;
  if (restartBarrierStallAndPark(res, stalledNode, parkedNode))
    return NDBT_FAILED;

  /**
   * A restarted node normally has the newest dynamic ID and therefore
   * cannot become president. Make the parked node the deterministic
   * successor on every QMGR before crashing the current master.
   */
  int dynamicId[] = {DumpStateOrd::QmgrSetDynamicId, parkedNode, 1};
  if (res.dumpStateAllNodes(dynamicId, 3)) {
    g_err << "Failed to make parked node " << parkedNode
          << " the next master" << endl;
    return NDBT_FAILED;
  }

  /**
   * Crash the master. The parked node must survive the master
   * takeover (previously it died in DBDIH with
   * NDBD_EXIT_MASTER_FAILURE_DURING_NR or in QMGR with 2308). The
   * stalled node dies on the master failure; its death must release
   * the barrier under the new master, which validates that the
   * barrier state survives a master takeover (barrier reports are
   * broadcast to all NDBCNTRs).
   */
  ndbout_c("crashing master node %u", master);
  if (res.restartOneDbNode(master, false, true, true)) return NDBT_FAILED;
  if (restartBarrierCheckSurvived(res, parkedNode)) return NDBT_FAILED;
  if (res.waitNodesStarted(&parkedNode, 1, 300)) return NDBT_FAILED;

  if (res.getMasterNodeId() != parkedNode) {
    g_err << "Parked node " << parkedNode
          << " did not become master; master is "
          << res.getMasterNodeId() << endl;
    return NDBT_FAILED;
  }

  return restartBarrierRecoverAll(res);
}

int runRestartBarrierMasterFailDictLock(NDBT_Context *ctx,
                                        NDBT_Step *step) {
  NdbRestarter res;
  int r = restartBarrierCheckPrereqs(res);
  if (r != NDBT_OK) return r;

  const int master = res.getMasterNodeId();
  int stalledNode = res.getRandomNodeOtherNodeGroup(master, rand());
  int parkedNode = res.getRandomNodeSameNodeGroup(master, rand());
  if (stalledNode == -1 || parkedNode == -1 || parkedNode == master)
    return NDBT_FAILED;
  if (restartBarrierStallAndPark(res, stalledNode, parkedNode))
    return NDBT_FAILED;

  /**
   * Once the barrier is released, hold the parked node immediately
   * after phase 110. It remains fully recovered and keeps its
   * NodeRestartLock, giving the test a deterministic interval in
   * which to inspect the reconstructed lock queue.
   */
  int stallAfterBarrier[] = {DumpStateOrd::NdbcntrStallStartPhase,
                             RESTART_BARRIER_PHASE + 1};
  if (res.dumpStateOneNode(parkedNode, stallAfterBarrier, 2))
    return NDBT_FAILED;

  if (restartBarrierExpectNodeRestartLock(step, true) != NDBT_OK)
    return NDBT_FAILED;

  /**
   * Make the parked lock holder the successor. Its local DIH lock
   * record must be re-registered in its new local DICT master.
   */
  int dynamicId[] = {DumpStateOrd::QmgrSetDynamicId, parkedNode, 1};
  if (res.dumpStateAllNodes(dynamicId, 3)) {
    g_err << "Failed to make parked node " << parkedNode
          << " the next master" << endl;
    return NDBT_FAILED;
  }

  ndbout_c("crashing master node %u with NodeRestartLock held by node %u",
           master, parkedNode);
  if (res.restartOneDbNode(master, false, true, true))
    return NDBT_FAILED;
  if (restartBarrierCheckSurvived(res, parkedNode))
    return NDBT_FAILED;

  for (int retry = 0;
       retry < 60 && res.getMasterNodeId() != parkedNode;
       retry++) {
    NdbSleep_SecSleep(1);
  }
  if (res.getMasterNodeId() != parkedNode) {
    g_err << "Parked node " << parkedNode
          << " did not become master; master is "
          << res.getMasterNodeId() << endl;
    return NDBT_FAILED;
  }

  NdbSleep_SecSleep(3);
  if (res.getNodeStatus(parkedNode) != NDB_MGM_NODE_STATUS_STARTING) {
    g_err << "Parked master node " << parkedNode
          << " did not remain stalled after the barrier" << endl;
    return NDBT_FAILED;
  }

  /**
   * This is the central assertion: the old master's lock queue is
   * gone, so BusyWithNR can only come from NodeRestartLockTakeover
   * rebuilding the lock in the new master.
   */
  if (restartBarrierExpectNodeRestartLock(step, true, true) != NDBT_OK)
    return NDBT_FAILED;

  if (restartBarrierClearStall(res, parkedNode))
    return NDBT_FAILED;
  if (res.waitNodesStarted(&parkedNode, 1, 300))
    return NDBT_FAILED;
  if (restartBarrierRecoverAll(res))
    return NDBT_FAILED;

  return restartBarrierExpectNodeRestartLock(step, false);
}

int runRestartBarrierMasterFailRemoteDictLock(NDBT_Context *ctx,
                                              NDBT_Step *step) {
  NdbRestarter res;
  int r = restartBarrierCheckPrereqs(res);
  if (r != NDBT_OK) return r;

  /**
   * Keep the parked node in the old master's node group. The successor
   * is the started peer of the stalled node in the other node group,
   * making the parked lock holder remote from the new DICT master.
   */
  const int master = res.getMasterNodeId();
  int stalledNode = res.getRandomNodeOtherNodeGroup(master, rand());
  int parkedNode = res.getRandomNodeSameNodeGroup(master, rand());
  if (stalledNode == -1 || parkedNode == -1 || parkedNode == master)
    return NDBT_FAILED;

  int successorNode =
      res.getRandomNodeSameNodeGroup(stalledNode, rand());
  if (successorNode == -1 || successorNode == stalledNode ||
      successorNode == master || successorNode == parkedNode)
    return NDBT_FAILED;

  if (restartBarrierStallAndPark(res, stalledNode, parkedNode))
    return NDBT_FAILED;

  int stallAfterBarrier[] = {DumpStateOrd::NdbcntrStallStartPhase,
                             RESTART_BARRIER_PHASE + 1};
  if (res.dumpStateOneNode(parkedNode, stallAfterBarrier, 2))
    return NDBT_FAILED;

  if (restartBarrierExpectNodeRestartLock(step, true) != NDBT_OK)
    return NDBT_FAILED;

  int dynamicId[] = {DumpStateOrd::QmgrSetDynamicId, successorNode, 1};
  if (res.dumpStateAllNodes(dynamicId, 3)) {
    g_err << "Failed to make started node " << successorNode
          << " the next master" << endl;
    return NDBT_FAILED;
  }

  ndbout_c("crashing master node %u; successor %u, remote lock holder %u",
           master, successorNode, parkedNode);
  if (res.restartOneDbNode(master, false, true, true))
    return NDBT_FAILED;
  if (restartBarrierCheckSurvived(res, parkedNode))
    return NDBT_FAILED;

  for (int retry = 0;
       retry < 60 && res.getMasterNodeId() != successorNode;
       retry++) {
    NdbSleep_SecSleep(1);
  }
  if (res.getMasterNodeId() != successorNode) {
    g_err << "Started node " << successorNode
          << " did not become master; master is "
          << res.getMasterNodeId() << endl;
    return NDBT_FAILED;
  }

  NdbSleep_SecSleep(3);
  if (res.getNodeStatus(parkedNode) != NDB_MGM_NODE_STATUS_STARTING) {
    g_err << "Remote lock holder " << parkedNode
          << " did not remain stalled after the barrier" << endl;
    return NDBT_FAILED;
  }

  /**
   * BusyWithNR now depends on the parked node reporting its private
   * DIH lock record to the new remote DICT master.
   */
  if (restartBarrierExpectNodeRestartLock(step, true, true) != NDBT_OK)
    return NDBT_FAILED;

  if (restartBarrierClearStall(res, parkedNode))
    return NDBT_FAILED;
  if (res.waitNodesStarted(&parkedNode, 1, 300))
    return NDBT_FAILED;
  if (restartBarrierRecoverAll(res))
    return NDBT_FAILED;

  return restartBarrierExpectNodeRestartLock(step, false);
}

int runRestartBarrierServeWhileParked(NDBT_Context *ctx, NDBT_Step *step) {
  NdbRestarter res;
  int r = restartBarrierCheckPrereqs(res);
  if (r != NDBT_OK) return r;
  int stalledNode, parkedNode;
  if (restartBarrierPickNodes(res, stalledNode, parkedNode)) return NDBT_FAILED;
  if (restartBarrierStallAndPark(res, stalledNode, parkedNode))
    return NDBT_FAILED;

  /**
   * A node parked at the restart barrier must serve transactions as
   * TC although it still reports "starting" to the MGM server: the
   * NDB API marks it alive on the next API_REGCONF heartbeat and
   * DBTC accepts remote TCSEIZEREQ at start phase >= 110. Start
   * transactions hinted at the parked node (the hint is only honored
   * if the API considers the node usable) and execute a committed
   * read through it.
   */
  Ndb *pNdb = GETNDB(step);
  HugoOperations hugoOps(*ctx->getTab());
  bool served = false;
  for (int retry = 0; retry < 60 && !served; retry++) {
    if (hugoOps.startTransaction(pNdb, parkedNode, 0) == 0) {
      if (hugoOps.getTransaction()->getConnectedNodeId() ==
          (Uint32)parkedNode) {
        if (hugoOps.pkReadRecord(pNdb, 0) != 0) {
          hugoOps.closeTransaction(pNdb);
          return NDBT_FAILED;
        }
        if (hugoOps.execute_Commit(pNdb) == 0) {
          served = true;
        }
      }
      hugoOps.closeTransaction(pNdb);
    }
    if (!served) NdbSleep_SecSleep(1);
  }
  if (!served) {
    g_err << "Parked node " << parkedNode
          << " did not serve any transaction as TC" << endl;
    return NDBT_FAILED;
  }
  ndbout_c("parked node %u served a committed read as TC", parkedNode);

  /* While serving, the node must still report "starting" to the MGMd */
  if (res.getNodeStatus(parkedNode) != NDB_MGM_NODE_STATUS_STARTING) {
    g_err << "Node " << parkedNode
          << " no longer reports starting while parked" << endl;
    return NDBT_FAILED;
  }

  /* Release the stalled node and finish */
  if (restartBarrierClearStall(res, stalledNode)) return NDBT_FAILED;
  if (res.waitClusterStarted(600)) return NDBT_FAILED;
  return NDBT_OK;
}

int runRestartBarrierTimeout(NDBT_Context *ctx, NDBT_Step *step) {
  NdbRestarter res;
  int r = restartBarrierCheckPrereqs(res);
  if (r != NDBT_OK) return r;
  int stalledNode, parkedNode;
  if (restartBarrierPickNodes(res, stalledNode, parkedNode)) return NDBT_FAILED;
  if (restartBarrierStallAndPark(res, stalledNode, parkedNode))
    return NDBT_FAILED;

  /**
   * Set RestartBarrierTimeout to 5 seconds on the parked node; it
   * must then complete its start alone (fail open) although the
   * stalled node is still below the barrier.
   */
  int dump[] = {DumpStateOrd::NdbcntrSetRestartBarrierTimeout, 5000};
  if (res.dumpStateOneNode(parkedNode, dump, 2)) return NDBT_FAILED;
  if (res.waitNodesStarted(&parkedNode, 1, 120)) return NDBT_FAILED;

  /* Release the stalled node and finish */
  if (restartBarrierClearStall(res, stalledNode)) return NDBT_FAILED;
  if (res.waitClusterStarted(600)) return NDBT_FAILED;
  return NDBT_OK;
}

/**
 * Regression stress for a leaked LCP_SCANNED_BIT in the DBTUP page map.
 * Crash signature of the bug: error 2341, the row count ndbrequire at
 * the end of a full fragment LCP in Backup.cpp, with
 * skip_all_page_lcp_scanned_bit set in the counter printout.
 *
 * The bit is planted in the page map when a page is dropped while the
 * fragment's own LCP scan is active, and must be consumed by that same
 * scan when it reaches the page slot. A bit that survives the scan makes
 * the next LCP of the fragment skip a live page and lose its rows from
 * the checkpoint. The workload that exposes the windows is a table
 * whose rows are deleted and re-inserted wholesale at high frequency
 * while LCPs run back to back, so that delete-all + re-insert cycles
 * land inside every phase of the fragment LCP scan.
 *
 * One step churns, one step drives LCPs continuously. On debug builds
 * the kernel leak detection (clear_leaked_lcp_scanned_bits at LCP scan
 * end and the checks in the page map alloc/release paths) turns any
 * leak into an immediate data node failure which fails the test. On
 * production builds the same holds when the cluster is configured with
 * CrashOnLeakedLcpScannedBit=1; otherwise a leak is healed and
 * reported in the node log.
 */
int runLcpScannedBitChurn(NDBT_Context *ctx, NDBT_Step *step) {
  Ndb *pNdb = GETNDB(step);
  int rows = (int)ctx->getProperty("ChurnRows", Uint32(0));
  if (rows == 0) rows = ctx->getNumRecords();
  HugoOperations hugoOps(*ctx->getTab());
  /**
   * NDB transactions are atomic, so a failed delete-all or insert-all
   * leaves the row set unchanged and the phase can simply be retried.
   */
  bool rows_present = false;
  Uint64 cycles = 0;
  while (!ctx->isTestStopped()) {
    const bool do_insert = !rows_present;
    int res = hugoOps.startTransaction(pNdb);
    if (res == 0) {
      /**
       * Define the delete-all or insert-all in chunks with NoCommit
       * executes so a large ChurnRows setting does not exhaust
       * operation records; the final Commit keeps the cycle atomic.
       */
      const int chunk = 256;
      for (int r = 0; r < rows && res == 0; r += chunk) {
        const int n = (rows - r) < chunk ? (rows - r) : chunk;
        if (do_insert)
          res = hugoOps.pkInsertRecord(pNdb, r, n, (int)cycles);
        else
          res = hugoOps.pkDeleteRecord(pNdb, r, n);
        if (res == 0 && (r + n) < rows) res = hugoOps.execute_NoCommit(pNdb);
      }
      if (res == 0) res = hugoOps.execute_Commit(pNdb);
    }
    if (res == 0) {
      rows_present = do_insert;
      if (rows_present) cycles++;
    } else {
      if (hugoOps.getNdbError().status != NdbError::TemporaryError) {
        g_err << "Churn " << (do_insert ? "insert" : "delete")
              << " failed: " << hugoOps.getNdbError() << endl;
        hugoOps.closeTransaction(pNdb);
        ctx->stopTest();
        return NDBT_FAILED;
      }
      NdbSleep_MilliSleep(10);
    }
    hugoOps.closeTransaction(pNdb);
  }
  g_err << "Churn cycles completed: " << cycles << endl;
  if (cycles < 10) {
    g_err << "Churn was too slow to exercise the LCP scan windows" << endl;
    return NDBT_FAILED;
  }
  return NDBT_OK;
}

int runLcpScannedBitLcps(NDBT_Context *ctx, NDBT_Step *step) {
  NdbRestarter restarter;
  const int loops = ctx->getNumLoops();
  const int delay_ms = (int)ctx->getProperty("LcpDelayMs", Uint32(200));
  int result = NDBT_OK;
  for (int i = 0; i < loops && !ctx->isTestStopped(); i++) {
    int val = DumpStateOrd::DihStartLcpImmediately;
    if (restarter.dumpStateAllNodes(&val, 1) != 0) {
      g_err << "Failed to start LCP, a data node may have failed" << endl;
      result = NDBT_FAILED;
      break;
    }
    NdbSleep_MilliSleep(delay_ms);
  }
  ctx->stopTest();
  return result;
}

int runTcTakeoverReopenOlderGciBehindNewerGci(NDBT_Context *ctx,
                                              NDBT_Step *step) {
  /**
  Reproducer for Bug#36907359.
  The test starts a transaction on a non-master TC, lets it reach commit in
  an old GCI X without completing, and then crashes that TC node. Before the
  crash is handled, the test starts a real transaction on the master TC in a
  newer GCI Y and keeps Y open. TC takeover must then roll forward the old
  transaction in X while the master TC is still tracking newer GCI Y.

    Flow in the test:
      1. 8133 is set on the victim TC.
         It delays COMPLETE for the victim transaction in old GCI X, then
         crashes the victim and leaves that transaction for takeover.
      2. 8134 is set on the master TC.
         Before the victim crashes, the test starts a real transaction pinned
         to TC instance(1) of the the master. That transaction commits in later
         GCI Y.  The complete010Lab() hook delays its COMPLETE, so GCI Y remains
         in the master TC GCI list. 8134 also delays GCP_NOMORETRANS during node
         failure handling, so X is not reopened before takeover.
      3. During takeover, the master rolls forward the victim's old transaction
         in GCI X. That goes through completeTransAtTakeOverDoOne() and then
         commitGciHandling(X).
  */
  NdbRestarter restarter;

  if (restarter.waitClusterStarted(30) != 0) {
    g_err << "Cluster is not started" << endl;
    return NDBT_FAILED;
  }

  if (restarter.getNumDbNodes() < 2) {
    g_err << "Need at least two data nodes" << endl;
    return NDBT_SKIPPED;
  }

  const int master = restarter.getMasterNodeId();
  const int victim = restarter.getRandomNotMasterNodeId(rand());

  g_err << "Master TC node " << master << ", victim TC node " << victim << endl;

  // NRT_NoStart_Restart: restart the victim after the 8133 crash, but leave
  // it in nostart so TC takeover runs while the victim is still down.
  const int restartOnError[] = {DumpStateOrd::CmvmiSetRestartOnErrorInsert, 1};
  if (restarter.dumpStateOneNode(victim, restartOnError, 2) != 0) {
    return NDBT_FAILED;
  }

  // Delay complete010Lab() once for the master transaction in newer GCI Y,
  // so Y stays in the TC GCI list.
  if (restarter.insertErrorInNode(master, 8134) != 0) {
    return NDBT_FAILED;
  }
  if (restarter.insertErrorInNode(victim, 8133) != 0) {
    return NDBT_FAILED;
  }

  Ndb *ndb = GETNDB(step);
  HugoOperations victimOps(*ctx->getTab());
  if (victimOps.startTransaction(ndb, victim, 0) != NDBT_OK) {
    return NDBT_FAILED;
  }
  if (victimOps.pkUpdateRecord(ndb, 1, 1) != NDBT_OK) {
    return NDBT_FAILED;
  }
  if (victimOps.execute_NoCommit(ndb) != NDBT_OK) {
    return NDBT_FAILED;
  }

  NdbTransaction *victimTrans = victimOps.getTransaction();
  victimTrans->executeAsynchPrepare(Commit, callback, nullptr, AbortOnError);
  ndb->sendPreparedTransactions(1);
  g_err << "Victim async commit sent" << endl;

  // Victim is now blocked committing in GCI X and will fail in ~6s.
  // Let the victim reach the 8133-blocked commit path before creating GCI Y.
  NdbSleep_MilliSleep(2000);

  HugoOperations masterOps(*ctx->getTab());
  // In multi TC configs, DBTC instance 1 performs takeover. Keep GCI Y open
  // there.
  if (masterOps.startTransaction(ndb, master, 1) != NDBT_OK) {
    restarter.insertErrorInNode(master, 0);
    return NDBT_FAILED;
  }
  if (masterOps.pkUpdateRecord(ndb, 2, 1) != NDBT_OK) {
    restarter.insertErrorInNode(master, 0);
    return NDBT_FAILED;
  }
  if (masterOps.execute_NoCommit(ndb) != NDBT_OK) {
    restarter.insertErrorInNode(master, 0);
    return NDBT_FAILED;
  }
  // NDBT created tables are READ_PRIMARY, so the test will not block waiting
  // for commit ack. READ_BACKUP tables may block here waiting for the ack
  if (masterOps.execute_Commit(ndb) != 0) {
    masterOps.closeTransaction(ndb);
    restarter.insertErrorInNode(master, 0);
    return NDBT_FAILED;
  }
  masterOps.closeTransaction(ndb);

  if (checkOneNodeDead(victim, 30) != 0) {
    g_err << "Victim did not leave STARTED state" << endl;
    restarter.insertErrorInNode(master, 0);
    return NDBT_FAILED;
  }

  if (checkOneNodeDead(master, 5) == 0) {
    g_err << "Master crashed" << endl;
    abort();
  }

  g_err << "Master survived takeover; restarting victim" << endl;
  if (restarter.insertErrorInNode(master, 0) != 0) {
    return NDBT_FAILED;
  }
  /**
   * The takeover completes the victim's asynchronous commit (TCKEY_FAILCONF)
   * and puts it in the Ndb's completed list. Poll it out of that list before
   * the transaction is closed: closing a transaction that is still in a list
   * makes NdbTransaction::release() abort the API in a VM_TRACE build.
   */
  if (ndb->pollNdb(30000, 1) != 1) {
    g_err << "Victim transaction did not complete after the takeover" << endl;
    return NDBT_FAILED;
  }
  victimOps.closeTransaction(ndb);
  if (restarter.waitNodesNoStart(&victim, 1, 30) != 0) {
    g_err << "Victim did not reach nostart after failure" << endl;
    return NDBT_FAILED;
  }
  if (restarter.startNodes(&victim, 1) != 0 ||
      restarter.waitNodesStarted(&victim, 1, 120) != 0) {
    g_err << "Victim did not restart after failure" << endl;
    return NDBT_FAILED;
  }

  ctx->stopTest();
  return NDBT_OK;
}

int runGciWatcher(NDBT_Context *ctx, NDBT_Step *step) {
  /* Setup Event + subscribe, updating ClusterGci property
   * until test stopped
   */
  Ndb *pNdb = GETNDB(step);
  pNdb->setDatabaseName("sys");
  const NdbDictionary::Table *systab_0 =
      pNdb->getDictionary()->getTable("SYSTAB_0");
  if (systab_0 == nullptr) {
    g_err << "Failed to get SYSTAB_0 table"
          << pNdb->getDictionary()->getNdbError() << endl;
    return NDBT_FAILED;
  }

  if (createEvent(pNdb, *systab_0, false, false) != NDBT_OK) {
    g_err << "Failed to create event" << endl;
    return NDBT_FAILED;
  }

  Uint32 result = NDBT_OK;
  NdbEventOperation *eventOp = createEventOperation(pNdb, *systab_0);

  if (eventOp != nullptr) {
    while (!ctx->isTestStopped()) {
      pNdb->pollEvents(1000);
      const Uint64 epoch = pNdb->getLatestGCI();
      g_err << "Latest epoch is " << (epoch >> 32) << "/"
            << (epoch & 0xffffffff) << endl;
      ctx->setProperty("ClusterGci", epoch >> 32);
    }

    pNdb->dropEventOperation(eventOp);
  } else {
    g_err << "Failed to create event operation." << endl;
    result = NDBT_FAILED;
  }
  dropEvent(pNdb, *systab_0);

  return result;
}

bool waitGCPSaveStalled(NDBT_Context *ctx, Uint32 stallSecs = 5,
                        Uint32 maxWaitSecs = 30) {
  Uint32 prevGci = ctx->getProperty("ClusterGci", Uint32(0));
  Uint32 sameSecs = 0;
  require(prevGci != 0);
  while (maxWaitSecs-- && sameSecs < stallSecs) {
    NdbSleep_SecSleep(1);
    Uint32 currGci = ctx->getProperty("ClusterGci", Uint32(0));
    if (currGci == prevGci) {
      if (++sameSecs == stallSecs) {
        return true;
      }
    } else {
      sameSecs = 0;
    }
    prevGci = currGci;
  }

  g_err << "waitGCPSaveStalled : GCP Save not stalled" << endl;
  return false;
}

bool waitGCPSaveResumed(NDBT_Context *ctx, Uint32 maxWaitSecs = 30) {
  Uint32 prevGci = ctx->getProperty("ClusterGci", Uint32(0));
  require(prevGci != 0);
  while (maxWaitSecs--) {
    NdbSleep_SecSleep(1);
    Uint32 currGci = ctx->getProperty("ClusterGci", Uint32(0));
    if (currGci != prevGci) {
      return true;
    }
  }

  g_err << "waitGCPSaveResumed : GCP Save stuck at gci " << prevGci << endl;
  return false;
}

int runPkUpdatesUntilStopRequested(NDBT_Context *ctx, NDBT_Step *step) {
  int result = NDBT_OK;
  int records = ctx->getNumRecords();
  Ndb *pNdb = GETNDB(step);
  const Uint32 totalSteps = step->getStepTypeCount();
  const Uint32 stepNo = step->getStepTypeNo();

  HugoTransactions hugoTrans(*ctx->getTab());
  /* Avoid multiple threads interfering with each other */
  hugoTrans.setThrInfo(totalSteps, stepNo);
  /* Avoid hugoTrans internal retries causing delays */
  hugoTrans.setRetryMax(1);

  g_err << "PkUpdatesUntilStopRequested Step " << stepNo << "/" << totalSteps
        << " starting." << endl;

  while (!ctx->isTestStopped() &&
         ctx->getProperty("UPDATE_STOP_REQUESTED", Uint32(0)) == 0) {
    int batch = 100;

    if (hugoTrans.pkUpdateRecords(pNdb, records, batch) == 0) continue;

    NdbError error = hugoTrans.getNdbError();
    if (error.code == 0 || error.status == NdbError::TemporaryError) {
      NdbSleep_MilliSleep(50);
      continue;
    }
    g_err << "Failing with error " << error;
    return NDBT_FAILED;
  }
  g_err << "PkUpdatesUntilStopRequested Step " << stepNo << "/" << totalSteps
        << " finished." << endl;
  return result;
}

int runGCPSaveAndFileChange(NDBT_Context *ctx, NDBT_Step *step) {
  NdbRestarter restarter;

  const int victim = restarter.getNode(NdbRestarter::NS_RANDOM);
  g_err << "Victim is node " << victim << endl;

  g_err << "Waiting for non zero GCI" << endl;
  Uint32 startGci = 0;
  while ((startGci = ctx->getProperty("ClusterGci", Uint32(0))) == 0 &&
         !ctx->isTestStopped()) {
    NdbSleep_SecSleep(1);
  }
  if (ctx->isTestStopped()) {
    return NDBT_FAILED;
  }
  g_err << "Have Gci " << startGci << endl;

  g_err << "Injecting error 5114" << endl;
  if (restarter.insertErrorInNode(victim, 5114) != NDBT_OK) {
    g_err << "Failed to inject error in node" << endl;
    return NDBT_FAILED;
  }

  int result = NDBT_FAILED;
  do {
    g_err << "Error injected, giving time for GCP stop" << endl;

    if (!waitGCPSaveStalled(ctx)) {
      g_err << "GCP Save did not stall" << endl;
      break;
    }

    g_err << "Give a little more time for updates to accumulate" << endl;
    NdbSleep_SecSleep(10);

    g_err << "Requesting updates to stop" << endl;
    ctx->setProperty("UPDATE_STOP_REQUESTED", Uint32(1));

    g_err << "Giving time for updates to stop" << endl;
    {
      Uint32 noOfRunningSteps = 0;
      Uint32 expectedSteps = 2;  // me + epochWatcher
      do {
        noOfRunningSteps = ctx->getNoOfRunningSteps();
        g_err << "Running steps " << noOfRunningSteps << endl;
        NdbSleep_SecSleep(1);
      } while (noOfRunningSteps > expectedSteps);
    }

    g_err << "Clearing error injection" << endl;
    if (restarter.insertErrorInNode(victim, 0) != NDBT_OK) {
      g_err << "Failed to clear error in node" << endl;
      break;
    }

    g_err << "Error cleared, checking that GCI resumes" << endl;
    if (!waitGCPSaveResumed(ctx)) {
      g_err << "Failed waiting for GCP Save to resume" << endl;
      ctx->stopTest();
      break;
    }
    result = NDBT_OK;
    g_err << "Done" << endl;

  } while (false);

  /* Clear error insertion */
  restarter.insertErrorInNode(victim, 0);

  ctx->stopTest();
  return result;
}

/**
 * Crash a data node twice:
 *
 * 1) When it has saved a GCI, but before it has written that GCI to its own
 *    distributed sysfile. The master then knows a newer completed GCI for the
 *    node than the node itself does.
 * 2) In the node restart that follows, when it has written the local sysfile
 *    before its first local LCP, and before a GCP updates it.
 *
 * The local sysfile then got the older GCI of the node itself. The next node
 * restart failed on that, and so did all restarts after it, until the node
 * was started with --initial.
 */
int runCrashInNodeRestartAfterGcpSave(NDBT_Context *ctx, NDBT_Step *step) {
  NdbRestarter res;
  if (res.getNumReplicas() < 2) {
    g_err << "[SKIPPED] Test needs at least 2 replicas" << endl;
    return NDBT_SKIPPED;
  }
  int nodeId = res.getRandomNotMasterNodeId(rand());
  CHECK(nodeId != -1, "Failed to select a node");
  int restartOnError[] = {DumpStateOrd::CmvmiSetRestartOnErrorInsert, 1};

  ndbout_c("Crash node %d between GCP_SAVE and the write of its sysfile",
           nodeId);
  CHECK(res.dumpStateOneNode(nodeId, restartOnError, 2) == 0,
        "Failed to set restart on error insert");
  CHECK(res.insertErrorInNode(nodeId, 7008) == 0, "Failed to insert 7008");
  CHECK(res.waitNodesNoStart(&nodeId, 1) == 0, "Node did not crash on 7008");

  ndbout_c("Crash node %d in the node restart, before its first local LCP",
           nodeId);
  CHECK(res.dumpStateOneNode(nodeId, restartOnError, 2) == 0,
        "Failed to set restart on error insert");
  CHECK(res.insertErrorInNode(nodeId, 1030) == 0, "Failed to insert 1030");
  CHECK(res.startNodes(&nodeId, 1) == 0, "Failed to start the node");
  // It is still in the not started state just after the request to start
  NdbSleep_SecSleep(3);
  CHECK(res.waitNodesNoStart(&nodeId, 1) == 0, "Node did not crash on 1030");

  ndbout_c("Start node %d", nodeId);
  CHECK(res.startNodes(&nodeId, 1) == 0, "Failed to start the node");
  CHECK(res.waitNodesStarted(&nodeId, 1) == 0,
        "Node did not start after it had crashed in a node restart");
  CHECK(res.waitClusterStarted() == 0, "Cluster is not started");
  return NDBT_OK;
}

int runLcpScannedBitErrorInsert(NDBT_Context *ctx, NDBT_Step *step) {
  NdbRestarter restarter;
  const int code = (int)ctx->getProperty("LcpErrorInsert", Uint32(0));
  if (code == 0) return NDBT_OK;
  const int tabId = (int)ctx->getTab()->getTableId();
  g_err << "Insert error " << code << " with extra (table id) " << tabId
        << endl;
  int dump[] = {DumpStateOrd::BackupErrorInsert, code, tabId};
  if (restarter.dumpStateAllNodes(dump, 3) != 0) {
    g_err << "Failed to insert error " << code << endl;
    return NDBT_FAILED;
  }
  return NDBT_OK;
}

int runLcpScannedBitFinish(NDBT_Context *ctx, NDBT_Step *step) {
  NdbRestarter restarter;
  int dump[] = {DumpStateOrd::BackupErrorInsert, 0, 0};
  restarter.dumpStateAllNodes(dump, 3);
  if (restarter.waitClusterStarted(120) != 0) {
    g_err << "A data node failed during the test" << endl;
    return NDBT_FAILED;
  }
  return NDBT_OK;
}

/* ------------------------------------------------------------------------
 * RONDB-1120 CTE node-failure cases (node_failure_test_plan.md, section 4).
 *
 * Shared fixtures: a CTE source table and its projection descriptor
 * (CteQueryUtil), and a leak-check pass over the DUMP codes that crash a
 * node if any join-agg record survived (I4 in the plan).
 * ------------------------------------------------------------------------ */
/* Enough rows that the aggregate is non-trivial and that, with the 64-row
 * main scan batch NF-1 uses, every fragment scan spans many batches, so a
 * close after the first batch always finds scans to close on every node. */
static const Uint32 CTE_NF_ROWS = 32768;
static const Uint32 CTE_NF_GROUPS = 64;
static const Uint32 CTE_NF_ITERATIONS = 3;

/* pkIndex also creates the ordered index that MySQL names PRIMARY on
 * cte_nf_src(pk): ScanAggMain's aggregate leaf scans it. These fixtures
 * are created through the NDB API while the mysqlds are down, so nothing
 * else creates it (testPartitioning does the same). */
static int cteNfCreateTables(NDBT_Context *ctx, NDBT_Step *step,
                             bool pkIndex) {
  Ndb *ndb = GETNDB(step);
  if (CteQueryUtil::createTables(ndb) != 0) {
    g_err << "CteQueryUtil::createTables failed: "
          << ndb->getDictionary()->getNdbError().message << endl;
    return NDBT_FAILED;
  }
  if (pkIndex) {
    NdbDictionary::Dictionary *dict = ndb->getDictionary();
    NdbDictionary::Index idx;
    idx.setType(NdbDictionary::Index::OrderedIndex);
    idx.setLogging(false);
    idx.setTable(CteQueryUtil::SRC_TABLE);
    idx.setName("PRIMARY");
    idx.addColumnName("pk");
    if (dict->createIndex(idx) != 0) {
      g_err << "Creating the PRIMARY ordered index of "
            << CteQueryUtil::SRC_TABLE << " failed: "
            << dict->getNdbError().message << endl;
      return NDBT_FAILED;
    }
  }
  const Uint32 groups = ctx->getProperty("CteNfGroups", CTE_NF_GROUPS);
  if (CteQueryUtil::loadTable(ndb, CTE_NF_ROWS, groups) != 0) {
    g_err << "CteQueryUtil::loadTable failed" << endl;
    return NDBT_FAILED;
  }
  return NDBT_OK;
}

static int runCteNfCreateTables(NDBT_Context *ctx, NDBT_Step *step) {
  return cteNfCreateTables(ctx, step, /* pkIndex */ false);
}

static int runCteNfCreateTablesPkIndex(NDBT_Context *ctx, NDBT_Step *step) {
  return cteNfCreateTables(ctx, step, /* pkIndex */ true);
}

static int runCteNfDropTables(NDBT_Context *ctx, NDBT_Step *step) {
  CteQueryUtil::dropTables(GETNDB(step));
  return NDBT_OK;
}

/* Run every leak-check DUMP on every node. Each crashes its node on a
 * leak, so a cluster that is still fully started afterwards is the pass. */
static int runCteNfLeakDumps(NdbRestarter &restarter) {
  const int codes[] = {DumpStateOrd::LqhDumpJoinAggStates,
                       DumpStateOrd::LqhDumpCteIterStates,
                       DumpStateOrd::LqhDumpJoinAggIdentity,
                       DumpStateOrd::TcDumpJoinAggRecords,
                       DumpStateOrd::SpjDumpRequests};
  for (unsigned i = 0; i < NDB_ARRAY_SIZE(codes); i++) {
    int dump[] = {codes[i]};
    if (restarter.dumpStateAllNodes(dump, 1) != 0) {
      g_err << "dumpStateAllNodes(" << codes[i] << ") failed" << endl;
      return NDBT_FAILED;
    }
  }
  NdbSleep_MilliSleep(1000);
  if (restarter.waitClusterStarted(30) != 0) {
    g_err << "A leak-check DUMP (2361/2362/2363/2560/2650) crashed a node: "
          << "join-agg records leaked" << endl;
    return NDBT_FAILED;
  }
  return NDBT_OK;
}

/* Run the clean query with the case's shape and require the result
 * loadTable(CTE_NF_ROWS, groups) implies (CteQueryUtil::resultMatches).
 * A temporary error (a transient post-restart effect) gets a second
 * attempt after a pause; any other error or a wrong result fails at
 * once, as RonSQL retries only temporary errors. */
static int runCteNfCheckQuery(
    Ndb *ndb, const char *when,
    CteQueryUtil::Shape shape = CteQueryUtil::LookupMain,
    Uint32 groups = CTE_NF_GROUPS, bool crossNodeLeaf = false) {
  for (int attempt = 0; attempt < 2; attempt++) {
    CteQueryUtil::Options clean;
    clean.shape = shape;
    clean.crossNodeLeaf = crossNodeLeaf;
    CteQueryUtil::Result res;
    const int rc = CteQueryUtil::runQuery(ndb, clean, res);
    if (rc == 0 &&
        CteQueryUtil::resultMatches(shape, res, CTE_NF_ROWS, groups))
      return NDBT_OK;
    g_err << when << ": CTE query attempt " << attempt << " rc=" << rc
          << " failedAt=" << res.failedAt << " ndbError=" << res.ndbError
          << " rows=" << res.rows << " count=" << res.aggCount
          << " sum=" << res.aggSum << " (" << CTE_NF_ROWS << " rows, "
          << groups << " groups loaded)" << endl;
    if (rc == 0 || res.ndbErrorStatus != NdbError::TemporaryError) break;
    NdbSleep_SecSleep(5);
  }
  return NDBT_FAILED;
}

/* Poll a context property with a deadline, so a regression shows up as a
 * failure with a message instead of a step blocked until max-time. */
static bool cteNfWaitProperty(NDBT_Context *ctx, const char *name,
                              Uint32 value, Uint32 timeoutSec) {
  for (Uint32 waited = 0; waited < timeoutSec * 10; waited++) {
    if (ctx->getProperty(name, (Uint32)0) == value) return true;
    if (ctx->isTestStopped()) return false;
    NdbSleep_MilliSleep(100);
  }
  return false;
}

/* The victim of a peer / worker case: a data node other than the
 * transaction coordinator, so the coordinator's own state is among the
 * survivors.  Returns -1 on a single-node cluster. */
static int cteNfPickVictim(NdbRestarter &restarter, Uint32 tcNodeId) {
  for (int i = 0; i < restarter.getNumDbNodes(); i++) {
    const int n = restarter.getDbNodeId(i);
    if ((Uint32)n != tcNodeId) return n;
  }
  return -1;
}

/*
 * NF-1 CteCloseOwedByFailedNode (commit c7faa193ac2).
 *
 * The API closes a CTE scan after its first batch. Error insert 17533 on
 * the victim makes every DBSPJ worker there swallow the close DBTC sends
 * it, so DBTC sits in CLOSING_SCAN with close replies owed by the victim.
 * Killing the victim must let DBTC complete the close through
 * checkScanActiveInFailedLqh: the API's close returns, and no join-agg
 * record leaks. Before the fix the close never returned.
 *
 * The main scan runs with a 64-row batch so that every worker is still
 * mid-scan, and so is sent a close, when the first row reaches the API.
 * The window is judged by ordering: the killer publishes CteNfKillIssued
 * right before it issues the kill, 300 ms after the hook ran. A close
 * that returned before that flag was set completed on its own (nothing
 * was swallowed); one that returned after it was held until the node
 * failure. Both hooks log to the node's out log when they fire.
 */
struct CteCloseOwedArgs {
  NDBT_Context *ctx;
  NdbRestarter *restarter;
  Uint32 iter;
};

static bool cteCloseOwedBeforeClose(void *arg, Uint32 tcNodeId) {
  CteCloseOwedArgs *a = (CteCloseOwedArgs *)arg;
  /* Victim: a data node other than the transaction coordinator, so the
   * owed reply belongs to a worker on the killed node rather than to
   * the coordinator itself (a different scenario). */
  const int victim = cteNfPickVictim(*a->restarter, tcNodeId);
  if (victim < 0) {
    g_err << "No data node other than TC node " << tcNodeId << endl;
    return false;
  }
  if (a->restarter->insertErrorInNode(victim, 17533) != 0) {
    g_err << "insertErrorInNode(" << victim << ", 17533) failed" << endl;
    return false;
  }
  a->ctx->setProperty("CteNfVictim", (Uint32)victim);
  a->ctx->setProperty("CteNfCloseSent", a->iter + 1);
  return true;
}

static int runCteCloseOwedQuery(NDBT_Context *ctx, NDBT_Step *step) {
  Ndb *ndb = GETNDB(step);
  NdbRestarter restarter;
  if (restarter.getNumDbNodes() < 2) {
    g_err << "[SKIPPED] CteCloseOwedByFailedNode needs >= 2 data nodes"
          << endl;
    ctx->stopTest();
    return NDBT_OK;
  }
  /* Baseline: the query shape and the row accounting must be right on a
   * healthy cluster before any failure is injected. */
  if (runCteNfCheckQuery(ndb, "Baseline") != NDBT_OK) {
    ctx->stopTest();
    return NDBT_FAILED;
  }
  Uint32 windowHits = 0;
  for (Uint32 iter = 0; iter < CTE_NF_ITERATIONS; iter++) {
    CteCloseOwedArgs args = {ctx, &restarter, iter};
    CteQueryUtil::Options opt;
    opt.shape = CteQueryUtil::LookupMain;
    opt.closeAfterFirstBatch = true;
    opt.mainBatchRows = 64;
    opt.beforeClose = cteCloseOwedBeforeClose;
    opt.arg = &args;
    CteQueryUtil::Result res;
    g_err << "=== CteCloseOwedByFailedNode iteration " << iter << " ==="
          << endl;
    /* Blocks inside query->close() until DBTC has processed the victim's
     * failure; the killer step provides that failure. */
    const int rc = CteQueryUtil::runQuery(ndb, opt, res);
    if (rc == -2) {
      g_err << "Query build/hook failed at " << res.failedAt << endl;
      ctx->stopTest();
      return NDBT_FAILED;
    }
    if (ctx->getProperty("CteNfCloseSent", (Uint32)0) != iter + 1) {
      g_err << "The close hook never ran (rows=" << res.rows
            << ", rc=" << rc << "): the scan finished before the close"
            << endl;
      ctx->stopTest();
      return NDBT_FAILED;
    }
    /* The window was hit only if the kill was issued before the close
     * returned. The killer publishes CteNfKillIssued right before the
     * kill, 300 ms after the hook ran; an unswallowed close returns long
     * before that. */
    if (ctx->getProperty("CteNfKillIssued", (Uint32)0) == iter + 1) {
      windowHits++;
      g_err << "Close held until the node failure: returned after "
            << res.closeMillis << " ms (rc=" << rc
            << ", ndbError=" << res.ndbError << ")" << endl;
    } else {
      g_err << "Window missed: the close returned on its own after "
            << res.closeMillis << " ms, before the kill was issued (rc="
            << rc << ", rows=" << res.rows << ")" << endl;
    }
    ctx->setProperty("CteNfQueryDone", iter + 1);
    ctx->getPropertyWait("CteNfRestarted", iter + 1);
    if (ctx->isTestStopped()) return NDBT_FAILED;
  }
  if (windowHits == 0) {
    g_err << "The CLOSING_SCAN window was never hit in " << CTE_NF_ITERATIONS
          << " iterations" << endl;
    ctx->stopTest();
    return NDBT_FAILED;
  }
  g_err << "Window hit in " << windowHits << " of " << CTE_NF_ITERATIONS
        << " iterations" << endl;
  /* I5: the same query succeeds after recovery with the full row count.
   * A shortfall here with no error means CTE lookups were routed to the
   * wrong owner after the node rejoined (stale owner list). */
  if (runCteNfCheckQuery(ndb, "Post-recovery") != NDBT_OK) {
    ctx->stopTest();
    return NDBT_FAILED;
  }
  ctx->stopTest();
  return NDBT_OK;
}

static int runCteCloseOwedKiller(NDBT_Context *ctx, NDBT_Step *step) {
  NdbRestarter restarter;
  if (restarter.getNumDbNodes() < 2) return NDBT_OK;
  for (Uint32 iter = 0; iter < CTE_NF_ITERATIONS; iter++) {
    ctx->getPropertyWait("CteNfCloseSent", iter + 1);
    if (ctx->isTestStopped()) return NDBT_OK;
    /* Let the close travel DBTC -> DBSPJ -> the swallowing worker. */
    NdbSleep_MilliSleep(300);
    int victim = (int)ctx->getProperty("CteNfVictim", (Uint32)0);
    /* Published before the kill so the query step can tell a close that
     * was held until the failure from one that returned on its own. */
    ctx->setProperty("CteNfKillIssued", iter + 1);
    g_err << "Killing victim node " << victim
          << " while DBTC waits for its close reply" << endl;
    if (restarter.restartOneDbNode(victim, /* initial */ false,
                                   /* nostart */ true,
                                   /* abort */ true) != 0) {
      g_err << "restartOneDbNode(" << victim << ") failed" << endl;
      ctx->stopTest();
      return NDBT_FAILED;
    }
    if (restarter.waitNodesNoStart(&victim, 1) != 0) {
      g_err << "waitNodesNoStart(" << victim << ") failed" << endl;
      ctx->stopTest();
      return NDBT_FAILED;
    }
    /* I1: the API close must complete once DBTC handled the failure. */
    if (!cteNfWaitProperty(ctx, "CteNfQueryDone", iter + 1, 120)) {
      g_err << "The API close did not complete within 120 s of the node "
            << "failure: DBTC left the scan in CLOSING_SCAN "
            << "(regression of c7faa193ac2)" << endl;
      ctx->stopTest();
      return NDBT_FAILED;
    }
    if (restarter.startNodes(&victim, 1) != 0 ||
        restarter.waitClusterStarted(180) != 0) {
      g_err << "Victim " << victim << " did not rejoin" << endl;
      ctx->stopTest();
      return NDBT_FAILED;
    }
    /* I4 */
    if (runCteNfLeakDumps(restarter) != NDBT_OK) {
      ctx->stopTest();
      return NDBT_FAILED;
    }
    ctx->setProperty("CteNfRestarted", iter + 1);
  }
  return NDBT_OK;
}

/* A subscription to the management server's INFO events (the interface
 * testLcp uses) that waits for a marker the kernel emits with infoEvent.
 * Open it before the action that produces the marker. */
struct CteNfEventListener {
  NdbSocket socket;
  ~CteNfEventListener() {
    if (socket.is_valid()) socket.close();
  }
  bool open(NdbRestarter &restarter) {
    int filter[] = {2, NDB_MGM_EVENT_CATEGORY_INFO, 0};
    socket = ndb_mgm_listen_event_internal(restarter.handle, filter, 0, true);
    return socket.is_valid();
  }
  /* Wait for needle, ignoring lines that also contain ignoredMarker.
   * Ignored events do not reset the deadline. */
  bool waitFor(NDBT_Context *ctx, const char *needle, Uint32 timeoutMs,
               BaseString *matchedLine = nullptr,
               const char *ignoredMarker = nullptr) {
    /**
     * ndb_mgmd writes each event as its text and then "\n" in a second
     * write, without TCP_NODELAY. Nagle's algorithm can hold the "\n"
     * until the client's delayed ACK, up to 200 ms on Linux, and
     * readln_socket fails a line whose end does not arrive within the
     * timeout. 1000 ms as in testLcp.
     */
    SocketInputStream input(socket, 1000);
    const Uint64 start = NdbTick_CurrentMillisecond();
    char line[1024] = {};
    while (!ctx->isTestStopped() &&
           NdbTick_CurrentMillisecond() - start < timeoutMs) {
      input.reset_timeout();
      if (input.gets(line, sizeof(line)) == nullptr) {
        g_err << "Failed to read management events" << endl;
        return false;
      }
      if (strstr(line, needle) != nullptr &&
          (ignoredMarker == nullptr || strstr(line, ignoredMarker) == nullptr)) {
        if (matchedLine != nullptr) matchedLine->assign(line);
        return true;
      }
    }
    return false;
  }
};

/*
 * Shared hold driver for NF-2 through NF-4, NF-6 through NF-9,
 * NF-11, NF-12 and PK-8.
 * An error insert on the picked node holds a protocol operation. Its
 * event identifies the armed node and iteration (the extra error-insert
 * value), and optionally the requester, according to eventNamesRequester.
 * The killer subscribes before the query is armed, waits for the matching
 * hold event and kills the node selected by killTarget. The query must
 * then fail with an error accepted by cteNfNodeFailureError; NF-11 also
 * accepts the park sweeper's temporary error 1274. A TC or API timeout, or
 * a return
 * before the confirmed hold and kill, fails the case.
 *
 * The picker chooses the node to arm once the coordinator is known.
 * Returning -1 skips the case on an unsuitable topology: the iteration's
 * query runs unarmed and the case ends with NDBT_OK and a [SKIPPED] line.
 */
enum CteNfKillTarget {
  CTE_NF_KILL_ARMED = 0,            // the armed node is the victim
  CTE_NF_KILL_EVENT_REQUESTER = 1,  // the event names the victim
  CTE_NF_KILL_COORDINATOR = 2       // the transaction coordinator
};

struct CteNfHoldCase {
  const char *name;      // NDBT case name
  Uint32 insert;         // error insert armed on the picked node, extra = iteration
  const char *eventTag;  // marker the hook emits when it holds a remote request
  const char *hangHint;  // what a query that never completes means
  CteQueryUtil::Shape shape;  // query shape that exercises the held signal
  /* Returns the node to arm, or -1 to skip on this topology. */
  int (*pickVictim)(Ndb *ndb, NdbRestarter &restarter, Uint32 tcNodeId);
  /* Kill the armed node (CTE_NF_KILL_ARMED), the requester named by the
   * event (CTE_NF_KILL_EVENT_REQUESTER), or the transaction coordinator
   * (CTE_NF_KILL_COORDINATOR). In the latter two cases the armed node
   * survives and its insert must be cleared. Only killing the event's
   * requester requires eventNamesRequester; killing the coordinator
   * also supports events without a requester field. */
  CteNfKillTarget killTarget;
  /* Marker the armed node must emit after the kill ("[tag node=A
   * failed=V"), nullptr for none: the proof that it saw the failure. */
  const char *postKillTag;
  /* Optional coordinator choice (0 = the API's), made before the
   * transaction starts so that the picker can find a source for it. */
  int (*chooseTc)(Ndb *ndb, NdbRestarter &restarter);
  /* Whether the hold event carries a "requester=R" field. Feed and
   * redistribution holds name their sender; probe and scan holds do not. */
  bool eventNamesRequester;
  /* CTE0's aggregate leaf looks up pk = grp so feeds cross nodes
   * (CteQueryUtil::Options::crossNodeLeaf); the parking cases need it. */
  bool crossNodeLeaf;
  /* A coordinator kill normally waits for an event naming a requester
   * other than the coordinator, so that requester survives. Set when
   * the coordinator's own requests may be the parked ones (NF-12). */
  bool allowCoordinatorRequester;
};

/* The errors a query may end with after the kill: node-failure reports
 * from DBTC / DBLQH (286) and DBSPJ (20016) and, when the coordinator
 * itself died, the NDB API's own "Node failure caused abort of
 * transaction" codes. TC timeouts and API receive error 4008 must not
 * make a hung protocol pass. */
static bool cteNfNodeFailureError(int code, CteNfKillTarget target) {
  if (code == 286 || code == DbspjErr::NodeFailure) return true;
  if (target != CTE_NF_KILL_COORDINATOR) return false;
  return code == 4010 || code == 4025 || code == 4028 || code == 4031;
}

/* Killing the armed node removes its insert. Killing the requester or
 * coordinator requires clearing the surviving armed node, including on errors. */
static bool cteNfClearSurvivingInsert(NdbRestarter &restarter,
                                     const CteNfHoldCase &hold, int node) {
  if (hold.killTarget == CTE_NF_KILL_ARMED) return true;
  if (restarter.insertErrorInNode(node, 0) != 0) {
    g_err << "Failed to clear error insert " << hold.insert << " on node "
          << node << endl;
    return false;
  }
  return true;
}

/* Error insert 5140 holds only a redistribute request that asks for the
 * flow-control CONF. A sender asks for it when its window crosses 128 KiB
 * (16 KiB on a node armed with 5140), from the node that receives the group crossing it, so one armed node
 * may get no such request in a query, or (NF-9) only the coordinator's.
 * These cases therefore arm every data node but the coordinator and take
 * the holding node from the first matching event, as the RonSQL MTR
 * include cte_nodefail.inc does. pickVictim only checks the topology. */
static bool cteNfArmsEveryPeer(const CteNfHoldCase &hold) {
  return hold.insert == 5140;
}

/* Clear the insert on the data nodes cteNfArmPeers armed, except the
 * killed node and keep (0 for none). */
static bool cteNfClearArmedPeers(NdbRestarter &restarter, Uint32 tcNodeId,
                                 int killed, int keep) {
  bool ok = true;
  for (int i = 0; i < restarter.getNumDbNodes(); i++) {
    const int n = restarter.getDbNodeId(i);
    if ((Uint32)n == tcNodeId || n == killed || n == keep) continue;
    if (restarter.insertErrorInNode(n, 0) != 0) {
      g_err << "Failed to clear the error insert on node " << n << endl;
      ok = false;
    }
  }
  return ok;
}

/* Arm the case's insert, extra = iteration, on every data node but the
 * coordinator. */
static bool cteNfArmPeers(NdbRestarter &restarter, const CteNfHoldCase &hold,
                          Uint32 tcNodeId, Uint32 iteration) {
  for (int i = 0; i < restarter.getNumDbNodes(); i++) {
    const int n = restarter.getDbNodeId(i);
    if ((Uint32)n == tcNodeId) continue;
    if (restarter.insertError2InNode(n, hold.insert, iteration) != 0) {
      g_err << "insertError2InNode(" << n << ", " << hold.insert
            << ") failed" << endl;
      /* A failed management call may still have delivered the insert. */
      cteNfClearArmedPeers(restarter, tcNodeId, 0, 0);
      return false;
    }
  }
  return true;
}

/* Wait up to 30 s for a hold event of this iteration from a node armed by
 * cteNfArmPeers, skipping events whose requester is the coordinator when
 * skipCoordinator is set. Returns the holding node in *node. */
static bool cteNfWaitHeldByPeer(NDBT_Context *ctx, CteNfEventListener &events,
                                const CteNfHoldCase &hold, Uint32 iteration,
                                Uint32 tcNodeId, bool skipCoordinator,
                                int *node, BaseString *line) {
  require(hold.eventNamesRequester);
  BaseString needle;
  needle.assfmt("[%s node=", hold.eventTag);
  const Uint64 start = NdbTick_CurrentMillisecond();
  for (;;) {
    const Uint64 waited = NdbTick_CurrentMillisecond() - start;
    if (waited >= 30000 ||
        !events.waitFor(ctx, needle.c_str(), Uint32(30000 - waited), line))
      return false;
    const char *marker = strstr(line->c_str(), needle.c_str());
    Uint32 held = 0, iter = 0, requester = 0;
    if (marker == nullptr ||
        sscanf(marker + needle.length(), "%u iteration=%u requester=%u]",
               &held, &iter, &requester) != 3) {
      g_err << "Invalid " << hold.eventTag << " marker: " << line->c_str()
            << endl;
      return false;
    }
    if (iter != iteration || held == tcNodeId) continue;
    if (skipCoordinator && requester == tcNodeId) continue;
    *node = (int)held;
    return true;
  }
}

struct CteNfSurvivingInsertGuard {
  NDBT_Context *ctx;
  NdbRestarter *restarter;
  const CteNfHoldCase *hold;
  Uint32 iteration;
  bool cleared;
  int killed;  // the node killed in this iteration, 0 before the kill

  bool clear() {
    const bool everyPeer = cteNfArmsEveryPeer(*hold);
    if (cleared || (hold->killTarget == CTE_NF_KILL_ARMED && !everyPeer) ||
        ctx->getProperty("CteNfArmed", (Uint32)0) != iteration ||
        ctx->getProperty("CteNfSkip", (Uint32)0) == iteration)
      return true;
    if (everyPeer) {
      const Uint32 tc = ctx->getProperty("CteNfTc", (Uint32)0);
      if (!cteNfClearArmedPeers(*restarter, tc, killed, 0)) return false;
    } else {
      const int node = (int)ctx->getProperty("CteNfVictim", (Uint32)0);
      if (!cteNfClearSurvivingInsert(*restarter, *hold, node)) return false;
    }
    cleared = true;
    return true;
  }
  ~CteNfSurvivingInsertGuard() {
    if (!clear()) ctx->stopTest();
  }
};

struct CteNfHoldArgs {
  NDBT_Context *ctx;
  NdbRestarter *restarter;
  Ndb *ndb;
  const CteNfHoldCase *hold;
  Uint32 iter;
};

/* Picker for the peer cases: any data node but the coordinator. */
static int cteNfPickPeer(Ndb *, NdbRestarter &restarter, Uint32 tcNodeId) {
  const int victim = cteNfPickVictim(restarter, tcNodeId);
  if (victim < 0) {
    g_err << "No data node other than TC node " << tcNodeId << endl;
  }
  return victim;
}

static bool cteNfHoldBeforeExecute(void *arg, Uint32 tcNodeId) {
  CteNfHoldArgs *a = (CteNfHoldArgs *)arg;
  const int victim = a->hold->pickVictim(a->ndb, *a->restarter, tcNodeId);
  if (victim < 0) {
    /* Nothing to kill on this topology: let the query run unarmed and
     * have both steps end the case as skipped. */
    a->ctx->setProperty("CteNfSkip", a->iter + 1);
    a->ctx->setProperty("CteNfArmed", a->iter + 1);
    return true;
  }
  if (!cteNfWaitProperty(a->ctx, "CteNfListening", a->iter + 1, 30)) {
    g_err << "Hold event listener was not ready within 30 s" << endl;
    return false;
  }
  const bool everyPeer = cteNfArmsEveryPeer(*a->hold);
  if (everyPeer) {
    if (!cteNfArmPeers(*a->restarter, *a->hold, tcNodeId, a->iter + 1)) {
      return false;
    }
  } else if (a->restarter->insertError2InNode(victim, a->hold->insert,
                                              a->iter + 1) != 0) {
    g_err << "insertError2InNode(" << victim << ", " << a->hold->insert
          << ") failed" << endl;
    /* A failed management call may still have delivered the insert. */
    cteNfClearSurvivingInsert(*a->restarter, *a->hold, victim);
    return false;
  }
  a->ctx->setProperty("CteNfTc", tcNodeId);
  a->ctx->setProperty("CteNfVictim", (Uint32)victim);
  a->ctx->setProperty("CteNfArmed", a->iter + 1);
  /* If the killer exited while we were arming, its guard may have seen
   * no insert for this iteration. Finish that handoff by clearing here.
   * Otherwise the killer's guard now owns cleanup of the published insert. */
  if (a->ctx->isTestStopped()) {
    if (everyPeer) {
      cteNfClearArmedPeers(*a->restarter, tcNodeId, 0, 0);
    } else {
      cteNfClearSurvivingInsert(*a->restarter, *a->hold, victim);
    }
    return false;
  }
  return true;
}

static int runCteNfHoldQuery(NDBT_Context *ctx, NDBT_Step *step,
                             const CteNfHoldCase &hold,
                             bool allowParkSweepError = false) {
  Ndb *ndb = GETNDB(step);
  NdbRestarter restarter;
  if (restarter.getNumDbNodes() < 2) {
    g_err << "[SKIPPED] " << hold.name << " needs >= 2 data nodes" << endl;
    ctx->stopTest();
    return NDBT_OK;
  }
  /* loadTable assigns grp = i % groups; the expected result follows
   * from the shape (CteQueryUtil::resultMatches). */
  const Uint32 groups = ctx->getProperty("CteNfGroups", CTE_NF_GROUPS);
  if (runCteNfCheckQuery(ndb, "Baseline", hold.shape, groups,
                         hold.crossNodeLeaf) != NDBT_OK) {
    ctx->stopTest();
    return NDBT_FAILED;
  }
  for (Uint32 iter = 0; iter < CTE_NF_ITERATIONS; iter++) {
    CteNfHoldArgs args = {ctx, &restarter, ndb, &hold, iter};
    CteQueryUtil::Options opt;
    opt.shape = hold.shape;
    opt.crossNodeLeaf = hold.crossNodeLeaf;
    opt.beforeExecute = cteNfHoldBeforeExecute;
    opt.arg = &args;
    if (hold.chooseTc != nullptr) {
      const int tc = hold.chooseTc(ndb, restarter);
      opt.tcNodeId = tc > 0 ? (Uint32)tc : 0;
    }
    CteQueryUtil::Result res;
    g_err << "=== " << hold.name << " iteration " << iter << " ===" << endl;
    /* Blocks in execute() / nextResult() until the node failure lets
     * DBTC fail the query; the killer step provides the failure. */
    const int rc = CteQueryUtil::runQuery(ndb, opt, res);
    if (rc == -2) {
      g_err << "Query build/hook failed at " << res.failedAt << endl;
      ctx->stopTest();
      return NDBT_FAILED;
    }
    if (ctx->getProperty("CteNfSkip", (Uint32)0) == iter + 1) {
      g_err << "[SKIPPED] " << hold.name
            << ": no victim on this topology (see above)" << endl;
      ctx->stopTest();
      return NDBT_OK;
    }
    if (ctx->getProperty("CteNfHeld", (Uint32)0) != iter + 1 ||
        ctx->getProperty("CteNfKillIssued", (Uint32)0) != iter + 1) {
      g_err << "The query returned before the confirmed hold and kill, after "
            << res.queryMillis << " ms (rc=" << rc
            << ", ndbError=" << res.ndbError << ", rows=" << res.rows
            << "): either error insert " << hold.insert
            << " did not hold, or the query failed on its own" << endl;
      ctx->stopTest();
      return NDBT_FAILED;
    }
    /* NF-11's sweep sends SETUP_NOT_RECEIVED (1274) to live requesters.
     * It may reach DBTC before the node-failure error. Only NF-11 opts
     * into this outcome; its killer still requires JOIN_AGG_PARK_SWEPT
     * before publishing CteNfRestarted and allowing this step to pass.
     * Every accepted error is temporary: RonSQL retries only those. */
    const bool expectedError =
        (cteNfNodeFailureError(res.ndbError, hold.killTarget) ||
         (allowParkSweepError && res.ndbError == 1274)) &&
        res.ndbErrorStatus == NdbError::TemporaryError;
    if (rc != -1 || !expectedError) {
      g_err << "Expected a temporary node-failure error"
            << (allowParkSweepError ? " or park-sweep error 1274" : "")
            << " after the peer failure "
            << "(rc=" << rc << ", ndbError=" << res.ndbError
            << ", rows=" << res.rows << ")" << endl;
      ctx->stopTest();
      return NDBT_FAILED;
    }
    g_err << "Query failed as required after the peer failure: error "
          << res.ndbError << " at " << res.failedAt << " after "
          << res.queryMillis << " ms" << endl;
    ctx->setProperty("CteNfQueryDone", iter + 1);
    ctx->getPropertyWait("CteNfRestarted", iter + 1);
    if (ctx->isTestStopped()) return NDBT_FAILED;
  }
  /* I5 */
  if (runCteNfCheckQuery(ndb, "Post-recovery", hold.shape, groups,
                         hold.crossNodeLeaf) != NDBT_OK) {
    ctx->stopTest();
    return NDBT_FAILED;
  }
  ctx->stopTest();
  return NDBT_OK;
}

static int runCteNfHoldKiller(NDBT_Context *ctx, NDBT_Step *step,
                              const CteNfHoldCase &hold) {
  NdbRestarter restarter;
  if (restarter.getNumDbNodes() < 2) return NDBT_OK;
  for (Uint32 iter = 0; iter < CTE_NF_ITERATIONS; iter++) {
    /* Install before waiting: stopTest can wake the wait after arming. */
    CteNfSurvivingInsertGuard insertGuard = {
        ctx, &restarter, &hold, iter + 1, false, 0};
    CteNfEventListener events;
    if (!events.open(restarter)) {
      g_err << "Failed to subscribe to hold events" << endl;
      ctx->stopTest();
      return NDBT_FAILED;
    }
    ctx->setProperty("CteNfListening", iter + 1);
    ctx->getPropertyWait("CteNfArmed", iter + 1);
    if (ctx->isTestStopped()) return NDBT_OK;
    if (ctx->getProperty("CteNfSkip", (Uint32)0) == iter + 1) {
      /* The query step reports the skip and ends the case. */
      return NDBT_OK;
    }
    int armed = (int)ctx->getProperty("CteNfVictim", (Uint32)0);
    int victim = armed;
    const bool everyPeer = cteNfArmsEveryPeer(hold);
    const Uint32 tcNodeId = ctx->getProperty("CteNfTc", (Uint32)0);
    /* Match the complete marker, including node and iteration; a
     * requester-naming marker is matched up to the requester field. */
    BaseString expected, line;
    /* PK-8 (5150) and PK-8b (5161) name the held replay they observe. */
    const bool matchParkedReplay = hold.insert == 5150 || hold.insert == 5161;
    Uint32 replayInstance = 0, replayPark = RNIL, replayCoordinator = 0;
    if (matchParkedReplay) {
      expected.assfmt("[%s node=%u iteration=%u instance=", hold.eventTag,
                      (Uint32)armed, iter + 1);
    } else if (hold.eventNamesRequester) {
      expected.assfmt("[%s node=%u iteration=%u requester=", hold.eventTag,
                      (Uint32)armed, iter + 1);
    } else {
      expected.assfmt("[%s node=%u iteration=%u]", hold.eventTag,
                      (Uint32)armed, iter + 1);
    }
    /* A coordinator kill must leave the observed requester alive.
     * In NF-9 the coordinator may be the first redistribution sender;
     * ignore its event and keep waiting within the same deadline. */
    BaseString ignored;
    const bool skipCoordinator =
        hold.eventNamesRequester && hold.killTarget != CTE_NF_KILL_ARMED &&
        !hold.allowCoordinatorRequester;
    if (skipCoordinator) {
      ignored.assfmt("%s%u]", expected.c_str(), tcNodeId);
    }
    bool held;
    if (everyPeer) {
      held = cteNfWaitHeldByPeer(ctx, events, hold, iter + 1, tcNodeId,
                                 skipCoordinator, &armed, &line);
      if (held) {
        /* The holding node plays the armed node's part from here on. */
        victim = armed;
        expected.assfmt("[%s node=%u iteration=%u requester=", hold.eventTag,
                        (Uint32)armed, iter + 1);
      }
    } else {
      held = events.waitFor(ctx, expected.c_str(), 30000, &line,
                            skipCoordinator ? ignored.c_str() : nullptr);
    }
    if (!held || ctx->isTestStopped()) {
      if (everyPeer) {
        g_err << "No " << hold.eventTag << " event from a node other than "
              << "the coordinator " << tcNodeId << " for iteration " << iter
              << endl;
      } else {
        g_err << "No " << hold.eventTag << " event from node " << armed
              << " for iteration " << iter << endl;
      }
      ctx->stopTest();
      return NDBT_FAILED;
    }
    if (matchParkedReplay) {
      const char *marker = strstr(line.c_str(), expected.c_str());
      /* A held NULL_ROW names its coordinator. A held SCAN_FRAGREQ (5161)
       * does not carry it and reports 0; its rejection marker names it. */
      const Uint32 expectedCoordinator =
          hold.insert == 5150 ? ctx->getProperty("CteNfTc", (Uint32)0) : 0;
      if (marker == nullptr ||
          sscanf(marker + strlen(expected.c_str()),
                 "%u park=%u coordinator=%u]", &replayInstance,
                 &replayPark, &replayCoordinator) != 3 ||
          replayInstance == 0 || replayPark == RNIL ||
          replayCoordinator != expectedCoordinator) {
        g_err << "Invalid parked replay marker: " << line.c_str() << endl;
        ctx->stopTest();
        return NDBT_FAILED;
      }
    }
    Uint32 requester = 0;
    if (hold.eventNamesRequester) {
      const char *marker = strstr(line.c_str(), expected.c_str());
      if (marker == nullptr ||
          sscanf(marker + strlen(expected.c_str()), "%u]", &requester) != 1 ||
          requester == 0 || requester == (Uint32)armed) {
        g_err << "Invalid " << hold.eventTag << " marker: " << line.c_str()
              << endl;
        ctx->stopTest();
        return NDBT_FAILED;
      }
      g_err << "Node " << armed << " reported requester " << requester
            << endl;
    }
    if (hold.killTarget == CTE_NF_KILL_EVENT_REQUESTER) {
      require(hold.eventNamesRequester);
      victim = (int)requester;
    } else if (hold.killTarget == CTE_NF_KILL_COORDINATOR) {
      const int tc = (int)ctx->getProperty("CteNfTc", (Uint32)0);
      if (tc == 0 || tc == armed ||
          (requester != 0 && (Uint32)tc == requester &&
           !hold.allowCoordinatorRequester)) {
        g_err << "Coordinator " << tc << " is not distinct from the armed "
              << "node " << armed << " and the requester " << requester
              << endl;
        ctx->stopTest();
        return NDBT_FAILED;
      }
      victim = tc;
    }
    ctx->setProperty("CteNfHeld", iter + 1);
    ctx->setProperty("CteNfKillIssued", iter + 1);
    g_err << "Killing peer node " << victim << " on " << hold.eventTag
          << endl;
    insertGuard.killed = victim;
    if (restarter.restartOneDbNode(victim, /* initial */ false,
                                   /* nostart */ true,
                                   /* abort */ true) != 0) {
      g_err << "restartOneDbNode(" << victim << ") failed" << endl;
      ctx->stopTest();
      return NDBT_FAILED;
    }
    /* Only the reporting node's hold is part of the case. Release what
     * the other armed peers hold, so that the failure is handled as with
     * a single armed node. */
    if (everyPeer &&
        !cteNfClearArmedPeers(restarter, tcNodeId, victim, armed)) {
      ctx->stopTest();
      return NDBT_FAILED;
    }
    if (hold.postKillTag != nullptr) {
      /* The armed node must see the failure and say so. */
      BaseString needle;
      if (matchParkedReplay) {
        // Match the exact NULL_ROW or SCAN_FRAGREQ selected before
        // killing its coordinator.
        needle.assfmt("[%s node=%u failed=%u iteration=%u instance=%u "
                      "park=%u]", hold.postKillTag, (Uint32)armed,
                      (Uint32)victim, iter + 1, replayInstance, replayPark);
      } else {
        needle.assfmt("[%s node=%u failed=%u", hold.postKillTag, (Uint32)armed,
                      (Uint32)victim);
      }
      if (!events.waitFor(ctx, needle.c_str(), 30000)) {
        g_err << "Node " << armed << " did not report " << hold.postKillTag
              << " for failed node " << victim << " within 30 s" << endl;
        ctx->stopTest();
        return NDBT_FAILED;
      }
      g_err << "Node " << armed << " reported " << hold.postKillTag
            << " for node " << victim << endl;
    }
    if (restarter.waitNodesNoStart(&victim, 1) != 0) {
      g_err << "waitNodesNoStart(" << victim << ") failed" << endl;
      ctx->stopTest();
      return NDBT_FAILED;
    }
    /* A requester kill leaves the coordinator alive: the API's close
     * then waits for DBTC's close confirmation, and DBTC defers a
     * JoinAgg close until every SETUP / feed reply is in, including
     * those the armed node still holds (5145's SETUP, 5144's feeds of
     * the live requesters).  The hold has served its purpose once the
     * post-kill marker was seen, so release it before waiting for the
     * query, or the query cannot complete (F-9).  A coordinator kill
     * fails the API directly; the insert stays armed through the query
     * check there. */
    if (hold.killTarget == CTE_NF_KILL_EVENT_REQUESTER &&
        !insertGuard.clear()) {
      ctx->stopTest();
      return NDBT_FAILED;
    }
    /* I1: the query must complete once the node failure is handled. */
    if (!cteNfWaitProperty(ctx, "CteNfQueryDone", iter + 1, 120)) {
      g_err << "The query did not complete within 120 s of the node "
            << "failure: " << hold.hangHint << endl;
      ctx->stopTest();
      return NDBT_FAILED;
    }
    /* Already cleared for requester kills; clear now for the others. */
    if (!insertGuard.clear()) {
      ctx->stopTest();
      return NDBT_FAILED;
    }
    if (restarter.startNodes(&victim, 1) != 0 ||
        restarter.waitClusterStarted(180) != 0) {
      g_err << "Victim " << victim << " did not rejoin" << endl;
      ctx->stopTest();
      return NDBT_FAILED;
    }
    /* I4 */
    if (runCteNfLeakDumps(restarter) != NDBT_OK) {
      ctx->stopTest();
      return NDBT_FAILED;
    }
    ctx->setProperty("CteNfRestarted", iter + 1);
  }
  return NDBT_OK;
}

/*
 * NF-2 CtePeerDiesDuringRedistribute (commit 55e99285ebb).
 *
 * Error insert 5140 on the victim holds inbound
 * JOIN_AGG_REDISTRIBUTE_REQ with RI_NEED_CONF. Each held request leaves
 * its sender in CTE_REDISTRIBUTING waiting for the victim's flow-control
 * CONF, so the query cannot reach CTE_READY. Other rows proceed normally
 * without consuming timer entries.
 * Killing the victim there must fail the survivors' states through the
 * identity-table sweep (ERROR / NODE_FAIL_ABORT), answer DBTC's
 * COMPLETE_REQ exactly once with a REF, and so fail the query with an
 * error at the API. Before the fix DBTC never got its COMPLETE reply
 * and the query hung; a duplicate REF was the other defect.
 *
 * The fixture is loaded with distinct groups so the redistribution
 * crosses the flow-control threshold and needs a CONF; the hook
 * emits CTE_NF2_CONF_HELD only for a held remote RI_NEED_CONF request,
 * so at least one surviving owner is paused on the victim's CONF.
 * Which node a sender asks for the CONF depends on the group that
 * crosses the threshold, so 5140 is armed on every node but the
 * coordinator and the victim is the node that reports a hold first
 * (cteNfArmsEveryPeer).
 */
static const CteNfHoldCase CTE_NF2_HOLD = {
    "CtePeerDiesDuringRedistribute", 5140, "CTE_NF2_CONF_HELD",
    "the survivors' CTE states never answered COMPLETE (regression of "
    "55e99285ebb)",
    CteQueryUtil::LookupMain, cteNfPickPeer, CTE_NF_KILL_ARMED, nullptr,
    nullptr, true, false, false};

static int runCtePeerRedistQuery(NDBT_Context *ctx, NDBT_Step *step) {
  return runCteNfHoldQuery(ctx, step, CTE_NF2_HOLD);
}

static int runCtePeerRedistKiller(NDBT_Context *ctx, NDBT_Step *step) {
  return runCteNfHoldKiller(ctx, step, CTE_NF2_HOLD);
}

/*
 * NF-3 CteLookupTargetDies (commit 6c7fa88dcaa).
 *
 * Error insert 5141 on the victim holds every inbound CTE_LOOKUP_REQ, so
 * the hold event confirms that at least one DBSPJ worker on another
 * node has a probe charged to the victim in
 * m_nodeOutstanding[victim] and cannot complete its batch. Killing the
 * victim there must make cte_lookup_execNODE_FAILREP drain those counts
 * so the request completes with a node-failure error instead of waiting
 * for replies that never come. Before the fix the request's outstanding
 * count never reached zero and the batch hung. The hook emits
 * CTE_NF3_LOOKUP_HELD once per DBLQH instance, for the first remote
 * probe it holds.
 */
static const CteNfHoldCase CTE_NF3_HOLD = {
    "CteLookupTargetDies", 5141, "CTE_NF3_LOOKUP_HELD",
    "DBSPJ never drained the probes outstanding to the failed node "
    "(regression of 6c7fa88dcaa)",
    CteQueryUtil::LookupMain, cteNfPickPeer, CTE_NF_KILL_ARMED, nullptr,
    nullptr, false, false, false};

static int runCteLookupTargetQuery(NDBT_Context *ctx, NDBT_Step *step) {
  return runCteNfHoldQuery(ctx, step, CTE_NF3_HOLD);
}

static int runCteLookupTargetKiller(NDBT_Context *ctx, NDBT_Step *step) {
  return runCteNfHoldKiller(ctx, step, CTE_NF3_HOLD);
}

/*
 * NF-4 CteScanSourceDiesMidBatch (commit f718b5be5d6).
 *
 * With a scanCte main query (ScanRoot), the DBSPJ worker for root
 * fragment K of the registered cte_nf_virtual table scans the CTE
 * partition of the K-th owner (the data nodes in ascending id order)
 * with CTE_SCAN_REQ. The worker runs on a replica of that fragment.
 * Error insert 5142 on the
 * victim lets each batch's rows go out but swallows the CTE_SCAN_CONF
 * of every remote requester, so a worker on another node holds the
 * rows of a source it will never hear from again. Killing the victim
 * there must make cte_scan_execNODE_FAILREP retire that source's slot
 * and let the request complete with a node-failure error; the iterator
 * records the survivors held for the victim's own scans are returned
 * by handleCteScanNodeFailure (2362 clean). Before the fix the slot's
 * obligation was never dropped and the batch hung.
 *
 * Choose an owner outside the routing fragment's entire replica set,
 * excluding the coordinator. Its requester then survives regardless of
 * dynamic primary selection or read-backup routing. The 2-node suite
 * has no such owner; use ndb_cte_ng2r2 and skip if its placement offers
 * no qualifying owner either.
 */
/* Owners: the data nodes in ascending id order (DBTC's SETUP set). */
static Uint32 cteNfOwnerList(NdbRestarter &restarter, Uint32 *owners) {
  Uint32 numOwners = 0;
  for (int i = 0; i < restarter.getNumDbNodes(); i++) {
    const Uint32 n = (Uint32)restarter.getDbNodeId(i);
    Uint32 pos = numOwners;
    while (pos > 0 && owners[pos - 1] > n) {
      owners[pos] = owners[pos - 1];
      pos--;
    }
    owners[pos] = n;
    numOwners++;
  }
  return numOwners;
}

static int cteNfPickRemoteScanSource(Ndb *ndb, NdbRestarter &restarter,
                                     Uint32 tcNodeId) {
  /* ScanRoot uses this registered table for fragment routing; the
   * source-table fallback applies only to synthetic virtual tables. */
  const NdbDictionary::Table *tab =
      ndb->getDictionary()->getTable(CteQueryUtil::VIRT_TABLE);
  if (tab == nullptr) {
    g_err << "getTable(" << CteQueryUtil::VIRT_TABLE << ") failed" << endl;
    return -1;
  }
  Uint32 owners[ABS_MAX_NDB_NODES];
  const Uint32 numOwners = cteNfOwnerList(restarter, owners);
  const Uint32 frags = tab->getFragmentCount();
  for (Uint32 k = 0; k < numOwners && k < frags; k++) {
    if (owners[k] == tcNodeId) continue;
    Uint32 replicas[4];
    const Uint32 numReplicas =
        tab->getFragmentNodes(k, replicas, NDB_ARRAY_SIZE(replicas));
    if (numReplicas == 0 || numReplicas > NDB_ARRAY_SIZE(replicas)) continue;
    bool ownerIsReplica = false;
    for (Uint32 r = 0; r < numReplicas; r++) {
      if (replicas[r] == owners[k]) ownerIsReplica = true;
    }
    if (ownerIsReplica) continue;
    g_err << "Remote CTE scan: owner node " << owners[k]
          << " is outside the replica set of root fragment " << k
          << " of " << CteQueryUtil::VIRT_TABLE << endl;
    return (int)owners[k];
  }
  g_err << "No CTE owner outside its routing fragment's replica set "
        << "and distinct from the coordinator on this topology" << endl;
  return -1;
}

static const CteNfHoldCase CTE_NF4_HOLD = {
    "CteScanSourceDiesMidBatch", 5142, "CTE_NF4_CONF_HELD",
    "DBSPJ never retired the CTE scan slot of the failed source "
    "(regression of f718b5be5d6)",
    CteQueryUtil::ScanRoot, cteNfPickRemoteScanSource, CTE_NF_KILL_ARMED,
    nullptr, nullptr, false, false, false};

static int runCteScanSourceQuery(NDBT_Context *ctx, NDBT_Step *step) {
  return runCteNfHoldQuery(ctx, step, CTE_NF4_HOLD);
}

static int runCteScanSourceKiller(NDBT_Context *ctx, NDBT_Step *step) {
  return runCteNfHoldKiller(ctx, step, CTE_NF4_HOLD);
}

/*
 * NF-5 CteRequesterDiesPausedScan (commit c3ce0732890).
 *
 * Load one group per row so remote scans need multiple batches. Keep
 * the ScanRoot query open after its first row. Error insert 5143 on a
 * source reports the actual requester when it saves a scan iterator;
 * rows and CONF are delivered normally. Wait for this marker before
 * killing the requester, then require handleCteScanNodeFailure to report
 * reclaiming its paused iterators. Before the fix these records, which
 * have no TcConnectionrec, survived the node failure.
 *
 * Choose a source outside its routing fragment's replica set, with the
 * coordinator also outside that set. Every possible requester is then
 * remote and safe to kill. The marker identifies which replica actually
 * runs the scan, independently of dynamic primary or read-backup routing.
 * Skip when placement offers no qualifying fragment.
 */
static int cteNfPickIsolatedSource(Ndb *ndb, NdbRestarter &restarter,
                                   Uint32 tcNodeId,
                                   const char *routingTable,
                                   bool sourceMayBeTc) {
  const NdbDictionary::Table *tab =
      ndb->getDictionary()->getTable(routingTable);
  if (tab == nullptr) {
    g_err << "getTable(" << routingTable << ") failed" << endl;
    return -1;
  }
  Uint32 owners[ABS_MAX_NDB_NODES];
  const Uint32 numOwners = cteNfOwnerList(restarter, owners);
  const Uint32 frags = tab->getFragmentCount();
  for (Uint32 k = 0; k < numOwners && k < frags; k++) {
    Uint32 replicas[4];
    const Uint32 numReplicas =
        tab->getFragmentNodes(k, replicas, NDB_ARRAY_SIZE(replicas));
    if (numReplicas == 0 || numReplicas > NDB_ARRAY_SIZE(replicas)) continue;
    bool ownerOrTcIsReplica = false;
    for (Uint32 r = 0; r < numReplicas; r++) {
      if (replicas[r] == owners[k] || replicas[r] == tcNodeId)
        ownerOrTcIsReplica = true;
    }
    if (ownerOrTcIsReplica) continue;
    if (!sourceMayBeTc && owners[k] == tcNodeId) continue;
    g_err << "Remote CTE scan source " << owners[k]
          << " for root fragment " << k << " of "
          << routingTable << endl;
    return (int)owners[k];
  }
  g_err << "No root fragment of " << routingTable
        << " has both its owner and the coordinator outside its replica "
        << "set on this topology" << endl;
  return -1;
}

static int cteNfPickPausedScanSource(Ndb *ndb, NdbRestarter &restarter,
                                     Uint32 tcNodeId) {
  return cteNfPickIsolatedSource(ndb, restarter, tcNodeId,
                                 CteQueryUtil::VIRT_TABLE, true);
}

struct CteNf5Args {
  NDBT_Context *ctx;
  NdbRestarter *restarter;
  Ndb *ndb;
  Uint32 iter;
  CteNfEventListener *events;
  int source;
  int victim;
};

static bool cteNf5BeforeExecute(void *arg, Uint32 tcNodeId) {
  CteNf5Args *a = (CteNf5Args *)arg;
  a->source = cteNfPickPausedScanSource(a->ndb, *a->restarter, tcNodeId);
  if (a->source < 0) {
    a->ctx->setProperty("CteNfSkip", a->iter + 1);
    return true;
  }
  if (!a->events->open(*a->restarter)) {
    g_err << "Failed to subscribe to management events" << endl;
    return false;
  }
  if (a->restarter->insertError2InNode(a->source, 5143, a->iter + 1) != 0) {
    g_err << "Failed to arm paused-scan marker on " << a->source << endl;
    return false;
  }
  return true;
}

static bool cteNf5BeforeClose(void *arg, Uint32 tcNodeId) {
  CteNf5Args *a = (CteNf5Args *)arg;
  if (a->source < 0) return true;  // skipping: close the unharmed query
  BaseString expected, line;
  expected.assfmt("[CTE_NF5_SCAN_PAUSED node=%u iteration=%u requester=",
                  (Uint32)a->source, a->iter + 1);
  if (!a->events->waitFor(a->ctx, expected.c_str(), 30000, &line)) {
    g_err << "No paused-scan marker from source " << a->source << endl;
    return false;
  }
  Uint32 source = 0, iteration = 0, requester = 0;
  const char *marker = strstr(line.c_str(), expected.c_str());
  if (marker == nullptr ||
      sscanf(marker,
             "[CTE_NF5_SCAN_PAUSED node=%u iteration=%u requester=%u]",
             &source, &iteration, &requester) != 3 ||
      source != (Uint32)a->source || iteration != a->iter + 1 ||
      requester == 0 || requester == source || requester == tcNodeId) {
    g_err << "Invalid paused-scan marker: " << line.c_str() << endl;
    return false;
  }
  a->victim = (int)requester;
  g_err << "Killing requester node " << a->victim
        << " with its CTE scans paused between batches" << endl;
  if (a->restarter->restartOneDbNode(a->victim, /* initial */ false,
                                     /* nostart */ true,
                                     /* abort */ true) != 0) {
    g_err << "restartOneDbNode(" << a->victim << ") failed" << endl;
    return false;
  }
  a->ctx->setProperty("CteNfKilled", a->iter + 1);
  /* Require cleanup on the source that reported the paused scan. */
  BaseString needle;
  needle.assfmt("[CTE_SCAN_ITER_RELEASED node=%u failed=%u count=",
                (Uint32)a->source, (Uint32)a->victim);
  if (a->events->waitFor(a->ctx, needle.c_str(), 30000)) {
    a->ctx->setProperty("CteNfReleased", a->iter + 1);
  }
  if (a->restarter->waitNodesNoStart(&a->victim, 1) != 0) {
    g_err << "waitNodesNoStart(" << a->victim << ") failed" << endl;
    return false;
  }
  return true;
}

static int runCteRequesterPausedScan(NDBT_Context *ctx, NDBT_Step *step) {
  Ndb *ndb = GETNDB(step);
  NdbRestarter restarter;
  if (restarter.getNumDbNodes() < 2) {
    g_err << "[SKIPPED] CteRequesterDiesPausedScan needs >= 2 data nodes"
          << endl;
    return NDBT_OK;
  }
  /* ScanRoot returns one row per populated group. */
  const Uint32 groups = ctx->getProperty("CteNfGroups", CTE_NF_GROUPS);
  if (runCteNfCheckQuery(ndb, "Baseline", CteQueryUtil::ScanRoot,
                         groups) != NDBT_OK)
    return NDBT_FAILED;
  for (Uint32 iter = 0; iter < CTE_NF_ITERATIONS; iter++) {
    CteNfEventListener events;
    CteNf5Args args = {ctx, &restarter, ndb, iter, &events, -1, -1};
    CteQueryUtil::Options opt;
    opt.shape = CteQueryUtil::ScanRoot;
    opt.closeAfterFirstBatch = true;
    opt.beforeExecute = cteNf5BeforeExecute;
    opt.beforeClose = cteNf5BeforeClose;
    opt.arg = &args;
    CteQueryUtil::Result res;
    g_err << "=== CteRequesterDiesPausedScan iteration " << iter << " ==="
          << endl;
    const int rc = CteQueryUtil::runQuery(ndb, opt, res);
    /* The source survives; clear its hook on success and failure paths. */
    if (args.source >= 0 &&
        restarter.insertErrorInNode(args.source, 0) != 0) {
      g_err << "Failed to clear paused-scan marker on " << args.source << endl;
      return NDBT_FAILED;
    }
    if (ctx->getProperty("CteNfSkip", (Uint32)0) == iter + 1) {
      g_err << "[SKIPPED] CteRequesterDiesPausedScan: no victim on this "
            << "topology (see above)" << endl;
      return NDBT_OK;
    }
    if (rc == -2) {
      g_err << "Query build/hook failed at " << res.failedAt << endl;
      return NDBT_FAILED;
    }
    if (ctx->getProperty("CteNfKilled", (Uint32)0) != iter + 1) {
      g_err << "The query ended before its first row was held (rc=" << rc
            << ", ndbError=" << res.ndbError << ", rows=" << res.rows
            << "): no paused scan to kill into" << endl;
      return NDBT_FAILED;
    }
    g_err << "Query closed after the requester failure in "
          << res.closeMillis << " ms (rc=" << rc
          << ", ndbError=" << res.ndbError
          << ", closeError=" << res.closeError << ")" << endl;
    /* I2, I3 */
    if (restarter.startNodes(&args.victim, 1) != 0 ||
        restarter.waitClusterStarted(180) != 0) {
      g_err << "Victim " << args.victim << " did not rejoin" << endl;
      return NDBT_FAILED;
    }
    /* I1: reject timeout-driven completion, including a timeout while
     * draining the current batch that closeTcCursor subsequently clears.
     * Check after restoring the victim so failure leaves it running.
     * The normal API close wait is at least 360 s; the reduced protocol
     * timeout debug flag lowers it to 6 s. Stay below either wait. */
    Uint32 closeLimitMillis = 30000;
    DBUG_EXECUTE_IF("ndb_reduced_api_protocol_timeout",
                   { closeLimitMillis = 5000; });
    const bool expectedCloseError =
        res.closeError == 0 || res.closeError == 286 ||
        res.closeError == DbspjErr::NodeFailure ||
        res.closeError == 4028;  // NDB API: node failure caused abort
    if (rc != 0 || !expectedCloseError ||
        res.closeMillis >= closeLimitMillis) {
      g_err << "Close did not complete cleanly within " << closeLimitMillis
            << " ms (rc=" << rc << ", closeError=" << res.closeError
            << ", closeMillis=" << res.closeMillis << ")" << endl;
      return NDBT_FAILED;
    }
    /* The source that reported the paused scan must reclaim records
     * for the failed requester through node-failure cleanup. */
    if (ctx->getProperty("CteNfReleased", (Uint32)0) != iter + 1) {
      g_err << "No source reported CTE_SCAN_ITER_RELEASED for node "
            << args.victim << " on source " << args.source << endl;
      return NDBT_FAILED;
    }
    /* I4: 2362 on the sources - the iterator records held for the dead
     * requester's paused continuations must be gone. */
    if (runCteNfLeakDumps(restarter) != NDBT_OK) return NDBT_FAILED;
  }
  /* I5 */
  if (runCteNfCheckQuery(ndb, "Post-recovery", CteQueryUtil::ScanRoot,
                         groups) != NDBT_OK)
    return NDBT_FAILED;
  return NDBT_OK;
}

/*
 * NF-6 CteRequesterDiesAggFeed (commit c3ce0732890).
 *
 * FeedChain: CTE 1 is an aggregation over a CTE scan of CTE 0, so each
 * source node walks its CTE 0 partition and feeds it into its own CTE 1
 * state with the aggregation feed continuation (cteScanAggFeed), on
 * behalf of the DBSPJ worker that issued the CTE_SCAN_REQ. Error insert
 * 5144 on the source holds that continuation between rounds and reports
 * the actual requester the first time it holds a remote one. Killing the
 * requester there must make the continuation, once it runs again, stop
 * on the requester's ZNODE_DOWN without sending a REF (the source logs
 * CTE_AGG_FEED_ABANDONED), release its iterator record and thereby let
 * node-failure completion proceed; the query fails at DBTC with a
 * node-failure error, the requester rejoins and the pools are clean.
 * Before the fix the continuation kept feeding and replied to a dead
 * node, and node-failure completion waited on it.
 *
 * The armed source is a cte_nf_src owner whose root fragment has both
 * the owner and the coordinator outside its replica set, so whichever
 * replica runs the worker, the requester is remote and not the
 * coordinator. The 2-node suite has no such source; the wrapper lives in
 * ndb_cte_ng2r2 and the case skips if placement offers none.
 */
static int cteNfPickFeedSource(Ndb *ndb, NdbRestarter &restarter,
                               Uint32 tcNodeId) {
  return cteNfPickIsolatedSource(ndb, restarter, tcNodeId,
                                 CteQueryUtil::SRC_TABLE, true);
}

static const CteNfHoldCase CTE_NF6_HOLD = {
    "CteRequesterDiesAggFeed", 5144, "CTE_AGG_FEED_HELD",
    "DBTC never failed the query after its requester node died",
    CteQueryUtil::FeedChain, cteNfPickFeedSource,
    CTE_NF_KILL_EVENT_REQUESTER, "CTE_AGG_FEED_ABANDONED", nullptr, true,
    false, false};

static int runCteRequesterFeedQuery(NDBT_Context *ctx, NDBT_Step *step) {
  return runCteNfHoldQuery(ctx, step, CTE_NF6_HOLD);
}

static int runCteRequesterFeedKiller(NDBT_Context *ctx, NDBT_Step *step) {
  return runCteNfHoldKiller(ctx, step, CTE_NF6_HOLD);
}

/*
 * NF-7 CteCoordinatorDiesAggFeed (commit c13a662bc93).
 *
 * The same held feed as NF-6, but the transaction coordinator dies while
 * the requester stays alive. When the continuation runs again it must
 * see the coordinator's ZNODE_DOWN, release its record and answer the
 * live requester with CTE_SCAN_REF (the source logs
 * CTE_AGG_FEED_REFUSED) so DBSPJ can finish; the coordinator's failure
 * handling must reclaim every state of the query (2361 clean after the
 * restart), the API sees its coordinator's failure, and the coordinator
 * rejoins. Before the fix the requester waited for a reply that the
 * continuation never sent.
 *
 * Three distinct roles are needed, source, requester and coordinator:
 * the source is an isolated cte_nf_src owner that is not the
 * coordinator, and the coordinator is chosen up front (startTransaction
 * hint) as a node for which such a source exists. Skips when none does.
 */
static int cteNfPickFeedSourceNotTc(Ndb *ndb, NdbRestarter &restarter,
                                    Uint32 tcNodeId) {
  return cteNfPickIsolatedSource(ndb, restarter, tcNodeId,
                                 CteQueryUtil::SRC_TABLE, false);
}

static int cteNfChooseTcForFeedCoordinator(Ndb *ndb,
                                           NdbRestarter &restarter) {
  for (int i = 0; i < restarter.getNumDbNodes(); i++) {
    const int tc = restarter.getDbNodeId(i);
    if (cteNfPickFeedSourceNotTc(ndb, restarter, (Uint32)tc) >= 0) {
      g_err << "Coordinator " << tc << " leaves an isolated source" << endl;
      return tc;
    }
  }
  return 0;
}

static const CteNfHoldCase CTE_NF7_HOLD = {
    "CteCoordinatorDiesAggFeed", 5144, "CTE_AGG_FEED_HELD",
    "the API never learned that its coordinator died",
    CteQueryUtil::FeedChain, cteNfPickFeedSourceNotTc,
    CTE_NF_KILL_COORDINATOR, "CTE_AGG_FEED_REFUSED",
    cteNfChooseTcForFeedCoordinator, true, false, false};

static int runCteCoordinatorFeedQuery(NDBT_Context *ctx, NDBT_Step *step) {
  return runCteNfHoldQuery(ctx, step, CTE_NF7_HOLD);
}

static int runCteCoordinatorFeedKiller(NDBT_Context *ctx, NDBT_Step *step) {
  return runCteNfHoldKiller(ctx, step, CTE_NF7_HOLD);
}

/*
 * NF-8 CteCoordinatorDiesReady (commit ae810a9dc73).
 *
 * The coordinator dies while the query holds CTE_READY states and is
 * probing them. Error insert 5141 on a peer holds every inbound probe,
 * so the query sits in its lookup phase with READY states on every node
 * until the kill. Killing the coordinator there must make every node's
 * proxy queue releases once local failure handling is done (the armed
 * peer logs JOIN_AGG_RELEASES_QUEUED for the coordinator). The API must
 * see its coordinator's failure; leak checks after the restart verify
 * that reclamation completed. Before the fix READY states of a dead
 * coordinator were skipped by the reclaim. Any peer other than the
 * coordinator qualifies, so the case runs on 2 nodes.
 */
static const CteNfHoldCase CTE_NF8_HOLD = {
    "CteCoordinatorDiesReady", 5141, "CTE_NF3_LOOKUP_HELD",
    "the API never learned that its coordinator died",
    CteQueryUtil::LookupMain, cteNfPickPeer, CTE_NF_KILL_COORDINATOR,
    "JOIN_AGG_RELEASES_QUEUED", nullptr, false, false, false};

static int runCteCoordinatorReadyQuery(NDBT_Context *ctx, NDBT_Step *step) {
  return runCteNfHoldQuery(ctx, step, CTE_NF8_HOLD);
}

static int runCteCoordinatorReadyKiller(NDBT_Context *ctx, NDBT_Step *step) {
  return runCteNfHoldKiller(ctx, step, CTE_NF8_HOLD);
}

/*
 * NF-9 CteCoordinatorDiesPausedRedist (commit 0f983279eb6).
 *
 * The coordinator dies while the CTE redistribution is paused: error
 * insert 5140 on a peer holds inbound requests with RI_NEED_CONF, so
 * their senders sit in CTE_REDISTRIBUTING waiting for its CONF (one
 * group per row makes the redistribution need a CONF). Other rows
 * proceed normally without consuming timer entries.
 * 5140 is armed on every node but the coordinator (cteNfArmsEveryPeer).
 * Wait for a held request naming a sender other than the coordinator,
 * proving that a surviving owner is paused before issuing the kill.
 * Killing the coordinator there must make the owner sweep mark the
 * paused states NODE_FAIL_ABORT and the proxy queue releases (the
 * armed peer logs JOIN_AGG_RELEASES_QUEUED for the coordinator). The API
 * must see its coordinator's failure; leak checks after the restart
 * verify that reclamation completed. Before the fix a paused
 * redistribution was never marked and its state leaked. On 4 nodes the
 * paused states live on surviving peers as well as on the coordinator,
 * which is why the wrapper runs there.
 */
static int cteNfPickRedistPeerForCoordinator(Ndb *ndb,
                                             NdbRestarter &restarter,
                                             Uint32 tcNodeId) {
  if (restarter.getNumDbNodes() < 3) {
    g_err << "NF-9 needs a coordinator, a held receiver and a surviving "
          << "redistribution sender on distinct nodes" << endl;
    return -1;
  }
  return cteNfPickPeer(ndb, restarter, tcNodeId);
}

static const CteNfHoldCase CTE_NF9_HOLD = {
    "CteCoordinatorDiesPausedRedist", 5140, "CTE_NF2_CONF_HELD",
    "the API never learned that its coordinator died",
    CteQueryUtil::LookupMain, cteNfPickRedistPeerForCoordinator,
    CTE_NF_KILL_COORDINATOR, "JOIN_AGG_RELEASES_QUEUED", nullptr, true,
    false, false};

static int runCteCoordinatorRedistQuery(NDBT_Context *ctx, NDBT_Step *step) {
  return runCteNfHoldQuery(ctx, step, CTE_NF9_HOLD);
}

static int runCteCoordinatorRedistKiller(NDBT_Context *ctx,
                                         NDBT_Step *step) {
  return runCteNfHoldKiller(ctx, step, CTE_NF9_HOLD);
}

/*
 * NF-10 CoordinatorDiesReleaseInFlight (commit b30c78c0be0).
 *
 * Error insert 5146 on a peer holds teardown after RELEASE takes
 * ownership. Subscribe before arming and kill the coordinator only
 * after CTE_NF10_TEARDOWN_HELD identifies the held pool key. Require
 * CTE_NF10_RECLAIM_SKIPPED for that same peer, iteration, coordinator
 * and key before clearing the hold. This proves node-failure reclaim
 * encountered an unfinished teardown and skipped it (m_release_started).
 * The query may return every row before the kill because RELEASE_CONF
 * is sent before teardown. Otherwise it must report a node-failure
 * error after the confirmed hold and kill. Restart and leak checks
 * verify that the original teardown completed. Runs on 2 nodes.
 */
/* Check both management return values: insertError2InNode() can report
 * success even when the management request failed. Both NF-10 steps
 * establish their management connection before using this helper. */
static bool cteNf10InsertError(NdbRestarter &restarter, int node, int error,
                               int extra = 0) {
  ndb_mgm_reply reply = {};
  if (restarter.handle == nullptr ||
      ndb_mgm_insert_error2(restarter.handle, node, error, extra, &reply) == -1 ||
      reply.return_code != 0) {
    g_err << "Failed to set error insert " << error << " on peer "
          << node << endl;
    return false;
  }
  return true;
}

struct CteNf10InsertGuard {
  NDBT_Context *ctx;
  NdbRestarter *restarter;
  Uint32 iteration;
  int node;
  bool active;

  bool clear() {
    if (!active) return true;
    if (node == 0) {
      if (ctx->getProperty("CteNfArmed", (Uint32)0) != iteration)
        return true;
      node = (int)ctx->getProperty("CteNfPeer", (Uint32)0);
    }
    if (!cteNf10InsertError(*restarter, node, 0)) return false;
    active = false;
    return true;
  }

  ~CteNf10InsertGuard() {
    if (!clear()) ctx->stopTest();
  }
};

struct CteNf10Args {
  NDBT_Context *ctx;
  NdbRestarter *restarter;
  Uint32 iter;
};

static bool cteNf10BeforeExecute(void *arg, Uint32 tcNodeId) {
  CteNf10Args *a = (CteNf10Args *)arg;
  if (!cteNfWaitProperty(a->ctx, "CteNfListening", a->iter + 1, 30)) {
    g_err << "Teardown event listener was not ready within 30 s" << endl;
    return false;
  }
  const int peer = cteNfPickVictim(*a->restarter, tcNodeId);
  if (peer <= 0 || (Uint32)peer == tcNodeId) {
    g_err << "No peer distinct from coordinator " << tcNodeId << endl;
    return false;
  }
  if (a->ctx->isTestStopped()) return false;
  /* A failed management call may still have delivered the insert.
   * Transfer cleanup ownership only after publishing the armed peer. */
  CteNf10InsertGuard insertGuard = {
      a->ctx, a->restarter, a->iter + 1, peer, true};
  if (!cteNf10InsertError(*a->restarter, peer, 5146, a->iter + 1))
    return false;
  a->ctx->setProperty("CteNfPeer", (Uint32)peer);
  a->ctx->setProperty("CteNfVictim", tcNodeId);
  a->ctx->setProperty("CteNfArmed", a->iter + 1);
  /* The killer may have exited before seeing this iteration's insert.
   * In that case the local guard must still perform cleanup. */
  if (a->ctx->isTestStopped()) return false;
  insertGuard.active = false;  // the killer now owns cleanup
  return true;
}

static int runCteCoordinatorReleaseQuery(NDBT_Context *ctx,
                                         NDBT_Step *step) {
  Ndb *ndb = GETNDB(step);
  NdbRestarter restarter;
  if (restarter.getNumDbNodes() < 2) {
    g_err << "[SKIPPED] CoordinatorDiesReleaseInFlight needs >= 2 data nodes"
          << endl;
    ctx->stopTest();
    return NDBT_OK;
  }
  if (runCteNfCheckQuery(ndb, "Baseline") != NDBT_OK) {
    ctx->stopTest();
    return NDBT_FAILED;
  }
  for (Uint32 iter = 0; iter < CTE_NF_ITERATIONS; iter++) {
    CteNf10Args args = {ctx, &restarter, iter};
    CteQueryUtil::Options opt;
    opt.shape = CteQueryUtil::LookupMain;
    opt.beforeExecute = cteNf10BeforeExecute;
    opt.arg = &args;
    CteQueryUtil::Result res;
    g_err << "=== CoordinatorDiesReleaseInFlight iteration " << iter
          << " ===" << endl;
    const int rc = CteQueryUtil::runQuery(ndb, opt, res);
    if (rc == -2) {
      g_err << "Query build/hook failed at " << res.failedAt << endl;
      ctx->stopTest();
      return NDBT_FAILED;
    }
    /* I1: RELEASE_CONF precedes held teardown, so a full result may
     * arrive before the hold event or kill. An error is accepted only
     * after both; neither a receive timeout nor a close timeout passes.
     * The killer still requires the matching reclaim event before it
     * publishes CteNfRestarted and lets this step pass. */
    const bool killed =
        ctx->getProperty("CteNfHeld", (Uint32)0) == iter + 1 &&
        ctx->getProperty("CteNfKillIssued", (Uint32)0) == iter + 1;
    const bool complete = rc == 0 && res.rows == CTE_NF_ROWS;
    const bool nodeFailure =
        killed && rc == -1 &&
        cteNfNodeFailureError(res.ndbError, CTE_NF_KILL_COORDINATOR);
    const bool closeOk =
        res.closeError == 0 ||
        (killed &&
         cteNfNodeFailureError(res.closeError, CTE_NF_KILL_COORDINATOR));
    if ((!complete && !nodeFailure) || !closeOk) {
      g_err << "Unexpected query outcome during the teardown hold (rc="
            << rc << ", ndbError=" << res.ndbError << ", rows=" << res.rows
            << ", closeError=" << res.closeError << ")" << endl;
      ctx->stopTest();
      return NDBT_FAILED;
    }
    g_err << (complete ? "Query returned every row"
                       : "Query failed with a node-failure error")
          << " (rc=" << rc << ", ndbError=" << res.ndbError
          << ", rows=" << res.rows << ", " << res.queryMillis << " ms)"
          << endl;
    ctx->setProperty("CteNfQueryDone", iter + 1);
    ctx->getPropertyWait("CteNfRestarted", iter + 1);
    if (ctx->isTestStopped()) return NDBT_FAILED;
  }
  /* I5 */
  if (runCteNfCheckQuery(ndb, "Post-recovery") != NDBT_OK) {
    ctx->stopTest();
    return NDBT_FAILED;
  }
  ctx->stopTest();
  return NDBT_OK;
}

static int runCteCoordinatorReleaseKiller(NDBT_Context *ctx,
                                          NDBT_Step *step) {
  NdbRestarter restarter;
  if (restarter.getNumDbNodes() < 2) return NDBT_OK;
  for (Uint32 iter = 0; iter < CTE_NF_ITERATIONS; iter++) {
    /* Install before waiting: stopTest may wake us after arming. */
    CteNf10InsertGuard insertGuard = {
        ctx, &restarter, iter + 1, 0, true};
    CteNfEventListener events;
    if (!events.open(restarter)) {
      g_err << "Failed to subscribe to teardown events" << endl;
      ctx->stopTest();
      return NDBT_FAILED;
    }
    ctx->setProperty("CteNfListening", iter + 1);
    ctx->getPropertyWait("CteNfArmed", iter + 1);
    if (ctx->isTestStopped()) return NDBT_OK;
    const int peer = (int)ctx->getProperty("CteNfPeer", (Uint32)0);
    int victim = (int)ctx->getProperty("CteNfVictim", (Uint32)0);
    BaseString expected, line;
    expected.assfmt("[CTE_NF10_TEARDOWN_HELD node=%u iteration=%u "
                    "coordinator=%u key=",
                    (Uint32)peer, iter + 1, (Uint32)victim);
    if (!events.waitFor(ctx, expected.c_str(), 30000, &line) ||
        ctx->isTestStopped()) {
      g_err << "Peer " << peer << " did not hold teardown for coordinator "
            << victim << " within 30 s" << endl;
      ctx->stopTest();
      return NDBT_FAILED;
    }
    Uint32 key = RNIL;
    int consumed = 0;
    const char *marker = strstr(line.c_str(), expected.c_str());
    if (marker == nullptr ||
        sscanf(marker + strlen(expected.c_str()), "%u]%n",
               &key, &consumed) != 1 ||
        consumed == 0 || key == RNIL) {
      g_err << "Invalid teardown marker: " << line.c_str() << endl;
      ctx->stopTest();
      return NDBT_FAILED;
    }
    if (ctx->isTestStopped()) return NDBT_OK;
    ctx->setProperty("CteNfHeld", iter + 1);
    ctx->setProperty("CteNfKillIssued", iter + 1);
    g_err << "Killing coordinator " << victim << " while peer " << peer
          << " holds teardown of key " << key << endl;
    if (restarter.restartOneDbNode(victim, /* initial */ false,
                                   /* nostart */ true,
                                   /* abort */ true) != 0) {
      g_err << "restartOneDbNode(" << victim << ") failed" << endl;
      ctx->stopTest();
      return NDBT_FAILED;
    }
    expected.assfmt("[CTE_NF10_RECLAIM_SKIPPED node=%u iteration=%u "
                    "failed=%u key=%u]",
                    (Uint32)peer, iter + 1, (Uint32)victim, key);
    if (!events.waitFor(ctx, expected.c_str(), 30000)) {
      g_err << "Peer " << peer << " did not report reclaim skipping key "
            << key << " for coordinator " << victim << " within 30 s"
            << endl;
      ctx->stopTest();
      return NDBT_FAILED;
    }
    g_err << "Peer " << peer << " reported reclaim skipping held key "
          << key << endl;
    if (restarter.waitNodesNoStart(&victim, 1, 60) != 0) {
      g_err << "Coordinator " << victim << " did not reach NOT_STARTED"
            << endl;
      ctx->stopTest();
      return NDBT_FAILED;
    }
    /* I1: the API must get out of the query once its coordinator is gone. */
    if (!cteNfWaitProperty(ctx, "CteNfQueryDone", iter + 1, 120)) {
      g_err << "The query did not complete within 120 s of the coordinator "
            << "crash" << endl;
      ctx->stopTest();
      return NDBT_FAILED;
    }
    /* The peer survives: clear its hold only after matching the skip
     * and finishing the query. The guard also clears on every error. */
    if (!insertGuard.clear()) {
      ctx->stopTest();
      return NDBT_FAILED;
    }
    /* I2, I3: let the original teardown finish and bring C back. */
    if (restarter.startNodes(&victim, 1) != 0 ||
        restarter.waitClusterStarted(180) != 0) {
      g_err << "Cluster did not come back whole after coordinator " << victim
            << " died during held teardown (double teardown on a "
            << "survivor?)" << endl;
      ctx->stopTest();
      return NDBT_FAILED;
    }
    /* I4 */
    if (runCteNfLeakDumps(restarter) != NDBT_OK) {
      ctx->stopTest();
      return NDBT_FAILED;
    }
    ctx->setProperty("CteNfRestarted", iter + 1);
  }
  return NDBT_OK;
}

/*
 * Parking cases NF-11 and NF-12 (P2 park design and CTE SETUP owner-list
 * validation). Error insert 5145 on a peer P holds every SETUP_REQ while
 * its coordinator is alive, so the consumers that race ahead of the
 * SETUP (the CTE feeds of every node's workers, made remote by the
 * cross-node leaf) park on the identity placeholder. LDM/query instances
 * hold their failure sweepers until NODE_FAILREP clears the local insert.
 * The hook reports each remote requester that parks (CTE_NF11_PARKED).
 *
 * NF-11 CteRequesterDiesParked: a reported requester R (not the
 * coordinator) is killed. NODE_FAILREP ends the sweeper hold for the
 * rest of the iteration, including for any later placeholders created by
 * surviving requesters. The sweeper's REFs to R are dropped harmlessly,
 * live requesters abort, and the placeholder and park records go
 * (P logs JOIN_AGG_PARK_SWEPT naming R). The query must fail with
 * 286 / 20016, or 1274 if a sweep REF reaches DBTC first. The hold, kill
 * and sweep checks are required for either outcome. After the restart
 * the identity dump (2363) is clean. Needs three nodes: P, R and the
 * coordinator.
 *
 * NF-12 CteCoordinatorDiesParked: the coordinator is killed while its
 * own or other requesters' requests are parked at P. The SETUP hold
 * releases when the coordinator disconnects. CTE owner-list validation
 * rejects the late SETUP before allocating a state, and P reports
 * JOIN_AGG_SETUP_REJECTED. The API must see its coordinator's failure;
 * after clearing the insert and restarting the coordinator, the leak
 * dumps must show that the parked requests and placeholders were freed.
 * This covers rejected SETUP cleanup; the replay of consumers parked
 * before a SUCCESSFUL SETUP is PK-8 below. Runs on 2 nodes.
 *
 * P's insert is cleared once the sweep marker is seen and R is down,
 * before the query is waited for: with C alive, the API's close waits
 * for DBTC, whose deferred JoinAgg close needs P's held SETUP reply
 * (F-9).  NF-12's hold releases on C's disconnect and its insert is
 * cleared after the query completes.
 *
 * PK-8 CteCoordinatorDiesParkedReplay (plan section 6; guard
 * 5efa38683b1): error insert 5150 on a peer P holds its SETUP until a
 * JOIN_AGG_NULL_ROW_REQ has parked on the SETUP's identity (the query is
 * OuterAggMain: a LEFT JOIN aggregate leaf keyed on the nullable nk, so
 * P's own DBSPJ workers inject NULL rows into P's state, beside the
 * LQHKEYREQ feeds of every node), and holds the sweepers meanwhile.  The
 * SETUP then succeeds and detaches the parked consumers for replay, but
 * every LDM / query instance keeps its replays on a held chain (one
 * re-check timer per instance). CTE_PK8_REPLAY_HELD selects one held
 * NULL_ROW per instance and iteration, naming its park record and
 * coordinator. The coordinator is killed after this event. NODE_FAILREP on P
 * marks the coordinator down and clears the LDM inserts, so the held
 * replays run against a failed coordinator: the NULL_ROW replays must
 * reach the coordinator guard (P reports JOIN_AGG_NULL_ROW_REJECTED
 * naming the coordinator and the same iteration, instance and park
 * record). The guard ignores m_connected for that replay, so the host
 * record's ZNODE_DOWN must refuse it (RONDB-1124 bug 8). Ordinary late
 * NULL_ROW requests cannot satisfy this check.
 * The LQHKEYREQ replays are aborted with
 * ZNODEFAIL_BEFORE_COMMIT or, once the state is reclaimed, swept as
 * STATE_NOT_FOUND.  The query fails with a node-failure error; after the
 * insert is cleared and the coordinator restarted, the leak dumps prove
 * that the state, the identity and every park record were freed.  Runs
 * on 2 nodes.
 */
static int cteNfPickPeerNeedingThird(Ndb *ndb, NdbRestarter &restarter,
                                     Uint32 tcNodeId) {
  if (restarter.getNumDbNodes() < 3) {
    g_err << "Needs a coordinator, an armed peer and a requester on distinct "
          << "nodes" << endl;
    return -1;
  }
  return cteNfPickPeer(ndb, restarter, tcNodeId);
}

static const CteNfHoldCase CTE_NF11_HOLD = {
    "CteRequesterDiesParked", 5145, "CTE_NF11_PARKED",
    "DBTC never failed the query after its requester node died",
    CteQueryUtil::LookupMain, cteNfPickPeerNeedingThird,
    CTE_NF_KILL_EVENT_REQUESTER, "JOIN_AGG_PARK_SWEPT", nullptr, true,
    true, false};

static int runCteRequesterParkedQuery(NDBT_Context *ctx, NDBT_Step *step) {
  return runCteNfHoldQuery(ctx, step, CTE_NF11_HOLD,
                           /* allowParkSweepError */ true);
}

static int runCteRequesterParkedKiller(NDBT_Context *ctx, NDBT_Step *step) {
  return runCteNfHoldKiller(ctx, step, CTE_NF11_HOLD);
}

static const CteNfHoldCase CTE_NF12_HOLD = {
    "CteCoordinatorDiesParked", 5145, "CTE_NF11_PARKED",
    "the API never learned that its coordinator died",
    CteQueryUtil::LookupMain, cteNfPickPeer, CTE_NF_KILL_COORDINATOR,
    "JOIN_AGG_SETUP_REJECTED", nullptr, true, true, true};

static int runCteCoordinatorParkedQuery(NDBT_Context *ctx, NDBT_Step *step) {
  return runCteNfHoldQuery(ctx, step, CTE_NF12_HOLD);
}

static int runCteCoordinatorParkedKiller(NDBT_Context *ctx,
                                         NDBT_Step *step) {
  return runCteNfHoldKiller(ctx, step, CTE_NF12_HOLD);
}

static const CteNfHoldCase CTE_PK8_HOLD = {
    "CteCoordinatorDiesParkedReplay", 5150, "CTE_PK8_REPLAY_HELD",
    "the API never learned that its coordinator died while parked replays "
    "were held",
    CteQueryUtil::OuterAggMain, cteNfPickPeer, CTE_NF_KILL_COORDINATOR,
    "JOIN_AGG_NULL_ROW_REJECTED", nullptr, false, false, true};

static int runCteCoordinatorParkedReplayQuery(NDBT_Context *ctx,
                                              NDBT_Step *step) {
  return runCteNfHoldQuery(ctx, step, CTE_PK8_HOLD);
}

static int runCteCoordinatorParkedReplayKiller(NDBT_Context *ctx,
                                               NDBT_Step *step) {
  return runCteNfHoldKiller(ctx, step, CTE_PK8_HOLD);
}

/*
 * PK-8b CteCoordinatorDiesParkedScanReplay (RONDB-1124 bug 8): PK-8 for
 * a SCAN_FRAGREQ feed, the guard in initScanrec. The query is
 * ScanAggMain: the aggregate leaf is an index scan of cte_nf_src's
 * PRIMARY ordered index, so its feeds are SCAN_FRAGREQs. Error insert
 * 5161 on a peer P holds its SETUP until a SCAN_FRAGREQ has parked on
 * the SETUP's identity, then holds the replays as 5150 does, and
 * CTE_PK8_REPLAY_HELD selects one held SCAN_FRAGREQ per instance (with
 * coordinator 0: the request does not name it). The coordinator is
 * killed after this event. NODE_FAILREP on P marks it down and, for 5161,
 * queues the held replays ahead of P's own node-failure handling, so they
 * run before JOIN_AGG_NODE_FAIL_REP can release the state and their
 * identity lookup still finds it. The guard ignores m_connected for the
 * selected replay, as if DISCONNECT_REP lagged the node-failure protocol,
 * so only the host record's ZNODE_DOWN can refuse it: P must report
 * JOIN_AGG_SCAN_FRAGREQ_REJECTED naming the coordinator, the iteration,
 * instance and park record, and answer SCAN_FRAGREF 286. Before the fix
 * this guard tested m_connected only: with DISCONNECT_REP late, the
 * replay entered the state that the proxy was about to release. Then
 * the query must fail with a node-failure error, and after the
 * coordinator restarted the leak dumps must be clean. Runs on 2 nodes.
 */
static const CteNfHoldCase CTE_PK8B_HOLD = {
    "CteCoordinatorDiesParkedScanReplay", 5161, "CTE_PK8_REPLAY_HELD",
    "the API never learned that its coordinator died while parked "
    "SCAN_FRAGREQ replays were held",
    CteQueryUtil::ScanAggMain, cteNfPickPeer, CTE_NF_KILL_COORDINATOR,
    "JOIN_AGG_SCAN_FRAGREQ_REJECTED", nullptr, false, false, true};

static int runCteCoordinatorParkedScanReplayQuery(NDBT_Context *ctx,
                                                  NDBT_Step *step) {
  return runCteNfHoldQuery(ctx, step, CTE_PK8B_HOLD);
}

static int runCteCoordinatorParkedScanReplayKiller(NDBT_Context *ctx,
                                                   NDBT_Step *step) {
  return runCteNfHoldKiller(ctx, step, CTE_PK8B_HOLD);
}

/*
 * NF-13 CteCoordinatorDiesWaitingScan.
 *
 * The API holds a CTE query after its first row. The main scan runs with
 * a 64-row batch, so every DBSPJ worker has sent a non-final
 * SCAN_FRAGCONF and waits for DBTC's next SCAN_NEXTREQ (RS_WAITING).
 * The close hook then kills the coordinator. DBTC take-over handles no
 * scans, so no SCAN_NEXTREQ can follow: each surviving worker must
 * release its request when it aborts. Before the fix they stayed in the
 * scan hash as RS_ABORTED tombstones, with their arena and CTE key
 * arrays, until the node restarted, and DUMP 2650 stopped the node.
 * The survivors' SPJ_ORPHANED_SCANS marker proves the window was hit.
 */
struct CteCoordWaitingArgs {
  NdbRestarter *restarter;
  int victim;  // the coordinator once the hook issued its kill, else 0
};

static bool cteCoordWaitingBeforeClose(void *arg, Uint32 tcNodeId) {
  CteCoordWaitingArgs *a = (CteCoordWaitingArgs *)arg;
  /* The first row came with some worker's first batch; let every other
   * worker's first batch reach DBTC too, so that all of them wait. */
  NdbSleep_MilliSleep(300);
  int victim = (int)tcNodeId;
  g_err << "Killing coordinator node " << victim
        << " while its DBSPJ workers wait for SCAN_NEXTREQ" << endl;
  a->victim = victim;
  if (a->restarter->restartOneDbNode(victim, /* initial */ false,
                                     /* nostart */ true,
                                     /* abort */ true) != 0) {
    g_err << "restartOneDbNode(" << victim << ") failed" << endl;
    return false;
  }
  if (a->restarter->waitNodesNoStart(&victim, 1) != 0) {
    g_err << "waitNodesNoStart(" << victim << ") failed" << endl;
    return false;
  }
  return true;
}

/* Wait for a survivor's SPJ_ORPHANED_SCANS naming the killed coordinator. */
static bool cteNfWaitOrphanedScans(NDBT_Context *ctx,
                                   CteNfEventListener &events, int victim) {
  char failed[32];
  BaseString::snprintf(failed, sizeof(failed), " failed=%d ", victim);
  const Uint64 deadline = NdbTick_CurrentMillisecond() + 30000;
  for (Uint64 now = NdbTick_CurrentMillisecond(); now < deadline;
       now = NdbTick_CurrentMillisecond()) {
    BaseString line;
    if (!events.waitFor(ctx, "[SPJ_ORPHANED_SCANS ", Uint32(deadline - now),
                        &line)) {
      return false;
    }
    if (strstr(line.c_str(), failed) != nullptr) {
      g_err << "Survivor found the orphaned scans: " << line.c_str();
      return true;
    }
  }
  return false;
}

static int runCteCoordinatorWaitingScan(NDBT_Context *ctx, NDBT_Step *step) {
  Ndb *ndb = GETNDB(step);
  NdbRestarter restarter;
  if (restarter.getNumDbNodes() < 2) {
    g_err << "[SKIPPED] CteCoordinatorDiesWaitingScan needs >= 2 data nodes"
          << endl;
    return NDBT_OK;
  }
  if (runCteNfCheckQuery(ndb, "Baseline") != NDBT_OK) return NDBT_FAILED;
  for (Uint32 iter = 0; iter < CTE_NF_ITERATIONS; iter++) {
    g_err << "=== CteCoordinatorDiesWaitingScan iteration " << iter << " ==="
          << endl;
    /* Subscribe before the kill: the marker comes with NODE_FAILREP. */
    CteNfEventListener events;
    if (!events.open(restarter)) {
      g_err << "Failed to subscribe to management events" << endl;
      return NDBT_FAILED;
    }
    CteCoordWaitingArgs args = {&restarter, 0};
    CteQueryUtil::Options opt;
    opt.shape = CteQueryUtil::LookupMain;
    opt.closeAfterFirstBatch = true;
    opt.mainBatchRows = 64;
    opt.beforeClose = cteCoordWaitingBeforeClose;
    opt.arg = &args;
    CteQueryUtil::Result res;
    /* The close after the kill fails at once on the TC's disconnect. */
    const int rc = CteQueryUtil::runQuery(ndb, opt, res);
    g_err << "Query returned rc=" << rc << " failedAt=" << res.failedAt
          << " ndbError=" << res.ndbError << " rows=" << res.rows
          << " closeError=" << res.closeError << endl;
    const bool killed = args.victim != 0;
    const bool window =
        killed && rc == 0 && cteNfWaitOrphanedScans(ctx, events, args.victim);
    if (killed && (restarter.startNodes(&args.victim, 1) != 0 ||
                   restarter.waitClusterStarted(180) != 0)) {
      g_err << "Coordinator " << args.victim << " did not rejoin" << endl;
      return NDBT_FAILED;
    }
    if (!killed || rc != 0) {
      g_err << "The coordinator was not killed after the first row" << endl;
      return NDBT_FAILED;
    }
    if (!window) {
      g_err << "No survivor reported SPJ_ORPHANED_SCANS for coordinator "
            << args.victim << " within 30 s: no DBSPJ worker was waiting "
            << "for SCAN_NEXTREQ when it died" << endl;
      return NDBT_FAILED;
    }
    /* I4: 2650 finds no DBSPJ request left, the others no join-agg record. */
    if (runCteNfLeakDumps(restarter) != NDBT_OK) return NDBT_FAILED;
  }
  /* I5 */
  if (runCteNfCheckQuery(ndb, "Post-recovery") != NDBT_OK) return NDBT_FAILED;
  return NDBT_OK;
}

/*
 * NF-14 JoinAggCoordinatorDiesAtOwner.
 *
 * DblqhProxy reclaims a failed coordinator's join-aggregation states once
 * every LDM has handled the NODE_FAILREP, and skips FINALIZING /
 * SENDING_RESULTS: the owner LDM's merge and send continuations must
 * stop first. They stopped only on m_connected, which clears on
 * DISCONNECT_REP and can come after the whole protocol; they now also
 * stop on the owner's host record (ZNODE_DOWN, set in its NODE_FAILREP,
 * ahead of the rest of its failure handling).
 *
 * Error insert 5154, armed on every node for the self-join aggregation of
 * runJoinAggQuery (main aggregation, no CTE), holds the owner's merge
 * (FINALIZING) and ignores m_connected, so only ZNODE_DOWN can stop it.
 * The killer waits for the owner's hold marker naming the coordinator,
 * kills it and requires the survivor's JOIN_AGG_RELEASES_QUEUED for it:
 * the merge stopped and the state was reclaimed. Before the fix the merge
 * outlived node-failure handling, the reclaim skipped it and it leaked.
 * Then the hold is cleared, the coordinator restarted and the leak dumps
 * run.
 */
static const int JA_OWNER_INSERT = 5154;
static const char *const JA_OWNER_MARKER = "[JOIN_AGG_MERGE_HELD ";
static const Uint32 JA_OWNER_ITERATIONS = 2;

/* A clean join aggregation; temporary effects of a recent restart get
 * two more attempts. */
static bool joinAggOwnerCleanQuery(Ndb *ndb, const NdbDictionary::Table *tab,
                                   const char *when) {
  for (int attempt = 0; attempt < 3; attempt++) {
    const int rc = runJoinAggQuery(ndb, tab);
    if (rc == 0) return true;
    g_err << when << ": join aggregation attempt " << attempt << " rc=" << rc
          << endl;
    if (rc == -2) return false;
    NdbSleep_SecSleep(5);
  }
  return false;
}

static int runJoinAggOwnerQuery(NDBT_Context *ctx, NDBT_Step *step) {
  Ndb *ndb = GETNDB(step);
  const NdbDictionary::Table *tab = ctx->getTab();
  NdbRestarter restarter;
  if (restarter.getNumDbNodes() < 2) {
    g_err << "[SKIPPED] JoinAggCoordinatorDiesAtOwner needs >= 2 data nodes"
          << endl;
    ctx->stopTest();
    return NDBT_OK;
  }
  for (Uint32 w = 0; w < JA_OWNER_ITERATIONS; w++) {
    if (!joinAggOwnerCleanQuery(ndb, tab, w == 0 ? "Baseline" : "Recovery")) {
      ctx->stopTest();
      return NDBT_FAILED;
    }
    ctx->setProperty("JaOwnerReady", w + 1);
    ctx->getPropertyWait("JaOwnerArmed", w + 1);
    if (ctx->isTestStopped()) return NDBT_FAILED;
    /* Fails once the coordinator is killed; the killer judges the window. */
    const int rc = runJoinAggQuery(ndb, tab);
    g_err << "Held query of iteration " << w << " returned rc=" << rc << endl;
    ctx->setProperty("JaOwnerQueryDone", w + 1);
    ctx->getPropertyWait("JaOwnerRestarted", w + 1);
    if (ctx->isTestStopped()) return NDBT_FAILED;
  }
  const bool ok = joinAggOwnerCleanQuery(ndb, tab, "Post-recovery");
  ctx->stopTest();
  return ok ? NDBT_OK : NDBT_FAILED;
}

static void joinAggOwnerClearInserts(NdbRestarter &restarter, int victim) {
  for (int i = 0; i < restarter.getNumDbNodes(); i++) {
    const int n = restarter.getDbNodeId(i);
    if (n != victim) restarter.insertErrorInNode(n, 0);
  }
}

static int runJoinAggOwnerKiller(NDBT_Context *ctx, NDBT_Step *step) {
  NdbRestarter restarter;
  if (restarter.getNumDbNodes() < 2) return NDBT_OK;
  for (Uint32 w = 0; w < JA_OWNER_ITERATIONS; w++) {
    const int insert = JA_OWNER_INSERT;
    const Uint32 iteration = w + 1;
    ctx->getPropertyWait("JaOwnerReady", w + 1);
    if (ctx->isTestStopped()) return NDBT_OK;
    g_err << "=== JoinAggCoordinatorDiesAtOwner iteration " << w << " ==="
          << endl;
    CteNfEventListener events;
    if (!events.open(restarter)) {
      g_err << "Failed to subscribe to management events" << endl;
      ctx->stopTest();
      return NDBT_FAILED;
    }
    if (restarter.insertError2InAllNodes(insert, iteration) != 0) {
      g_err << "insertError2InAllNodes(" << insert << ") failed" << endl;
      joinAggOwnerClearInserts(restarter, 0);
      ctx->stopTest();
      return NDBT_FAILED;
    }
    ctx->setProperty("JaOwnerArmed", w + 1);

    BaseString line;
    Uint32 node = 0, iter = 0, coordinator = 0;
    const char *marker = nullptr;
    if (events.waitFor(ctx, JA_OWNER_MARKER, 30000, &line)) {
      marker = strstr(line.c_str(), " node=");
    }
    if (marker == nullptr ||
        sscanf(marker, " node=%u iteration=%u coordinator=%u]", &node, &iter,
               &coordinator) != 3 ||
        iter != iteration || coordinator == 0 || coordinator == node) {
      g_err << "No valid " << JA_OWNER_MARKER << "marker within 30 s: "
            << line.c_str() << endl;
      joinAggOwnerClearInserts(restarter, 0);
      ctx->stopTest();
      return NDBT_FAILED;
    }
    int victim = (int)coordinator;
    g_err << "Node " << node << " holds the merge of coordinator "
          << victim << "; killing the coordinator" << endl;
    if (restarter.restartOneDbNode(victim, /* initial */ false,
                                   /* nostart */ true,
                                   /* abort */ true) != 0 ||
        restarter.waitNodesNoStart(&victim, 1) != 0) {
      g_err << "Failed to kill coordinator " << victim << endl;
      joinAggOwnerClearInserts(restarter, victim);
      ctx->stopTest();
      return NDBT_FAILED;
    }
    /* The held merge stopped on ZNODE_DOWN, so the proxy reclaimed the
     * state after node-failure handling. */
    BaseString reclaim;
    reclaim.assfmt("[JOIN_AGG_RELEASES_QUEUED node=%u failed=%d ", node,
                   victim);
    const bool reclaimed = events.waitFor(ctx, reclaim.c_str(), 30000);
    joinAggOwnerClearInserts(restarter, victim);
    if (!cteNfWaitProperty(ctx, "JaOwnerQueryDone", w + 1, 120)) {
      g_err << "The held query did not end within 120 s of the kill" << endl;
      ctx->stopTest();
      return NDBT_FAILED;
    }
    if (restarter.startNodes(&victim, 1) != 0 ||
        restarter.waitClusterStarted(180) != 0) {
      g_err << "Coordinator " << victim << " did not rejoin" << endl;
      ctx->stopTest();
      return NDBT_FAILED;
    }
    if (!reclaimed) {
      g_err << "No JOIN_AGG_RELEASES_QUEUED from node " << node
            << " for coordinator " << victim << " within 30 s: the owner's "
            << "merge outlived node-failure handling and its state was "
            << "not reclaimed" << endl;
      ctx->stopTest();
      return NDBT_FAILED;
    }
    /* I4 */
    if (runCteNfLeakDumps(restarter) != NDBT_OK) {
      ctx->stopTest();
      return NDBT_FAILED;
    }
    ctx->setProperty("JaOwnerRestarted", w + 1);
  }
  return NDBT_OK;
}

/*
 * F-12: create SETUP obligations after the victim's failure handling ended.
 * LookupMain exercises CTE SETUP; OuterAggMain exercises main-only SETUP.
 * No later node failure may be needed to complete either query or close.
 */
static bool cteSetupFailedNodeCheckTc(void *arg, Uint32 tcNodeId) {
  return tcNodeId == *static_cast<const Uint32 *>(arg);
}

static int cteSetupFailedNodeAttempt(NDBT_Context *ctx, Ndb *ndb,
                                     NdbRestarter &restarter, Uint32 tc,
                                     int victim, CteQueryUtil::Shape shape,
                                     Uint32 iteration) {
  CteNfEventListener events;
  if (!events.open(restarter) ||
      !cteNf10InsertError(restarter, tc, 8314, victim))
    return NDBT_FAILED;

  CteQueryUtil::Options opt;
  opt.shape = shape;
  opt.tcNodeId = tc;
  opt.beforeExecute = cteSetupFailedNodeCheckTc;
  opt.arg = &tc;
  CteQueryUtil::Result res;
  int rc = 0;
  const Uint64 start = NdbTick_CurrentMillisecond();
  ctx->setProperty("CteSetupAttempt", iteration);
  do {
    res = CteQueryUtil::Result();
    rc = CteQueryUtil::runQuery(ndb, opt, res);
    if (rc != 0) break;
    if (!CteQueryUtil::resultMatches(shape, res, CTE_NF_ROWS, CTE_NF_GROUPS))
      break;
    /* 8314 waits for DBTC's failure handling to finish. A successful
     * query before then is only a warm-up; it cannot satisfy this test. */
    NdbSleep_MilliSleep(100);
  } while (NdbTick_CurrentMillisecond() - start < 30000);
  const Uint64 elapsed = NdbTick_CurrentMillisecond() - start;
  ctx->setProperty("CteSetupAttempt", Uint32(0));

  Uint32 closeLimitMillis = 30000;
  DBUG_EXECUTE_IF("ndb_reduced_api_protocol_timeout",
                 { closeLimitMillis = 5000; });
  g_err << "F-12 shape=" << (Uint32)shape << " rc=" << rc
        << " error=" << res.ndbError << " at " << res.failedAt
        << " elapsed=" << elapsed << " close=" << res.closeMillis << endl;
  if (!cteNf10InsertError(restarter, tc, 0) ||
      rc != -1 || res.ndbError != 286 || elapsed >= 30000 ||
      res.closeMillis >= closeLimitMillis ||
      (res.closeError != 0 && res.closeError != 286))
    return NDBT_FAILED;

  BaseString marker;
  marker.assfmt("[JOIN_AGG_SETUP_FAILED_NODE node=%u failed=%u]",
                tc, (Uint32)victim);
  if (!events.waitFor(ctx, marker.c_str(), 5000)) {
    g_err << "8314 did not inject a SETUP after failure handling completed"
          << endl;
    return NDBT_FAILED;
  }

  /* Let queued fire-and-forget releases drain, then check the survivors
   * BEFORE restarting the victim. A restart must not hide leaked state. */
  NdbSleep_MilliSleep(1000);
  const int codes[] = {DumpStateOrd::TcDumpJoinAggRecords,
                       DumpStateOrd::LqhDumpJoinAggStates};
  for (int i = 0; i < restarter.getNumDbNodes(); i++) {
    const int node = restarter.getDbNodeId(i);
    if (node == victim) continue;
    for (unsigned d = 0; d < NDB_ARRAY_SIZE(codes); d++) {
      int dump[] = {codes[d], (int)iteration};
      marker.assfmt("[JOIN_AGG_LEAK_CHECK_OK node=%u dump=%u cookie=%u]",
                    (Uint32)node, (Uint32)codes[d], iteration);
      if (restarter.dumpStateOneNode(node, dump, 2) != 0 ||
          !events.waitFor(ctx, marker.c_str(), 10000))
        return NDBT_FAILED;
    }
  }
  return restarter.checkClusterAlive(&victim, 1) == 0
             ? NDBT_OK : NDBT_FAILED;
}

static int runCteSetupFailedNodeImpl(NDBT_Context *ctx, NDBT_Step *step) {
  NdbRestarter restarter;
  if (restarter.waitClusterStarted(120) != 0) return NDBT_FAILED;
  const int tc = restarter.getDbNodeId(0);
  const int victim = restarter.getRandomNodeSameNodeGroup(tc, 0);
  if (victim < 0) {
    g_err << "[SKIPPED] CteSetupAlreadyFailedNode needs two replicas" << endl;
    return NDBT_OK;
  }
  Ndb *ndb = GETNDB(step);
  const CteQueryUtil::Shape shapes[] = {CteQueryUtil::LookupMain,
                                       CteQueryUtil::OuterAggMain};
  for (unsigned i = 0; i < NDB_ARRAY_SIZE(shapes); i++) {
    if (runCteNfCheckQuery(ndb, "Baseline", shapes[i]) != NDBT_OK)
      return NDBT_FAILED;
  }

  int result = NDBT_OK;
  do {
    CHECK2(restarter.restartOneDbNode(victim, false, true, true) == 0);
    CHECK2(restarter.waitNodesNoStart(&victim, 1, 120) == 0);
    for (unsigned i = 0; i < NDB_ARRAY_SIZE(shapes); i++) {
      if (cteSetupFailedNodeAttempt(ctx, ndb, restarter, tc, victim,
                                    shapes[i], i + 1) != NDBT_OK) {
        result = NDBT_FAILED;
        break;
      }
    }
  } while (false);

  /* Restore the cluster on ordinary assertion/management failures too. */
  if (!cteNf10InsertError(restarter, tc, 0)) result = NDBT_FAILED;
  if (restarter.startNodes(&victim, 1) != 0 ||
      restarter.waitClusterStarted(180) != 0)
    result = NDBT_FAILED;
  if (result != NDBT_OK) return result;
  for (unsigned i = 0; i < NDB_ARRAY_SIZE(shapes); i++) {
    if (runCteNfCheckQuery(ndb, "Post-recovery", shapes[i]) != NDBT_OK)
      return NDBT_FAILED;
  }
  return runCteNfLeakDumps(restarter);
}

static int runCteSetupFailedNode(NDBT_Context *ctx, NDBT_Step *step) {
  const int result = runCteSetupFailedNodeImpl(ctx, step);
  ctx->stopTest();
  return result;
}

/* stopTest() cannot interrupt runQuery() blocked in query->close().
 * Abort the test process on expiry, rather than wait for the API's
 * multi-minute timeout or let a timed-out query count as a pass. */
static int runCteSetupFailedNodeWatchdog(NDBT_Context *ctx, NDBT_Step *step) {
  Uint32 previous = 0;
  Uint64 start = 0;
  while (!ctx->isTestStopped()) {
    const Uint32 current = ctx->getProperty("CteSetupAttempt", Uint32(0));
    if (current != previous) {
      previous = current;
      start = NdbTick_CurrentMillisecond();
    }
    if (current != 0 && NdbTick_CurrentMillisecond() - start >= 30000) {
      g_err << "F-12: query/close exceeded 30 s; aborting test process"
            << endl;
      abort();
    }
    NdbSleep_MilliSleep(100);
  }
  return NDBT_OK;
}

NDBT_TESTSUITE(testNodeRestart);
TESTCASE("NoLoad",
         "Test that one node at a time can be stopped and then restarted "
         "when there are no load on the system. Do this loop number of times") {
  INITIALIZER(runCheckAllNodesStarted);
  INITIALIZER(runLoadTable);
  STEP(runRestarter);
  FINALIZER(runClearTable);
}
TESTCASE("PkRead",
         "Test that one node at a time can be stopped and then restarted "
         "perform pk read while restarting. Do this loop number of times") {
  TC_PROPERTY("ReadLockMode", NdbOperation::LM_Read);
  INITIALIZER(runCheckAllNodesStarted);
  INITIALIZER(runLoadTable);
  STEP(runRestarter);
  STEP(runPkReadUntilStopped);
  FINALIZER(runClearTable);
}
TESTCASE("PkReadCommitted",
         "Test that one node at a time can be stopped and then restarted "
         "perform pk read while restarting. Do this loop number of times") {
  TC_PROPERTY("ReadLockMode", NdbOperation::LM_CommittedRead);
  INITIALIZER(runCheckAllNodesStarted);
  INITIALIZER(runLoadTable);
  STEP(runRestarter);
  STEP(runPkReadUntilStopped);
  FINALIZER(runClearTable);
}
TESTCASE("MixedPkRead",
         "Test that one node at a time can be stopped and then restarted "
         "perform pk read while restarting. Do this loop number of times") {
  TC_PROPERTY("ReadLockMode", Uint32(-1));
  INITIALIZER(runCheckAllNodesStarted);
  INITIALIZER(runLoadTable);
  STEP(runRestarter);
  STEP(runPkReadUntilStopped);
  FINALIZER(runClearTable);
}
TESTCASE("PkReadPkUpdate",
         "Test that one node at a time can be stopped and then restarted "
         "perform pk read and pk update while restarting. Do this loop number "
         "of times") {
  TC_PROPERTY("ReadLockMode", NdbOperation::LM_Read);
  INITIALIZER(runCheckAllNodesStarted);
  INITIALIZER(runLoadTable);
  STEP(runRestarter);
  STEP(runPkReadUntilStopped);
  STEP(runPkUpdateUntilStopped);
  STEP(runPkReadPkUpdateUntilStopped);
  STEP(runPkReadUntilStopped);
  STEP(runPkUpdateUntilStopped);
  STEP(runPkReadPkUpdateUntilStopped);
  FINALIZER(runClearTable);
}
TESTCASE("MixedPkReadPkUpdate",
         "Test that one node at a time can be stopped and then restarted "
         "perform pk read and pk update while restarting. Do this loop number "
         "of times") {
  TC_PROPERTY("ReadLockMode", Uint32(-1));
  INITIALIZER(runCheckAllNodesStarted);
  INITIALIZER(runLoadTable);
  STEP(runRestarter);
  STEP(runPkReadUntilStopped);
  STEP(runPkUpdateUntilStopped);
  STEP(runPkReadPkUpdateUntilStopped);
  STEP(runPkReadUntilStopped);
  STEP(runPkUpdateUntilStopped);
  STEP(runPkReadPkUpdateUntilStopped);
  FINALIZER(runClearTable);
}
TESTCASE("ReadUpdateScan",
         "Test that one node at a time can be stopped and then restarted "
         "perform pk read, pk update and scan reads while restarting. Do this "
         "loop number of times") {
  INITIALIZER(runCheckAllNodesStarted);
  INITIALIZER(runLoadTable);
  STEP(runRestarter);
  STEP(runPkReadUntilStopped);
  STEP(runPkUpdateUntilStopped);
  STEP(runPkReadPkUpdateUntilStopped);
  STEP(runScanReadUntilStopped);
  STEP(runScanUpdateUntilStopped);
  FINALIZER(runClearTable);
}
TESTCASE("MixedReadUpdateScan",
         "Test that one node at a time can be stopped and then restarted "
         "perform pk read, pk update and scan reads while restarting. Do this "
         "loop number of times") {
  TC_PROPERTY("ReadLockMode", Uint32(-1));
  TC_PROPERTY("HugoRowCheck", Uint32(1));
  INITIALIZER(runCheckAllNodesStarted);
  INITIALIZER(runHugoRowCheckOn);
  INITIALIZER(runLoadTable);
  STEP(runRestarter);
  STEP(runPkReadUntilStopped);
  STEP(runPkUpdateUntilStopped);
  STEP(runPkReadPkUpdateUntilStopped);
  STEP(runScanReadUntilStopped);
  STEP(runScanUpdateUntilStopped);
  FINALIZER(runClearTable);
  FINALIZER(runHugoRowCheckOff);
}
TESTCASE("Terror",
         "Test that one node at a time can be stopped and then restarted "
         "perform all kind of transactions while restarting. Do this loop "
         "number of times") {
  INITIALIZER(runCheckAllNodesStarted);
  INITIALIZER(runLoadTable);
  STEP(runRestarter);
  STEP(runPkReadUntilStopped);
  STEP(runPkUpdateUntilStopped);
  STEP(runScanReadUntilStopped);
  STEP(runScanUpdateUntilStopped);
  FINALIZER(runClearTable);
}
TESTCASE("FullDb",
         "Test that one node at a time can be stopped and then restarted "
         "when db is full. Do this loop number of times") {
  INITIALIZER(runCheckAllNodesStarted);
  INITIALIZER(runFillTable);
  STEP(runRestarter);
}
TESTCASE("RestartRandomNode",
         "Test that we can execute the restart RestartRandomNode loop\n"
         "number of times") {
  INITIALIZER(runCheckAllNodesStarted);
  INITIALIZER(runLoadTable);
  STEP(runNamedRestartTest);
  FINALIZER(runScanReadVerify);
  FINALIZER(runClearTable);
}
TESTCASE("RestartRandomNodeError",
         "Test that we can execute the restart RestartRandomNodeError loop\n"
         "number of times") {
  INITIALIZER(runCheckAllNodesStarted);
  INITIALIZER(runLoadTable);
  STEP(runNamedRestartTest);
  FINALIZER(runScanReadVerify);
  FINALIZER(runClearTable);
}
TESTCASE("RestartRandomNodeInitial",
         "Test that we can execute the restart RestartRandomNodeInitial loop\n"
         "number of times") {
  INITIALIZER(runCheckAllNodesStarted);
  INITIALIZER(runLoadTable);
  STEP(runNamedRestartTest);
  FINALIZER(runScanReadVerify);
  FINALIZER(runClearTable);
}
TESTCASE("RestartNFDuringNR",
         "Test that we can execute the restart RestartNFDuringNR loop\n"
         "number of times") {
  TC_PROPERTY("Slowdown", 1);
  INITIALIZER(runCheckAllNodesStarted);
  INITIALIZER(runLoadTable);
  STEP(runNamedRestartTest);
  STEP(runPkUpdateUntilStopped);
  STEP(runScanUpdateUntilStopped);
  FINALIZER(runScanReadVerify);
  FINALIZER(runClearTable);
}
TESTCASE("RestartMasterNodeError",
         "Test that we can execute the restart RestartMasterNodeError loop\n"
         "number of times") {
  INITIALIZER(runCheckAllNodesStarted);
  INITIALIZER(runLoadTable);
  STEP(runNamedRestartTest);
  FINALIZER(runScanReadVerify);
  FINALIZER(runClearTable);
}
TESTCASE("GetTabInfoOverload",
         "Test behaviour of GET_TABINFOREQ overload + LCP + restart") {
  TC_PROPERTY("NumTables", 20);
  INITIALIZER(createManyTables);
  STEPS(runGetTabInfo, 20);
  STEP(runLCPandRestart);
  FINALIZER(dropManyTables);
};

TESTCASE("TwoNodeFailure",
         "Test that we can execute the restart TwoNodeFailure\n"
         "(which is a multiple node failure restart) loop\n"
         "number of times") {
  INITIALIZER(runCheckAllNodesStarted);
  INITIALIZER(runLoadTable);
  STEP(runNamedRestartTest);
  FINALIZER(runScanReadVerify);
  FINALIZER(runClearTable);
}
TESTCASE("TwoMasterNodeFailure",
         "Test that we can execute the restart TwoMasterNodeFailure\n"
         "(which is a multiple node failure restart) loop\n"
         "number of times") {
  INITIALIZER(runCheckAllNodesStarted);
  INITIALIZER(runLoadTable);
  STEP(runNamedRestartTest);
  FINALIZER(runScanReadVerify);
  FINALIZER(runClearTable);
}
TESTCASE("FiftyPercentFail",
         "Test that we can execute the restart FiftyPercentFail\n"
         "(which is a multiple node failure restart) loop\n"
         "number of times") {
  INITIALIZER(runCheckAllNodesStarted);
  INITIALIZER(runLoadTable);
  STEP(runNamedRestartTest);
  FINALIZER(runScanReadVerify);
  FINALIZER(runClearTable);
}
TESTCASE("RestartAllNodes",
         "Test that we can execute the restart RestartAllNodes\n"
         "(which is a system  restart) loop\n"
         "number of times") {
  INITIALIZER(runCheckAllNodesStarted);
  INITIALIZER(runLoadTable);
  STEP(runNamedRestartTest);
  FINALIZER(runScanReadVerify);
  FINALIZER(runClearTable);
}
TESTCASE("RestartAllNodesAbort",
         "Test that we can execute the restart RestartAllNodesAbort\n"
         "(which is a system  restart) loop\n"
         "number of times") {
  INITIALIZER(runCheckAllNodesStarted);
  INITIALIZER(runLoadTable);
  STEP(runNamedRestartTest);
  FINALIZER(runScanReadVerify);
  FINALIZER(runClearTable);
}
TESTCASE("RestartAllNodesError9999",
         "Test that we can execute the restart RestartAllNodesError9999\n"
         "(which is a system  restart) loop\n"
         "number of times") {
  INITIALIZER(runCheckAllNodesStarted);
  INITIALIZER(runLoadTable);
  STEP(runNamedRestartTest);
  FINALIZER(runScanReadVerify);
  FINALIZER(runClearTable);
}
TESTCASE("FiftyPercentStopAndWait",
         "Test that we can execute the restart FiftyPercentStopAndWait\n"
         "(which is a system  restart) loop\n"
         "number of times") {
  INITIALIZER(runCheckAllNodesStarted);
  INITIALIZER(runLoadTable);
  STEP(runNamedRestartTest);
  FINALIZER(runScanReadVerify);
  FINALIZER(runClearTable);
}
TESTCASE("RestartNodeDuringLCP",
         "Test that we can execute the restart RestartRandomNode loop\n"
         "number of times") {
  TC_PROPERTY("Slowdown", 1);
  INITIALIZER(runCheckAllNodesStarted);
  INITIALIZER(runLoadTable);
  STEP(runNamedRestartTest);
  STEP(runPkUpdateUntilStopped);
  STEP(runScanUpdateUntilStopped);
  FINALIZER(runScanReadVerify);
  FINALIZER(runClearTable);
}
TESTCASE("StopOnError",
         "Test StopOnError. A node that has StopOnError set to false "
         "should restart automatically when an error occurs") {
  INITIALIZER(runCheckAllNodesStarted);
  INITIALIZER(runLoadTable);
  STEP(runNamedRestartTest);
  FINALIZER(runScanReadVerify);
  FINALIZER(runClearTable);
}
TESTCASE("CommittedRead", "Test committed read") {
  INITIALIZER(runLoadTable);
  STEP(runDirtyRead);
  FINALIZER(runClearTable);
}
TESTCASE("LateCommit", "Test commit after node failure") {
  INITIALIZER(runLoadTable);
  STEP(runLateCommit);
  FINALIZER(runClearTable);
}
TESTCASE("Bug15587", "Test bug with NF during NR") {
  INITIALIZER(runLoadTable);
  STEP(runScanUpdateUntilStopped);
  STEP(runBug15587);
  FINALIZER(runClearTable);
}
TESTCASE("Bug15632", "Test bug with NF during NR") {
  INITIALIZER(runLoadTable);
  STEP(runBug15632);
  FINALIZER(runClearTable);
}
TESTCASE("Bug15685", "Test bug with NF during abort") {
  STEP(runBug15685);
  FINALIZER(runClearTable);
}
TESTCASE("Bug16772",
         "Test bug with restarting before NF handling is complete") {
  STEP(runBug16772);
}
TESTCASE("Bug18414", "Test bug with NF during NR") {
  INITIALIZER(runLoadTable);
  STEP(runBug18414);
  FINALIZER(runClearTable);
}
TESTCASE("Bug18612", "Test bug with partitioned clusters") {
  INITIALIZER(runLoadTable);
  STEP(runBug18612);
  FINALIZER(runClearTable);
}
TESTCASE("Bug18612SR", "Test bug with partitioned clusters") {
  INITIALIZER(runLoadTable);
  STEP(runBug18612SR);
  FINALIZER(runRestartAllNodes);
  FINALIZER(runClearTable);
}
TESTCASE("Bug20185", "") {
  INITIALIZER(runLoadTable);
  STEP(runBug20185);
  FINALIZER(runClearTable);
}
TESTCASE("Bug24543", "") { INITIALIZER(runBug24543); }
TESTCASE("Bug21271", "") {
  INITIALIZER(runLoadTable);
  STEP(runBug21271);
  STEP(runPkUpdateUntilStopped);
  FINALIZER(runClearTable);
}
TESTCASE("Bug24717", "") { INITIALIZER(runBug24717); }
TESTCASE("Bug25364", "") { INITIALIZER(runBug25364); }
TESTCASE("Bug25468", "") { INITIALIZER(runBug25468); }
TESTCASE("Bug25554", "") { INITIALIZER(runBug25554); }
TESTCASE("Bug25984", "") { INITIALIZER(runBug25984); }
TESTCASE("Bug26457", "") { INITIALIZER(runBug26457); }
TESTCASE("Bug26481", "") { INITIALIZER(runBug26481); }
TESTCASE("InitialNodeRestartTest", "") {
  INITIALIZER(runInitialNodeRestartTest);
}
TESTCASE("Bug26450", "") {
  INITIALIZER(runLoadTable);
  INITIALIZER(runBug26450);
}
TESTCASE("Bug27003", "") { INITIALIZER(runBug27003); }
TESTCASE("Bug27283", "") { INITIALIZER(runBug27283); }
TESTCASE("Bug27466", "") { INITIALIZER(runBug27466); }
TESTCASE("Bug28023", "") { INITIALIZER(runBug28023); }
TESTCASE("Bug28717", "") { INITIALIZER(runBug28717); }
TESTCASE("Bug31980", "") { INITIALIZER(runBug31980); }
TESTCASE("Bug29364", "") {
  INITIALIZER(changeStartPartitionedTimeout);
  INITIALIZER(runBug29364);
  FINALIZER(changeStartPartitionedTimeout);
}
TESTCASE("GCP", "") {
  INITIALIZER(runLoadTable);
  STEP(runGCP);
  STEP(runScanUpdateUntilStopped);
  FINALIZER(runClearTable);
}
TESTCASE("CommitAck", "") {
  INITIALIZER(runCommitAck);
  FINALIZER(runClearTable);
}
TESTCASE("Bug32160", "") { INITIALIZER(runBug32160); }
TESTCASE("pnr", "Parallel node restart") {
  TC_PROPERTY("ScanUpdateNoRowCountCheck", 1);
  INITIALIZER(runLoadTable);
  INITIALIZER(runCreateBigTable);
  STEP(runScanUpdateUntilStopped);
  STEP(runDeleteInsertUntilStopped);
  STEP(runPnr);
  FINALIZER(runClearTable);
  FINALIZER(runDropBigTable);
}
TESTCASE("pnr_lcp", "Parallel node restart") {
  TC_PROPERTY("LCP", 1);
  TC_PROPERTY("ScanUpdateNoRowCountCheck", 1);
  INITIALIZER(runLoadTable);
  INITIALIZER(runCreateBigTable);
  STEP(runScanUpdateUntilStopped);
  STEP(runDeleteInsertUntilStopped);
  STEP(runPnr);
  FINALIZER(runClearTable);
  FINALIZER(runDropBigTable);
}
TESTCASE("Bug32922", "") { INITIALIZER(runBug32922); }
TESTCASE("Bug34216", "") {
  INITIALIZER(runCheckAllNodesStarted);
  INITIALIZER(runLoadTable);
  STEP(runBug34216);
  FINALIZER(runClearTable);
}
TESTCASE("mixedmultiop", "") {
  TC_PROPERTY("MULTI_OP", 5);
  INITIALIZER(runCheckAllNodesStarted);
  INITIALIZER(runLoadTable);
  STEP(runNF_commit);
  STEP(runPkUpdateUntilStopped);
  STEP(runPkUpdateUntilStopped);
  FINALIZER(runClearTable);
}
TESTCASE("Bug34702", "") { INITIALIZER(runBug34702); }
TESTCASE("MNF", "") {
  INITIALIZER(runLoadTable);
  STEP(runMNF);
  STEP(runScanUpdateUntilStopped);
}
TESTCASE("Bug36199", "") { INITIALIZER(runBug36199); }
TESTCASE("Bug36246", "") {
  INITIALIZER(runLoadTable);
  STEP(runBug36246);
  VERIFIER(runClearTable);
}
TESTCASE("Bug36247", "") {
  INITIALIZER(runLoadTable);
  STEP(runBug36247);
  VERIFIER(runClearTable);
}
TESTCASE("Bug36276", "") {
  INITIALIZER(runLoadTable);
  STEP(runBug36276);
  VERIFIER(runClearTable);
}
TESTCASE("Bug36245", "") {
  INITIALIZER(runLoadTable);
  STEP(runBug36245);
  VERIFIER(runClearTable);
}
TESTCASE("NF_Hammer", "") {
  TC_PROPERTY("Sleep0", 9000);
  TC_PROPERTY("Sleep1", 3000);
  TC_PROPERTY("Rand", 1);
  INITIALIZER(runLoadTable);
  STEPS(runHammer, 25);
  STEP(runRestarter);
  VERIFIER(runClearTable);
}
TESTCASE("Bug41295", "") {
  TC_PROPERTY("Threads", 25);
  INITIALIZER(runLoadTable);
  STEPS(runMixedLoad, 25);
  STEP(runBug41295);
  FINALIZER(runClearTable);
}
TESTCASE("Bug41469", "") {
  INITIALIZER(runLoadTable);
  STEP(runBug41469);
  STEP(runScanUpdateUntilStopped);
  FINALIZER(runClearTable);
}
TESTCASE("Bug42422", "") { INITIALIZER(runBug42422); }
TESTCASE("Bug43224", "") { INITIALIZER(runBug43224); }
TESTCASE("Bug58453", "") { INITIALIZER(runBug58453); }
TESTCASE("Bug43888", "") { INITIALIZER(runBug43888); }
TESTCASE("Bug44952",
         "Test that we can execute the restart RestartNFDuringNR loop\n"
         "number of times") {
  INITIALIZER(runCheckAllNodesStarted);
  INITIALIZER(runLoadTable);
  STEP(runBug44952);
  STEP(runPkUpdateUntilStopped);
  STEP(runScanUpdateUntilStopped);
  FINALIZER(runScanReadVerify);
  FINALIZER(runClearTable);
}
TESTCASE("Bug48474", "") {
  INITIALIZER(runLoadTable);
  INITIALIZER(initBug48474);
  STEP(runBug48474);
  STEP(runScanUpdateUntilStopped);
  FINALIZER(cleanupBug48474);
}
TESTCASE("MixReadUnlockRestart",
         "Run mixed read+unlock and update transactions") {
  INITIALIZER(runCheckAllNodesStarted);
  INITIALIZER(runLoadTable);
  STEP(runPkReadPkUpdateUntilStopped);
  STEP(runPkReadPkUpdatePkUnlockUntilStopped);
  STEP(runPkReadPkUpdatePkUnlockUntilStopped);
  STEP(runRestarter);
  FINALIZER(runClearTable);
}
TESTCASE("Bug56044", "") { INITIALIZER(runBug56044); }
TESTCASE("Bug57767", "") {
  INITIALIZER(runLoadTable);
  INITIALIZER(runBug57767)
}
TESTCASE("Bug57522", "") { INITIALIZER(runBug57522); }
TESTCASE("Bug16944817", "") { INITIALIZER(runBug16944817); }
TESTCASE("MasterFailSlowLCP",
         "DIH Master failure during a slow LCP can cause a crash.") {
  INITIALIZER(runMasterFailSlowLCP);
}
TESTCASE("TestLCPFSErr", "Test LCP FS Error handling") {
  INITIALIZER(runLoadTable);
  STEP(runPkUpdateUntilStopped);
  STEP(runTestLcpFsErr);
}
TESTCASE("TestLCPFSErrScanActive",
         "Check that an LCP data file write error while the scan is"
         " active is reported as the real file system error") {
  TC_PROPERTY("LCPFSErrFirstCase", Uint32(NdbFsErrScanActive));
  TC_PROPERTY("LCPFSErrLastCase", Uint32(NdbFsErrScanActive));
  INITIALIZER(runLoadTable500k);
  STEP(runPkUpdateUntilStopped);
  STEP(runTestLcpFsErr);
}
TESTCASE("TestLCPFSErrAfterScan",
         "Check that an LCP data file write error after the fragment"
         " scan completed is reported as the real file system error") {
  TC_PROPERTY("LCPFSErrFirstCase", Uint32(NdbFsErrAfterScan));
  TC_PROPERTY("LCPFSErrLastCase", Uint32(NdbFsErrAfterScan));
  INITIALIZER(runLoadTable);
  STEP(runPkUpdateUntilStopped);
  STEP(runTestLcpFsErr);
}
TESTCASE("ForceStopAndRestart", "Test restart and stop -with force flag") {
  STEP(runForceStopAndRestart);
}
TESTCASE("ClusterSplitLatency",
         "Test behaviour of 2-replica cluster with latency between halves") {
  TC_PROPERTY("DynamicOrder", Uint32(9));
  INITIALIZER(runRestartToDynamicOrder);
  INITIALIZER(analyseDynamicOrder);
  INITIALIZER(runSplitLatency25PctFail);
}
TESTCASE("GCPStopFalsePositive",
         "Test node failures is not misdiagnosed as GCP stop") {
  INITIALIZER(runIsolateMaster);
}
TESTCASE("LCPTakeOver", "") {
  INITIALIZER(runCheckAllNodesStarted);
  INITIALIZER(runLoadTable);
  STEP(runLCPTakeOver);
  STEP(runPkUpdateUntilStopped);
  STEP(runScanUpdateUntilStopped);
}
TESTCASE("Bug16007980", "") { INITIALIZER(runBug16007980); }
TESTCASE("LCPScanFragWatchdog", "Test LCP scan watchdog") {
  INITIALIZER(runLoadTable);
  STEP(runPkUpdateUntilStopped);
  STEP(runTestScanFragWatchdog);
}
TESTCASE("LCPScanFragWatchdogDisable", "Test disabling LCP scan watchdog") {
  STEP(runTestScanFragWatchdogDisable);
}
TESTCASE("LCPScanFragWatchdogIsolation",
         "Test LCP scan watchdog resulting in isolation") {
  TC_PROPERTY("WatchdogKillFail", Uint32(1));
  INITIALIZER(runLoadTable);
  STEP(runPkUpdateUntilStopped);
  STEP(runTestScanFragWatchdog);
}
TESTCASE("Bug16834416", "") { INITIALIZER(runBug16834416); }
TESTCASE("NR_Disk_data_undo_log_local_lcp",
         "Test node restart when running out of UNDO log to perform"
         " local LCP") {
  INITIALIZER(runLoadTable);
  STEP(runPkUpdateUntilStopped);
  STEP(runDelayedNodeFail);
}
TESTCASE("NodeFailGCPOpen",
         "Test behaviour of code to keep GCP open for node failure "
         " handling") {
  INITIALIZER(runLoadTable);
  STEP(runPkUpdateUntilStopped);
  STEP(runNodeFailGCPOpen);
  FINALIZER(runClearTable);
}
TESTCASE("Bug16766493", "") { INITIALIZER(runBug16766493); }
TESTCASE("multiTCtakeover", "") {
  INITIALIZER(run_multiTCtakeover);
  STEP(runLargeTransactions);
  STEP(runManyTransactions);
  FINALIZER(runClearTable);
}
TESTCASE("Bug16895311",
         "Test NR with long UTF8 PK.\n"
         "Give any tablename as argument (T1)") {
  INITIALIZER(runBug16895311_create);
  INITIALIZER(runBug16895311_load);
  STEP(runBug16895311_update);
  STEP(runRestarter);
  FINALIZER(runBug16895311_drop);
}
TESTCASE("Bug18044717",
         "Test LCP state change from LCP_INIT_TABLES "
         "to LCP_STATUS_IDLE during node restart") {
  INITIALIZER(runBug18044717);
}
TESTCASE("DeleteRestart",
         "Check that create big table and delete rows followed by "
         "node restart does not leak memory") {
  INITIALIZER(runDeleteRestart);
}
TESTCASE("GcpStop", "Check various Gcp stop scenarios") {
  INITIALIZER(runCreateEvent);
  STEP(runGcpStop);
  FINALIZER(cleanupGcpStopTest);
  FINALIZER(runDropEvent);
}
TESTCASE("GcpStopIsolation",
         "Check various Gcp stop scenarios where isolation is "
         "required to recover.") {
  TC_PROPERTY("GcpStopIsolation", Uint32(1));
  INITIALIZER(runCreateEvent);
  STEP(runGcpStop);
  FINALIZER(cleanupGcpStopTest);
  FINALIZER(runDropEvent);
}
TESTCASE("LCPLMBLeak", "Check for Long message buffer leaks during LCP");
{
  INITIALIZER(createManyTables);
  INITIALIZER(snapshotLMBUsage);
  STEP(runLCP);
  STEP(waitAndCheckLMBUsage);
  FINALIZER(dropManyTables);
}
TESTCASE("MultiCrashTest",
         "Check that we survive and die after node crashes as expected") {
  INITIALIZER(runLoadTable);
  STEP(runMultiCrashTest);
  FINALIZER(runClearTable);
}
TESTCASE("LCP_with_many_parts", "Ensure that LCP has many parts") {
  TC_PROPERTY("DropTable", (Uint32)0);
  INITIALIZER(run_PLCP_many_parts);
}
TESTCASE("LCP_with_many_parts_drop_table", "Ensure that LCP has many parts") {
  TC_PROPERTY("DropTable", (Uint32)1);
  INITIALIZER(run_PLCP_many_parts);
}
TESTCASE("LcpScannedBitChurn",
         "Delete-all + re-insert churn on a small table while LCPs run"
         " back to back. Regression stress for leaked LCP_SCANNED_BIT in"
         " the DBTUP page map (error 2341 at the Backup.cpp row count"
         " check).") {
  TC_PROPERTY("ChurnRows", (Uint32)12);
  TC_PROPERTY("LcpDelayMs", (Uint32)200);
  STEP(runLcpScannedBitChurn);
  STEP(runLcpScannedBitLcps);
  FINALIZER(runLcpScannedBitFinish);
  FINALIZER(runClearTable);
}
TESTCASE("LcpScannedBitChurnPreScan",
         "As LcpScannedBitChurn with error insert 10063 delaying the"
         " start of each LCP scan of the test table by 1000ms, so churn"
         " cycles land in the window where the TUP scan is started but"
         " has not yet swept any page.") {
  TC_PROPERTY("ChurnRows", (Uint32)12);
  TC_PROPERTY("LcpErrorInsert", (Uint32)10063);
  TC_PROPERTY("LcpDelayMs", (Uint32)500);
  INITIALIZER(runLcpScannedBitErrorInsert);
  STEP(runLcpScannedBitChurn);
  STEP(runLcpScannedBitLcps);
  FINALIZER(runLcpScannedBitFinish);
  FINALIZER(runClearTable);
}
TESTCASE("LcpScannedBitChurnMidScan",
         "As LcpScannedBitChurn with error insert 10042 delaying each"
         " LCP scan batch of the test table by 10ms and enough rows for"
         " the scan to span many batches, so churn cycles land in"
         " mid-scan real-time break windows.") {
  TC_PROPERTY("ChurnRows", (Uint32)3000);
  TC_PROPERTY("LcpErrorInsert", (Uint32)10042);
  TC_PROPERTY("LcpDelayMs", (Uint32)500);
  INITIALIZER(runLcpScannedBitErrorInsert);
  STEP(runLcpScannedBitChurn);
  STEP(runLcpScannedBitLcps);
  FINALIZER(runLcpScannedBitFinish);
  FINALIZER(runClearTable);
}
TESTCASE("PLCP_R1", "Node restart while deleting rows") {
  TC_PROPERTY("Initial", (Uint32)0);
  TC_PROPERTY("WaitStart", (Uint32)0);
  INITIALIZER(run_PLCP_I1);
}
TESTCASE("PLCP_RW1", "Node restart while deleting rows") {
  TC_PROPERTY("Initial", (Uint32)0);
  TC_PROPERTY("WaitStart", (Uint32)1);
  INITIALIZER(run_PLCP_I1);
}
TESTCASE("PLCP_IW1", "Node restart while deleting rows") {
  TC_PROPERTY("Initial", (Uint32)1);
  TC_PROPERTY("WaitStart", (Uint32)1);
  INITIALIZER(run_PLCP_I1);
}
TESTCASE("PLCP_I1", "Initial node restart while deleting rows") {
  TC_PROPERTY("Initial", (Uint32)1);
  TC_PROPERTY("WaitStart", (Uint32)0);
  INITIALIZER(run_PLCP_I1);
}
TESTCASE("PLCP_I2", "Initial node restart while deleting rows") {
  INITIALIZER(run_PLCP_I2);
}
TESTCASE("ArbitrationWithApiNodeFailure",
         "Check that arbitration do not fail with non arbitrator api node "
         "failure.");
{ STEP(runArbitrationWithApiNodeFailure); }
TESTCASE("RestoreOlderLCP",
         "Check if older LCP is restored when latest LCP is not recoverable");
{
  TC_PROPERTY("LCP", (Uint32)0);
  INITIALIZER(runLCPandRecordId);
  INITIALIZER(runLoadTable);
  INITIALIZER(runLCPandRecordId);
  STEP(runRestartandCheckLCPRestored);
  FINALIZER(runScanReadVerify);
  FINALIZER(runClearTable);
}
TESTCASE("StartDuringNodeRestart",
         "Test Start of a node during a Restart when Stop is skipped/ "
         "not completed in time.");
{ STEP(runTestStartNode); }
TESTCASE("MultiSocketRestart",
         "Test failures in setup phase of multi sockets for multi failures");
{ STEP(run_test_multi_socket); }
TESTCASE("NodeFailLcpStall",
         "Check that node failure does not result in LCP stall") {
  TC_PROPERTY("NumTables", Uint32(100));
  INITIALIZER(createManyTables);
  STEP(runNodeFailLcpStall);
  FINALIZER(dropManyTables);
}
TESTCASE("PostponeRecalculateGCPCommitLag",
         "check that a slow TC takeover does not result in "
         "another GCP failure in a shorter period") {
  TC_PROPERTY("NumConfigVars", Uint32(3));
  TC_PROPERTY("ConfigVarId1", Uint32(CFG_DB_MICRO_GCP_TIMEOUT));
  TC_PROPERTY("ConfigValue1", Uint32(1000));
  TC_PROPERTY("ConfigVarId2", Uint32(CFG_DB_HEARTBEAT_INTERVAL));
  TC_PROPERTY("ConfigValue2", Uint32(5000));
  TC_PROPERTY("ConfigVarId3", Uint32(CFG_DB_LCP_SCAN_WATCHDOG_LIMIT));
  // 10000 sec - long enough not to expire before GCP max lags expire
  TC_PROPERTY("ConfigValue3", Uint32(10000));

  INITIALIZER(runChangeDataNodeConfig);
  INITIALIZER(runLoadTable);
  STEP(runPkUpdateUntilStopped);
  STEP(runPauseGcpCommitUntilNodeFailure);
  FINALIZER(runChangeDataNodeConfig);
}
TESTCASE("SumaHandover3rpl",
         "Test Suma handover with multiple GCIs and more than 2 replicas") {
  INITIALIZER(run_suma_handover_test);
}
TESTCASE("SumaHandoverNF",
         "Test Suma handover with multiple GCIs and more than 2 replicas") {
  INITIALIZER(run_suma_handover_with_node_failure);
}
TESTCASE("InplaceCharPkChangeCS",
         "Check that pk changes which are binary different, but "
         "collation-compare the same, are ok during restarts") {
  TC_PROPERTY("CSCharset", Uint32(1));
  TC_PROPERTY("NumDataColumns", Uint32(10));
  TC_PROPERTY("NrKeyDebug", Uint32(1));
  INITIALIZER(runNrKeyDebugOn);
  INITIALIZER(runCreateCharKeyTable);
  INITIALIZER(runLoadCharKeyTable);
  INITIALIZER(runErrorInsertSlowCopyFrag);
  STEP(runChangePkCharKeyTable);
  STEP(runRestarter);
  FINALIZER(runClearErrorInsert);
  FINALIZER(runNrKeyDebugOff);
  FINALIZER(runDropCharKeyTable);
}
TESTCASE("InplaceCharPkChangeCI",
         "Check that pk changes which are binary different, but "
         "collation-compare the same, are ok during restarts") {
  TC_PROPERTY("CSCharset", Uint32(0));
  TC_PROPERTY("NumDataColumns", Uint32(10));
  TC_PROPERTY("NrKeyDebug", Uint32(1));
  INITIALIZER(runNrKeyDebugOn);
  INITIALIZER(runCreateCharKeyTable);
  INITIALIZER(runLoadCharKeyTable);
  INITIALIZER(runErrorInsertSlowCopyFrag);
  STEP(runChangePkCharKeyTable);
  STEP(runRestarter);
  FINALIZER(runClearErrorInsert);
  FINALIZER(runNrKeyDebugOff);
  FINALIZER(runDropCharKeyTable);
}
TESTCASE("InplaceCharPkChangeCISlowCopy",
         "As InplaceCharPkChangeCI, but each restarted node gets error "
         "insert 5106 again, so that every fragment copy stays slow. "
         "InplaceCharPkChangeCI sets it once, so the copies get fast as "
         "the copying nodes restart") {
  TC_PROPERTY("CSCharset", Uint32(0));
  TC_PROPERTY("NumDataColumns", Uint32(10));
  TC_PROPERTY("NrKeyDebug", Uint32(1));
  TC_PROPERTY("RestartErrorInsert", Uint32(5106));
  INITIALIZER(runNrKeyDebugOn);
  INITIALIZER(runCreateCharKeyTable);
  INITIALIZER(runLoadCharKeyTable);
  INITIALIZER(runErrorInsertSlowCopyFrag);
  STEP(runChangePkCharKeyTable);
  STEP(runRestarter);
  FINALIZER(runClearErrorInsert);
  FINALIZER(runNrKeyDebugOff);
  FINALIZER(runDropCharKeyTable);
}
TESTCASE("ChainSwitchDoubleUpdate",
         "Each transaction updates the same rows twice in one batch while "
         "the data nodes restart one at a time with slow fragment copies. "
         "Afterwards all replicas must agree, and the primary replicas "
         "must be balanced again") {
  TC_PROPERTY("RestartErrorInsert", Uint32(5106));
  INITIALIZER(runCreateReadBackupTable);
  INITIALIZER(runLoadTable);
  INITIALIZER(runErrorInsertSlowCopyFrag);
  STEPS(runPkDoubleUpdateUntilStopped, 4);
  STEP(runRestarter);
  FINALIZER(runClearErrorInsert);
  FINALIZER(runCheckTablePrimaries);
  FINALIZER(runVerifyTableReplicas);
  FINALIZER(runScanReadVerify);
  FINALIZER(runClearTable);
}
TESTCASE("SameRowWriteWait",
         "Batches write the same rows two or three times (update/update, "
         "delete/insert, insert/update/delete) with error insert 8321, which "
         "makes every later write of a row wait in DBTC until the earlier one "
         "has completed, as after a change of the replica chain. The results "
         "must be those of the batch executed in order, the waits must show "
         "in SAME_ROW_WAITS of ndbinfo.counters, and all replicas must "
         "agree") {
  TC_PROPERTY("TcErrorInsert", Uint32(8321));
  TC_PROPERTY("TcCounter", Uint32(32));
  INITIALIZER(runCreateReadBackupTable);
  INITIALIZER(runLoadTable);
  STEP(runSameRowBatches);
  FINALIZER(runClearErrorInsert);
  FINALIZER(runVerifyTableReplicas);
  FINALIZER(runScanReadVerify);
  FINALIZER(runClearTable);
}
TESTCASE("ParallelOperationLimit",
         "As SameRowWriteWait, with error insert 8322, which limits the "
         "operations of a transaction in flight to 4, so the rest of each "
         "batch waits in DBTC (PARALLEL_OP_WAITS of ndbinfo.counters)") {
  TC_PROPERTY("TcErrorInsert", Uint32(8322));
  TC_PROPERTY("TcCounter", Uint32(33));
  INITIALIZER(runCreateReadBackupTable);
  INITIALIZER(runLoadTable);
  STEP(runSameRowBatches);
  FINALIZER(runClearErrorInsert);
  FINALIZER(runVerifyTableReplicas);
  FINALIZER(runScanReadVerify);
  FINALIZER(runClearTable);
}
TESTCASE("WaitingOperationAbort",
         "With at most 4 operations of a transaction in flight (error insert "
         "8322), transactions are aborted while operations wait in DBTC: by "
         "the deadlock timeout of updates that wait for row locks (266), and "
         "by an error of the first operation with AbortOnError (630). With "
         "IgnoreError the waiting operations go on after the error") {
  INITIALIZER(runCreateReadBackupTable);
  INITIALIZER(runLoadTable);
  STEP(runWaitingOperationAbort);
  FINALIZER(runClearErrorInsert);
  FINALIZER(runVerifyTableReplicas);
  FINALIZER(runScanReadVerify);
  FINALIZER(runClearTable);
}
TESTCASE("ChangeNumLDMsNR", "Change the number of LDMs in a NR") {
  INITIALIZER(runLoadTable);
  STEP(runPkUpdateUntilStopped);
  STEP(runChangeNumLDMsNR);
  FINALIZER(runClearTable);
}
TESTCASE("ChangeNumLogPartsINR", "Change the number of Log parts in an INR") {
  INITIALIZER(runLoadTable);
  STEP(runPkUpdateUntilStopped);
  STEP(runChangeNumLogPartsINR);
  FINALIZER(runClearTable);
}
TESTCASE("WatchdogSlowShutdown",
         "Watchdog reacts to slow exec thread shutdown") {
  INITIALIZER(runWatchdogSlowShutdown);
  FINALIZER(runWatchdogSlowShutdownCleanup);
}
TESTCASE(
    "ApiDetectNoFirstHeartbeat",
    "Check that data nodes are notified of API node disconnection "
    "when communication is available one-way (from API node to data node)."
    "Includes the case where the link from data node to API node was broken"
    "before the first API_REGCONF arrived to API node");
{ STEP(runApiDetectNoFirstHeartbeat); }
TESTCASE("CheckGcpStopTimerDistributed",
         "Check that the lack of Gcp cordinator recalculating "
         "and distributing gcp_stop_timer does not result in "
         "an LCP failure in participants") {
  TC_PROPERTY("NumConfigVars", Uint32(2));
  TC_PROPERTY("ConfigVarId1", Uint32(CFG_DB_MICRO_GCP_TIMEOUT));
  // Set to a nonzero value to force GCP cordinator to recalculate
  // gcp_stop_timer.
  TC_PROPERTY("ConfigValue1", Uint32(120000));

  const Uint32 MaxLcpSeconds = 30;

  TC_PROPERTY("ConfigVarId2", Uint32(CFG_DB_LCP_SCAN_WATCHDOG_LIMIT));
  // Reduce default LCP watchdog max limit from 60 sec
  // to reduce the test run time.
  TC_PROPERTY("ConfigValue2", MaxLcpSeconds);

  TC_PROPERTY("MaxLcpLag", MaxLcpSeconds);

  INITIALIZER(runChangeDataNodeConfig);
  INITIALIZER(runLoadTable);
  STEP(runPkUpdateUntilStopped);
  STEP(runDelayGCP_SAVEREQ);
  FINALIZER(runChangeDataNodeConfig);
}
TESTCASE("TransStallTimeout", "") {
  INITIALIZER(runLoadTable);
  STEP(runTestStallTimeout);
  FINALIZER(runClearTable);
}
TESTCASE("TransStallTimeoutNF", "") {
  INITIALIZER(runLoadTable);
  STEP(runTestStallTimeoutAndNF);
  FINALIZER(runClearTable);
}
TESTCASE("TransientStatesNF",
         "Test node failure handling with transactions in transient states") {
  INITIALIZER(runLoadTable);
  STEPS(runLargeLockingReads, 5);
  STEP(runRestartsWithSlowCommitComplete);
  FINALIZER(runClearTable);
}
TESTCASE("multi_apifail", "Multiple concurrent api failures") {
  /* Multiple extra API connections
   * Multiple threads using main connection + extra connections
   * (Sub)sets of extra Api connections disconnected
   * Gives coverage of API failure + reconnect handling
   */
  INITIALIZER(runLoadTable);
  TC_PROPERTY("ExtraConnections", 3);
  TC_PROPERTY("ConnectionFailIterations", 10);
  TC_PROPERTY("ConnectionFailDelaySecs", 10);
  INITIALIZER(runSetupExtraConnections);
  STEPS(runMixedLoadExtra, 10);
  STEP(runFailExtraConnections);
  FINALIZER(runClearExtraConnections);
  FINALIZER(runClearTable);
}
TESTCASE("timeout_apifail", "Timeout handling api failure") {
  /* Single extra API connection
   * Multiple threads using main connection + extra connection
   * Reduced QMGR API failure handling timeout to reduce test runtime
   * TC failure handling stalled
   * API is disconnected, TC API failure handling stalls
   * Gives coverage of API failure handling timeout escalation
   */
  INITIALIZER(runLoadTable);
  TC_PROPERTY("ExtraConnections", 1);
  TC_PROPERTY("ConnectionFailIterations", 1);
  TC_PROPERTY("ConnectionFailDelaySecs", 10);
  TC_PROPERTY("ConnectionFailWaitReconnect",
              1);                       // Wait for connection to fully recover
  TC_PROPERTY("DumpSetup", "909 20");   // Reduce Api Failure timeout
  TC_PROPERTY("DumpClear", "909 0");    // Restore to default (no limit)
  TC_PROPERTY("ErrorInjections",
              "961, 8125");  // Stall failure handling, soft crash
  TC_PROPERTY("ErrorInjectionNode", ~Uint32(0));  // Choose one
  INITIALIZER(runSetupExtraConnections);
  INITIALIZER(runDumpSetup);
  INITIALIZER(runSetupErrorInjections);
  STEPS(runMixedLoadExtra, 10);
  STEP(runFailExtraConnections);
  FINALIZER(runDumpClear);
  FINALIZER(runClearErrorInjections);
  FINALIZER(runClearExtraConnections);
  FINALIZER(runClearTable);
}
TESTCASE("JoinAggNodeRestart",
         "Test join aggregation node failure handling during "
         "SETUP_REQ, COMPLETE_REQ, and RELEASE_REQ phases") {
  INITIALIZER(runLoadTable);
  STEP(runJoinAggNodeRestart);
  FINALIZER(runClearTable);
}
TESTCASE("JoinAggErrorInsert",
         "Test join aggregation error insert paths "
         "(SETUP_REF and COMPLETE_REF)") {
  INITIALIZER(runLoadTable);
  STEP(runJoinAggErrorInsert);
  FINALIZER(runClearTable);
}
TESTCASE("CteSetupAlreadyFailedNode",
         "F-12: SETUP to an already-failed node must fail and close "
         "within 30 seconds, with clean pools before the victim restarts") {
  INITIALIZER(runCteNfCreateTables);
  STEP(runCteSetupFailedNode);
  STEP(runCteSetupFailedNodeWatchdog);
  FINALIZER(runCteNfDropTables);
}
TESTCASE("CteCloseOwedByFailedNode",
         "RONDB-1120 NF-1: the API closes a CTE scan while error insert "
         "17533 makes the victim's DBSPJ workers swallow it; killing the "
         "victim must complete the close through DBTC's CLOSING_SCAN "
         "recheck (c7faa193ac2) and leave no join-agg record behind") {
  INITIALIZER(runCteNfCreateTables);
  STEP(runCteCloseOwedQuery);
  STEP(runCteCloseOwedKiller);
  FINALIZER(runCteNfDropTables);
}
TESTCASE("CtePeerDiesDuringRedistribute",
         "RONDB-1120 NF-2: error insert 5140 holds redistribute requests "
         "needing a CONF at a CTE peer so their senders wait for its CONF; "
         "killing the peer must fail the survivors' states through the "
         "identity sweep, answer DBTC's COMPLETE exactly once "
         "(55e99285ebb) and fail the query, leaving no record behind") {
  /* Enough distinct groups to require a flow-control CONF. */
  TC_PROPERTY("CteNfGroups", CTE_NF_ROWS);
  INITIALIZER(runCteNfCreateTables);
  STEP(runCtePeerRedistQuery);
  STEP(runCtePeerRedistKiller);
  FINALIZER(runCteNfDropTables);
}
TESTCASE("CteLookupTargetDies",
         "RONDB-1120 NF-3: error insert 5141 holds every CTE lookup at a "
         "peer so the DBSPJ workers on the other nodes keep probes "
         "outstanding to it; killing the peer must drain those counts "
         "(6c7fa88dcaa) and fail the query with a node-failure error, "
         "leaving no record behind") {
  INITIALIZER(runCteNfCreateTables);
  STEP(runCteLookupTargetQuery);
  STEP(runCteLookupTargetKiller);
  FINALIZER(runCteNfDropTables);
}
TESTCASE("CteScanSourceDiesMidBatch",
         "RONDB-1120 NF-4: error insert 5142 lets a CTE scan source send a "
         "batch's rows but swallows the CONF to remote DBSPJ workers; "
         "killing the source must retire its slot in the workers "
         "(f718b5be5d6), fail the query with a node-failure error and "
         "leave the iterator pools clean. Skips when no owner outside "
         "its routing fragment's replica set can be selected") {
  INITIALIZER(runCteNfCreateTables);
  STEP(runCteScanSourceQuery);
  STEP(runCteScanSourceKiller);
  FINALIZER(runCteNfDropTables);
}
TESTCASE("CteRequesterDiesPausedScan",
         "RONDB-1120 NF-5: the API holds a scanCte query after its first "
         "row; source marker 5143 identifies a paused remote scan and its "
         "requester. Killing that requester must release the iterator "
         "records on the source (c3ce0732890) and leave the pools clean. "
         "Skips when no safe remote requester can be selected") {
  /* More groups per node than one CTE scan batch, so scans pause. */
  TC_PROPERTY("CteNfGroups", CTE_NF_ROWS);
  INITIALIZER(runCteNfCreateTables);
  STEP(runCteRequesterPausedScan);
  FINALIZER(runCteNfDropTables);
}
TESTCASE("CteRequesterDiesAggFeed",
         "RONDB-1120 NF-6: error insert 5144 holds a source's aggregation "
         "feed of a CTE scan and names its remote requester; killing the "
         "requester must end the feed on ZNODE_DOWN without a REF, release "
         "its record and not stall node-failure completion (c3ce0732890). "
         "Skips when no isolated source exists on this topology") {
  INITIALIZER(runCteNfCreateTables);
  STEP(runCteRequesterFeedQuery);
  STEP(runCteRequesterFeedKiller);
  FINALIZER(runCteNfDropTables);
}
TESTCASE("CteCoordinatorDiesAggFeed",
         "RONDB-1120 NF-7: error insert 5144 holds a source's aggregation "
         "feed of a CTE scan; killing the coordinator must make the feed "
         "REF its live requester, reclaim the query's states (c13a662bc93) "
         "and fail the query with a node-failure error. Skips when no "
         "isolated source exists for any coordinator on this topology") {
  INITIALIZER(runCteNfCreateTables);
  STEP(runCteCoordinatorFeedQuery);
  STEP(runCteCoordinatorFeedKiller);
  FINALIZER(runCteNfDropTables);
}
TESTCASE("CteCoordinatorDiesReady",
         "RONDB-1120 NF-8: error insert 5141 on a peer holds every CTE "
         "probe so the query sits on READY states; killing the coordinator "
         "must make every proxy reclaim the query's states (ae810a9dc73) "
         "and fail the query with a node-failure error, leaving no record "
         "behind") {
  INITIALIZER(runCteNfCreateTables);
  STEP(runCteCoordinatorReadyQuery);
  STEP(runCteCoordinatorReadyKiller);
  FINALIZER(runCteNfDropTables);
}
TESTCASE("CteCoordinatorDiesPausedRedist",
         "RONDB-1120 NF-9: error insert 5140 on a peer holds redistribute "
         "requests needing a CONF so their senders pause on its CONF; "
         "killing the coordinator must mark and reclaim the paused states "
         "(0f983279eb6) and fail the query with a node-failure error, "
         "leaving no record behind") {
  /* Enough distinct groups to require a flow-control CONF. */
  TC_PROPERTY("CteNfGroups", CTE_NF_ROWS);
  INITIALIZER(runCteNfCreateTables);
  STEP(runCteCoordinatorRedistQuery);
  STEP(runCteCoordinatorRedistKiller);
  FINALIZER(runCteNfDropTables);
}
TESTCASE("CoordinatorDiesReleaseInFlight",
         "RONDB-1120 NF-10: error insert 5146 holds teardown on a peer; "
         "kill the coordinator after the hold event and require reclaim "
         "to skip that same key (b30c78c0be0), then clear the hold, restart "
         "the coordinator and verify no record remains") {
  INITIALIZER(runCteNfCreateTables);
  STEP(runCteCoordinatorReleaseQuery);
  STEP(runCteCoordinatorReleaseKiller);
  FINALIZER(runCteNfDropTables);
}
TESTCASE("CteRequesterDiesParked",
         "RONDB-1120 NF-11: error insert 5145 on a peer holds the SETUP and "
         "the park sweeper so remote CTE feeds stay parked; killing a parked "
         "requester must let the sweeper REF it harmlessly, abort the rest "
         "and clean the placeholder (2363 clean)") {
  INITIALIZER(runCteNfCreateTables);
  STEP(runCteRequesterParkedQuery);
  STEP(runCteRequesterParkedKiller);
  FINALIZER(runCteNfDropTables);
}
TESTCASE("CteCoordinatorDiesParked",
         "RONDB-1120 NF-12: error insert 5145 on a peer holds the SETUP and "
         "the park sweeper so CTE feeds stay parked; killing the coordinator "
         "must reject the late SETUP before state allocation and leave "
         "the identity and state pools clean after parked-request cleanup") {
  INITIALIZER(runCteNfCreateTables);
  STEP(runCteCoordinatorParkedQuery);
  STEP(runCteCoordinatorParkedKiller);
  FINALIZER(runCteNfDropTables);
}
TESTCASE("CteCoordinatorDiesParkedReplay",
         "RONDB-1120 PK-8: error insert 5150 on a peer lets the SETUP "
         "succeed once a NULL_ROW has parked, then holds the replay of the "
         "parked consumers; killing the coordinator must make the replays "
         "hit the failed-coordinator guards (5efa38683b1) and leave the "
         "state, identity and park pools clean") {
  INITIALIZER(runCteNfCreateTables);
  STEP(runCteCoordinatorParkedReplayQuery);
  STEP(runCteCoordinatorParkedReplayKiller);
  FINALIZER(runCteNfDropTables);
}
TESTCASE("CteCoordinatorDiesParkedScanReplay",
         "RONDB-1124 bug 8 PK-8b: error insert 5161 on a peer lets the "
         "SETUP succeed once a SCAN_FRAGREQ has parked, then holds the "
         "replay of the parked consumers; killing the coordinator must make "
         "the SCAN_FRAGREQ replay hit the coordinator guard on the host "
         "record's ZNODE_DOWN alone (SCAN_FRAGREF 286) and leave the state, "
         "identity and park pools clean") {
  INITIALIZER(runCteNfCreateTablesPkIndex);
  STEP(runCteCoordinatorParkedScanReplayQuery);
  STEP(runCteCoordinatorParkedScanReplayKiller);
  FINALIZER(runCteNfDropTables);
}
TESTCASE("CteCoordinatorDiesWaitingScan",
         "RONDB-1121 NF-13: the API holds a CTE query after its first row "
         "while every DBSPJ worker waits for SCAN_NEXTREQ; killing the "
         "coordinator must make the survivors release those requests "
         "(no RS_ABORTED tombstone: DUMP 2650 clean) and leave no "
         "join-agg record behind") {
  INITIALIZER(runCteNfCreateTables);
  STEP(runCteCoordinatorWaitingScan);
  FINALIZER(runCteNfDropTables);
}
TESTCASE("JoinAggCoordinatorDiesAtOwner",
         "RONDB-1121 NF-14: error insert 5154 holds a main aggregation's "
         "merge at its owner LDM and ignores m_connected; killing the "
         "coordinator must stop the merge on the owner's ZNODE_DOWN so the "
         "proxy reclaims the state, leaving no join-agg record behind") {
  INITIALIZER(runLoadTable);
  STEP(runJoinAggOwnerQuery);
  STEP(runJoinAggOwnerKiller);
  FINALIZER(runClearTable);
}
TESTCASE("NodeFailLeakDuringNodeStart",
         "Check that a node that dies while starting can re-allocate its "
         "node id even when a node that owed an NF_COMPLETEREP for its "
         "death dies before reporting it "
         "(m_NF_COMPLETE_REP leak, node id refused with error 1703)") {
  INITIALIZER(runNodeFailLeakDuringNodeStart);
}
TESTCASE("FailRepBeforeJoin",
         "Check that a starting node that receives FAIL_REP before it has "
         "joined the cluster dies with the graceful error 2308 instead of "
         "the 2341 ndbrequire") {
  INITIALIZER(runFailRepBeforeJoin);
}
TESTCASE("TcTakeOverConfDuplicate",
         "The TC take over master fails right after broadcasting "
         "TAKE_OVERTCCONF and the next master missed the broadcast: the "
         "redone take over broadcasts a duplicate TAKE_OVERTCCONF that "
         "the other survivors must drop instead of crashing") {
  TC_PROPERTY("VictimIsNextMaster", 1);
  INITIALIZER(runTcTakeOverConfPartialBroadcast);
}
TESTCASE("TcTakeOverConfLost",
         "The TC take over master fails right after broadcasting "
         "TAKE_OVERTCCONF and a non-master survivor missed the broadcast: "
         "the new master must re-announce the completed take over at "
         "master take over so the survivor is unblocked") {
  TC_PROPERTY("VictimIsNextMaster", Uint32(0));
  INITIALIZER(runTcTakeOverConfPartialBroadcast);
}
TESTCASE("LcpStartParticipantFail",
         "The master fails and the new master starts its first LCP; a "
         "participant of that LCP fails while the new master is still "
         "waiting for its START_LCP_CONF. The master must not start "
         "fragment checkpoints on the surviving nodes before the LCP start "
         "handshake has completed, otherwise it crashes on entering the "
         "LCP round") {
  TC_PROPERTY("FreshMaster", 1);
  INITIALIZER(runLcpStartParticipantFail);
}
TESTCASE("LcpStartParticipantFailSettledMaster",
         "An LCP participant fails while a master that has already run an "
         "LCP round is still waiting for its START_LCP_CONF. The master "
         "must survive and complete the LCP") {
  TC_PROPERTY("FreshMaster", Uint32(0));
  INITIALIZER(runLcpStartParticipantFail);
}
TESTCASE("PreparedUpdatesNF",
         "Test node failure handling with prepared transactions with updates") {
  INITIALIZER(runLoadTable);
  STEPS(runPrepareUpdatesTransaction, 3);
  STEP(runSlowCompleteNF);
  FINALIZER(runClearTable);
}
TESTCASE("RestartBarrierWaitRelease",
         "Verify that a node restart parks at the restart barrier in start "
         "phase 110 while another node is restarting, and that all parked "
         "nodes complete together when the last one has recovered "
         "(RONDB-1096)") {
  INITIALIZER(runRestartBarrierWaitRelease);
}
TESTCASE("RestartBarrierSelfRelease",
         "Verify that parked nodes release themselves through the local "
         "release evaluation when the master never sends a Grant, the "
         "release path under an old-version master in a rolling upgrade "
         "(RONDB-1096)") {
  INITIALIZER(runRestartBarrierSelfRelease);
}
TESTCASE("RestartBarrierRepeatedWaves",
         "Verify that consecutive restart barrier waves reset their "
         "membership state and NodeRestartLock queue before the same "
         "nodes restart again with their roles reversed "
         "(RONDB-1096)") {
  INITIALIZER(runRestartBarrierRepeatedWaves);
}
TESTCASE("RestartBarrierStarterFail",
         "Verify that the failure of a restarting node releases the restart "
         "barrier so that parked nodes complete (RONDB-1096)") {
  INITIALIZER(runRestartBarrierStarterFail);
}
TESTCASE("RestartBarrierStartedNodeFail",
         "Verify that a node parked at the restart barrier survives the "
         "crash of a started node, keeps its node group alive and completes "
         "its start (RONDB-1096)") {
  INITIALIZER(runRestartBarrierStartedNodeFail);
}
TESTCASE("RestartBarrierMasterFail",
         "Verify that a node parked at the restart barrier survives a "
         "master failure and that the barrier state survives the master "
         "takeover (RONDB-1096)") {
  INITIALIZER(runRestartBarrierMasterFail);
}
TESTCASE("RestartBarrierMasterFailDictLock",
         "Verify that NodeRestartLock is reconstructed when its parked "
         "holder takes over as master, continues to block schema "
         "transactions and is released when restart completes "
         "(RONDB-1096)") {
  INITIALIZER(runRestartBarrierMasterFailDictLock);
}
TESTCASE("RestartBarrierMasterFailRemoteDictLock",
         "Verify that a parked node re-registers NodeRestartLock with "
         "a different started node taking over as DICT master, and "
         "that schema transactions remain blocked until restart "
         "completion (RONDB-1096)") {
  INITIALIZER(runRestartBarrierMasterFailRemoteDictLock);
}
TESTCASE("RestartBarrierTimeout",
         "Verify that RestartBarrierTimeout releases a parked node on its "
         "own (fail open) although another node is still restarting "
         "(RONDB-1096)") {
  INITIALIZER(runRestartBarrierTimeout);
}
TESTCASE("RestartBarrierServeWhileParked",
         "Verify that a node parked at the restart barrier serves "
         "transactions as TC while still reporting starting to the MGM "
         "server (RONDB-1096)") {
  INITIALIZER(runLoadTable);
  INITIALIZER(runRestartBarrierServeWhileParked);
  FINALIZER(runClearTable);
}
TESTCASE("TcTakeoverReopenOlderGciBehindNewerGci",
         "TC takeover rolls forward old GCI X while newer GCI Y is still "
         "open on the master TC") {
  INITIALIZER(runLoadTable);
  STEP(runTcTakeoverReopenOlderGciBehindNewerGci);
}
TESTCASE("GCPSaveAndFileChange",
         "Check resilience of GCP_SAVE mechanism wrt redo log file changes") {
  INITIALIZER(runLoadTable);
  STEP(runGciWatcher);
  STEPS(runPkUpdatesUntilStopRequested, 20);
  STEP(runGCPSaveAndFileChange);
  FINALIZER(runClearTable);
}
TESTCASE("CrashInNodeRestartAfterGcpSave",
         "Check that a node can restart when it has crashed after a "
         "GCP_SAVE, before it wrote its sysfile, and then crashed again in "
         "the node restart, before its first local LCP") {
  INITIALIZER(runLoadTable);
  INITIALIZER(runCrashInNodeRestartAfterGcpSave);
  FINALIZER(runClearTable);
}
NDBT_TESTSUITE_END(testNodeRestart)

int main(int argc, const char **argv) {
  ndb_init();
  NDBT_TESTSUITE_INSTANCE(testNodeRestart);
#if 0
  // It might be interesting to have longer defaults for num
  // loops in this test
  // Just performing 100 node restarts would not be enough?
  // We can have initialisers in the NDBT_Testcase class like
  // this...
  testNodeRestart.setDefaultLoops(1000);
#endif
  return testNodeRestart.execute(argc, argv);
}
template class Vector<HugoOperations *>;
