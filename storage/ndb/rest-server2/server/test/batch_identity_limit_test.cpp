/*
 * Copyright (C) 2026 Hopsworks AB
 *
 * This program is free software; you can redistribute it and/or
 * modify it under the terms of the GNU General Public License
 * as published by the Free Software Foundation; either version 2
 * of the License, or (at your option) any later version.
 *
 * This program is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 * GNU General Public License for more details.
 *
 * You should have received a copy of the GNU General Public License
 * along with this program; if not, write to the Free Software
 * Foundation, Inc., 51 Franklin Street, Fifth Floor, Boston, MA  02110-1301,
 * USA.
 */

/*
 * RONDB-1158: a batch whose operations bill to more rate limit identities
 * than one Ndb object can hold transactions for. In single-transaction
 * mode each identity keeps its transaction open until the batch ends, and
 * the pool's Ndb objects allow RDRSRonDBConnection::MAX_PARALLEL_KEY_OPS
 * transactions. With a transaction per operation instead, a batch reads
 * through a window of at most 512 open transactions, whatever its
 * identities. The identities here are names no USER carries, so the
 * transactions run unmetered; what matters is that each identity gets a
 * transaction of its own. Needs the seeded test cluster (db003, db004).
 */

#include <gtest/gtest.h>

#include <ArenaMalloc.hpp>
#include <NdbMutex.h>

#include <cstdlib>
#include <iostream>
#include <string>
#include <utility>
#include <vector>

#include "buffer_chain.hpp"
#include "buffer_manager.hpp"
#include "config_structs.hpp"
#include "connection.hpp"
#include "encoding.hpp"
#include "pk_data_structs.hpp"
#include "rdrs_const.h"
#include "rdrs_dal.h"
#include "rdrs_rondb_connection.hpp"
#include "resources/seed_check.hpp"

NdbMutex *globalConfigsMutex = nullptr;

namespace {

PKReadParams int_table_read() {
  PKReadParams param;
  param.path.db = "db004";
  param.path.table = "int_table1";
  PKReadFilter id0;
  id0.column = "id0";
  id0.value = {'0'};
  PKReadFilter id1;
  id1.column = "id1";
  id1.value = {'0'};
  param.filters = {id0, id1};
  return param;
}

PKReadParams blob_table_read() {
  PKReadParams param;
  param.path.db = "db003";
  param.path.table = "blob_table";
  PKReadFilter id0;
  id0.column = "id0";
  id0.value = {'1'};
  param.filters = {id0};
  PKReadReadColumn col1;
  col1.column = "col1";
  param.readColumns = {col1};
  return param;
}

/* Runs the reads as one batch, read i billed to identity i, through the
 * DAL entry point the batch endpoint uses. single_transaction is the
 * configured useSingleTransaction. */
RS_Status run_batch(bool single_transaction,
                    std::vector<PKReadParams> params) {
  const Uint32 num_ops = (Uint32)params.size();
  globalConfigs.rest.useSingleTransaction = single_transaction;
  RS_BufferChain req_chain(RS_BufferChain::REQ, num_ops);
  RS_BufferChain resp_chain(RS_BufferChain::RESP, num_ops);
  RS_Status status = req_chain.take_first();
  if (status.http_code != SUCCESS) {
    return status;
  }
  status = resp_chain.take_first();
  if (status.http_code != SUCCESS) {
    return status;
  }
  for (Uint32 i = 0; i < num_ops; i++) {
    if (i > 0) {
      status = req_chain.next_op_view(i, native_request_upper_bound(params[i]));
      if (status.http_code != SUCCESS) {
        return status;
      }
    }
    RS_Buffer &view = req_chain.views()[i];
    Uint32 consumed = 0;
    status = create_native_request(params[i], view, consumed);
    if (status.http_code != SUCCESS) {
      return status;
    }
    view.size = reinterpret_cast<Uint32 *>(view.buffer)[PK_REQ_LENGTH_IDX];
    req_chain.advance(consumed);
  }

  std::vector<std::string> names(num_ops);
  std::vector<const char *> name_ptrs(num_ops);
  std::vector<unsigned int> lens(num_ops);
  std::vector<unsigned int> op_identity(num_ops);
  for (Uint32 i = 0; i < num_ops; i++) {
    names[i] = "rl_limit_test_" + std::to_string(i);
    name_ptrs[i] = names[i].c_str();
    lens[i] = (unsigned int)names[i].size();
    op_identity[i] = i;
  }
  RS_RateLimitIdentities identities{name_ptrs.data(), lens.data(), num_ops,
                                    op_identity.data()};
  ArenaMalloc amalloc(256 * 1024);
  return pk_batch_read(&amalloc, num_ops, true, req_chain.views(),
                       &resp_chain, 0, &identities);
}

class BatchIdentityLimitTest : public ::testing::Test {
 protected:
  static void SetUpTestSuite() {
    RequireSeededTestDatabases();
    rsBufferArrayManager.init_from_config();
    RS_Status status = RonDBConnection::init_rondb_connection(
      globalConfigs.ronDB, globalConfigs.ronDBMetadataCluster, 1);
    ASSERT_EQ(status.http_code, SUCCESS) << status.message;
  }
  static void TearDownTestSuite() {
    RS_Status status = RonDBConnection::shutdown_rondb_connection();
    EXPECT_EQ(status.http_code, SUCCESS) << status.message;
    rsBufferArrayManager.shutdown();
  }
};

}  // namespace

TEST_F(BatchIdentityLimitTest, OneTransactionPerIdentityUpToTheNdbLimit) {
  RS_Status status = run_batch(
    true, std::vector<PKReadParams>(RDRSRonDBConnection::MAX_PARALLEL_KEY_OPS,
                                    int_table_read()));
  EXPECT_EQ(status.http_code, SUCCESS)
    << "code " << status.code << ": " << status.message;
}

TEST_F(BatchIdentityLimitTest, OneIdentityMoreIsRefusedBeforeAnyTransaction) {
  RS_Status status = run_batch(
    true,
    std::vector<PKReadParams>(RDRSRonDBConnection::MAX_PARALLEL_KEY_OPS + 1,
                              int_table_read()));
  EXPECT_EQ(status.http_code, CLIENT_ERROR)
    << "code " << status.code << ": " << status.message;
  EXPECT_NE(std::string(status.message).find(
              "max: " +
              std::to_string(RDRSRonDBConnection::MAX_PARALLEL_KEY_OPS)),
            std::string::npos)
    << status.message;
}

/* Without the setting, a read of a BLOB or TEXT column puts the batch in
 * single-transaction mode. */
TEST_F(BatchIdentityLimitTest, BlobReadIsRefusedBeforeAnyTransaction) {
  std::vector<PKReadParams> params(RDRSRonDBConnection::MAX_PARALLEL_KEY_OPS,
                                   int_table_read());
  params.push_back(blob_table_read());
  RS_Status status = run_batch(false, std::move(params));
  EXPECT_EQ(status.http_code, CLIENT_ERROR)
    << "code " << status.code << ": " << status.message;
  EXPECT_NE(std::string(status.message).find(
              "max: " +
              std::to_string(RDRSRonDBConnection::MAX_PARALLEL_KEY_OPS)),
            std::string::npos)
    << status.message;
}

int main(int argc, char **argv) {
  ndb_init();
  globalConfigsMutex = NdbMutex_Create();
  std::string configFile;
  const char *env_config_file_path = std::getenv("RDRS_CONFIG_FILE");
  if (env_config_file_path != nullptr) {
    configFile = env_config_file_path;
  }
  RS_Status status = AllConfigs::init(configFile);
  if (status.http_code != SUCCESS) {
    std::cerr << "Error loading config: " << status.message << std::endl;
    return 1;
  }
  testing::InitGoogleTest(&argc, argv);
  int rc = RUN_ALL_TESTS();
  NdbMutex_Destroy(globalConfigsMutex);
  ndb_end(0);
  return rc;
}
