# ==== Purpose ====
#
# Run a part of testDict -n SchemaTrans: schema transactions with create and
# drop of tables and indexes and with alter of tables, in which operations, API
# nodes and data nodes fail. After each case the program compares the dictionary with what it
# expects.
#
# ==== Usage ====
#
# --let $schema_trans_testcase = SchemaTransOps
# --source suite/ndb/include/ndb_schema_trans.inc
#
# T1 has no index, I1 has a unique and I3 a unique and an ordered index.
#
# If the test fails, its log has the last lines the program wrote. Each case
# writes "CASE <key>" when it starts, the keys are in st_test_list in
# testDict.cpp.

--source include/have_ndb.inc
--source include/have_ndb_debug.inc
--source include/have_multi_ndb.inc

--disable_query_log
--let $server = 2
while ($server)
{
  --connection server$server
  # A data node stops while the server uses it
  call mtr.add_suppression("cluster disconnect An incident event has been written");
  call mtr.add_suppression("Node failure caused abort of transaction");
  call mtr.add_suppression("global schema lock");
  --dec $server
}
--enable_query_log

--let NDBAPITEST_NAME = testDict
--let NDBAPITEST_ARGS = -n $schema_trans_testcase -l 1 -v T1 I1 I3
--source suite/ndb/include/run_ndbapitest.inc

# The servers can have the database TEST_DB and its tables now. Make mtr
# start a new cluster after the test, it does not compare the servers then.
--source include/force_restart.inc
